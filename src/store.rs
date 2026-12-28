// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! The store: chunk objects on disk, the RAM-first LRU tier, layer
//! manifests, reference counting for COW sessions, and the provenance
//! journal. One `NodusStore` per device state dir; sessions share it.

use crate::chunk;
use crate::journal::Journal;
use crate::layer::{self, LayerManifest};
use crate::session;
use crate::{Addr, FsError, LayerId, StoreConfig, StoreStats};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// The RAM-first tier: an LRU over decompressed chunks with a byte budget.
/// High occupancy is the healthy state (fill-RAM-with-cache); eviction is
/// demotion: everything is durable in `objects/` the moment it is written.
/// Values are `Arc<[u8]>` so a hit is a refcount bump, not a memcpy, and
/// the LRU is an intrusive doubly-linked list over a slab (O(1) touch and
/// evict; the previous scan searched a min over every stamp per candidate).
#[derive(Debug)]
struct RamTier {
    map: HashMap<Addr, u32>,
    nodes: Vec<LruNode>,
    free: Vec<u32>,
    head: Option<u32>,
    tail: Option<u32>,
    bytes: u64,
    budget: u64,
}

#[derive(Debug)]
struct LruNode {
    addr: Addr,
    value: Arc<[u8]>,
    prev: Option<u32>,
    next: Option<u32>,
}

impl RamTier {
    fn new(budget: u64) -> Self {
        RamTier {
            map: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: None,
            tail: None,
            bytes: 0,
            budget,
        }
    }

    fn unlink(&mut self, slot: u32) {
        let (prev, next) = (self.nodes[slot as usize].prev, self.nodes[slot as usize].next);
        match prev {
            Some(p) => self.nodes[p as usize].next = next,
            None => self.head = next,
        }
        match next {
            Some(n) => self.nodes[n as usize].prev = prev,
            None => self.tail = prev,
        }
    }

    fn push_front(&mut self, slot: u32) {
        self.nodes[slot as usize].prev = None;
        self.nodes[slot as usize].next = self.head;
        if let Some(h) = self.head {
            self.nodes[h as usize].prev = Some(slot);
        }
        self.head = Some(slot);
        if self.tail.is_none() {
            self.tail = Some(slot);
        }
    }

    fn get(&mut self, addr: &Addr) -> Option<Arc<[u8]>> {
        let slot = *self.map.get(addr)?;
        self.unlink(slot);
        self.push_front(slot);
        Some(self.nodes[slot as usize].value.clone())
    }

    fn put(&mut self, addr: Addr, value: Arc<[u8]>) -> u64 {
        let cost = value.len() as u64;
        if cost > self.budget {
            return 0; // a chunk bigger than the whole budget never caches
        }
        let mut evicted = 0u64;
        if let Some(&slot) = self.map.get(&addr) {
            // Overwrite: the replaced bytes leave the budget, the new
            // ones enter it (same-chunk re-puts are net zero).
            self.bytes = self.bytes + cost - self.nodes[slot as usize].value.len() as u64;
            self.nodes[slot as usize].value = value;
            self.unlink(slot);
            self.push_front(slot);
        } else {
            let slot = match self.free.pop() {
                Some(s) => {
                    self.nodes[s as usize] = LruNode { addr: addr.clone(), value, prev: None, next: None };
                    s
                }
                None => {
                    self.nodes.push(LruNode { addr: addr.clone(), value, prev: None, next: None });
                    (self.nodes.len() - 1) as u32
                }
            };
            self.map.insert(addr, slot);
            self.push_front(slot);
            self.bytes += cost;
        }
        while self.bytes > self.budget {
            let victim = match self.tail {
                Some(t) => t,
                None => break,
            };
            let len = self.nodes[victim as usize].value.len() as u64;
            let victim_addr = std::mem::take(&mut self.nodes[victim as usize].addr);
            self.unlink(victim);
            self.map.remove(&victim_addr);
            self.free.push(victim);
            self.bytes = self.bytes.saturating_sub(len);
            evicted += 1;
        }
        evicted
    }

    fn resident_bytes(&self) -> u64 {
        self.bytes
    }
}

#[derive(Debug, Default)]
pub(crate) struct StatsInner {
    pub store: StoreStats,
    pub pack_hits: u64,
}

/// Reference counts: layers hold chunks durably; sessions hold floating
/// references for their uncommitted writes. A chunk with zero references is
/// prunable (v0 reports it; `nodusfs-gc` reaps it — docs/nodusfs.md §2).
#[derive(Debug, Default)]
pub(crate) struct Refs {
    pub floating: HashMap<Addr, u64>,
    pub layer: HashMap<Addr, u64>,
}

pub struct NodusStore {
    pub cfg: StoreConfig,
    /// The swarm communication bus: a generation counter bumped on every
    /// swarm-head commit; readers wait on the condvar instead of polling
    /// (the no-busy-wait rule at swarm scale). Cross-process readers go
    /// through the service's `swarm_wait` op on the same generation.
    swarm_gen: Mutex<u64>,
    swarm_cv: std::sync::Condvar,
    /// Serializes swarm-head CAS: read-modify-write of `swarms/<ns>/head`.
    swarm_lock: Mutex<()>,
    /// Serializes pack builds: concurrent swarm_open calls on the same head
    /// must not each build (or race) the same layer's pack.
    pack_build: Mutex<()>,
    ram: Mutex<RamTier>,
    pub(crate) refs: Mutex<Refs>,
    pub(crate) layers: Mutex<HashMap<String, Arc<LayerManifest>>>,
    pub(crate) pack_cache: Mutex<HashMap<String, Arc<crate::layer::Pack>>>,
    pub(crate) stats: Mutex<StatsInner>,
    pub(crate) segments: Mutex<crate::segments::SegmentStore>,
    pub(crate) journal: Option<Journal>,
    /// Live sessions (for the store stats' open count and the service).
    pub(crate) sessions_open: AtomicU64,
}

impl NodusStore {
    pub fn open(cfg: StoreConfig) -> Result<Arc<Self>, FsError> {
        std::fs::create_dir_all(cfg.root.join("objects"))?;
        std::fs::create_dir_all(cfg.root.join("layers"))?;
        std::fs::create_dir_all(cfg.root.join("pack"))?;
        let journal = if cfg.journal_enabled {
            Some(Journal::open(&cfg.root.join("journal").join("ops.jsonl"))?)
        } else {
            None
        };
        let budget = std::env::var("NODUSFS_RAM_BUDGET_BYTES")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(cfg.ram_budget_bytes);
        let segments = crate::segments::SegmentStore::open(&cfg.root.join("segments"))?;
        Ok(Arc::new(NodusStore {
            cfg,
            swarm_gen: Mutex::new(0),
            swarm_cv: std::sync::Condvar::new(),
            swarm_lock: Mutex::new(()),
            pack_build: Mutex::new(()),
            ram: Mutex::new(RamTier::new(budget)),
            refs: Mutex::new(Refs::default()),
            layers: Mutex::new(HashMap::new()),
            pack_cache: Mutex::new(HashMap::new()),
            stats: Mutex::new(StatsInner::default()),
            segments: Mutex::new(segments),
            journal,
            sessions_open: AtomicU64::new(0),
        }))
    }

    /// Object path for an address, sharded two hex chars deep.
    pub(crate) fn object_path(&self, addr: &Addr) -> PathBuf {
        let (a, b) = (addr.get(..2).unwrap_or("00"), addr.get(2..).unwrap_or(""));
        self.cfg.root.join("objects").join(a).join(b)
    }

    /// Store one chunk (the batch-of-one form of `put_chunks`).
    pub(crate) fn put_chunk(&self, bytes: &[u8]) -> Result<Addr, FsError> {
        Ok(self.put_chunks(&[bytes])?.remove(0))
    }

    /// Store a batch of chunks as ONE segment append — the v1 write path
    /// (per-write syscalls: one segment write + one journal record, versus
    /// v0's four-plus per chunk). Returns the addresses in input order.
    pub(crate) fn put_chunks(&self, chunks: &[&[u8]]) -> Result<Vec<Addr>, FsError> {
        let addrs: Vec<Addr> = chunks.iter().map(|b| chunk::addr_of(b)).collect();
        let mut batch: Vec<(Addr, Vec<u8>)> = Vec::new();
        let mut fresh_compressed = 0u64;
        let mut dedup_saved = 0u64;
        let mut logical = 0u64;
        // One short segments lock for the whole batch's dedup check; the
        // compression (the CPU-bound part) runs outside it so concurrent
        // writers don't serialize on zstd.
        let known: Vec<bool> = {
            let seg = self.segments.lock().unwrap();
            addrs.iter().map(|a| seg.contains(a)).collect()
        };
        for (i, bytes) in chunks.iter().enumerate() {
            logical += bytes.len() as u64;
            if known[i] || self.object_path(&addrs[i]).exists() {
                dedup_saved += bytes.len() as u64;
            } else {
                let stored = chunk::compress_at(bytes, self.cfg.compression_level)?;
                fresh_compressed += stored.len() as u64;
                batch.push((addrs[i].clone(), stored));
            }
        }
        {
            let mut seg = self.segments.lock().unwrap();
            if !batch.is_empty() {
                let fresh = seg.put_batch(&batch)?;
                let mut s = self.stats.lock().unwrap();
                s.store.disk_bytes += fresh_compressed;
                s.store.chunks += fresh;
            }
            // The batch's accounting lands in one critical section instead
            // of two mutex round-trips per chunk.
            let mut s = self.stats.lock().unwrap();
            s.store.dedup_saved_bytes += dedup_saved;
            s.store.logical_bytes += logical;
        }
        // One floating reference per chunk until a layer or a drop accounts
        // for it, then straight into the RAM tier (§6: writes are about to
        // be re-read by the agent loop).
        {
            let mut refs = self.refs.lock().unwrap();
            for addr in &addrs {
                *refs.floating.entry(addr.clone()).or_default() += 1;
            }
        }
        let mut ram = self.ram.lock().unwrap();
        let mut evictions = 0u64;
        for (addr, bytes) in addrs.iter().zip(chunks.iter()) {
            evictions += ram.put(addr.clone(), bytes.to_vec().into());
        }
        drop(ram);
        if evictions > 0 {
            self.stats.lock().unwrap().store.ram_evictions += evictions;
        }
        Ok(addrs)
    }

    /// Durability point for the segment store: fdatasync the open segment
    /// (data + size; the file is append-only, so no other metadata can
    /// change). Called before a manifest is published (commit) and on
    /// session drop, so the journal never references unwritten data.
    pub(crate) fn sync_data(&self) -> Result<(), FsError> {
        self.segments.lock().unwrap().sync()
    }

    /// Read one chunk: RAM tier first, then the segment store, then the
    /// legacy per-chunk object directory (v0 stores stay readable). The
    /// `Arc<[u8]>` return makes a RAM hit a refcount bump: the caller
    /// copies once into its own buffer instead of paying a clone plus a
    /// copy, and a miss's decompressed bytes enter the tier without a
    /// second copy.
    pub(crate) fn get_chunk(&self, addr: &Addr) -> Result<Arc<[u8]>, FsError> {
        if let Some(v) = self.ram.lock().unwrap().get(addr) {
            self.stats.lock().unwrap().store.ram_hits += 1;
            return Ok(v);
        }
        let stored = {
            let mut seg = self.segments.lock().unwrap();
            match seg.get(addr)? {
                Some(b) => b,
                None => {
                    let path = self.object_path(addr);
                    std::fs::read(&path).map_err(|e| {
                        if e.kind() == std::io::ErrorKind::NotFound {
                            FsError::NotFound(path.display().to_string())
                        } else {
                            FsError::Io(e)
                        }
                    })?
                }
            }
        };
        let bytes: Arc<[u8]> = Arc::from(chunk::decompress(&stored)?);
        self.stats.lock().unwrap().store.ram_misses += 1;
        let mut ram = self.ram.lock().unwrap();
        let evicted = ram.put(addr.clone(), bytes.clone());
        drop(ram);
        if evicted > 0 {
            self.stats.lock().unwrap().store.ram_evictions += evicted;
        }
        Ok(bytes)
    }

    /// Transfer one floating reference into layer ownership (commit path).
    pub(crate) fn transfer_floating_to_layer(&self, addr: &Addr) {
        let mut r = self.refs.lock().unwrap();
        let e = r.floating.entry(addr.clone()).or_default();
        if *e > 0 {
            *e -= 1;
        }
        *r.layer.entry(addr.clone()).or_default() += 1;
    }

    /// Release one floating reference (session drop of an uncommitted write).
    pub(crate) fn release_floating(&self, addr: &Addr) {
        let mut r = self.refs.lock().unwrap();
        let e = r.floating.entry(addr.clone()).or_default();
        if *e > 0 {
            *e -= 1;
        }
    }

    pub(crate) fn add_layer_to_cache(&self, m: Arc<LayerManifest>) {
        self.layers.lock().unwrap().insert(m.layer.0.clone(), m);
    }

    pub fn manifest_for(&self, id: &LayerId) -> Result<Arc<LayerManifest>, FsError> {
        if let Some(m) = self.layers.lock().unwrap().get(&id.0).cloned() {
            return Ok(m);
        }
        let path = self.cfg.root.join("layers").join(format!("{}.json", id.0));
        let raw = std::fs::read(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                FsError::BadLayer(format!("unknown layer {id}"))
            } else {
                FsError::Io(e)
            }
        })?;
        let m: LayerManifest = serde_json::from_slice(&raw)
            .map_err(|e| FsError::Corrupt(format!("layer manifest {id}: {e}")))?;
        let arc = Arc::new(m);
        self.layers.lock().unwrap().insert(id.0.clone(), arc.clone());
        Ok(arc)
    }

    /// Walk a real directory tree, chunk every file, and seal the snapshot
    /// as a new immutable layer. Deterministic order (sorted paths).
    pub fn seal_snapshot_dir(&self, root: &Path) -> Result<LayerId, FsError> {
        let mut paths = Vec::new();
        walk_files(root, root, &mut paths)?;
        paths.sort();
        let mut entries = Vec::new();
        for rel in paths {
            let abs = root.join(&rel);
            let data = std::fs::read(&abs)?;
            let chunks = self.put_chunks(&chunk::chunk_bytes(&data))?;
            entries.push(layer::EntryManifest {
                path: rel.to_string_lossy().into_owned(),
                chunks,
                size: data.len() as u64,
            });
        }
        let manifest = LayerManifest::build(entries);
        // Publish: transfer every chunk reference from floating to the layer,
        // write the manifest, cache it.
        for e in &manifest.entries {
            for c in &e.chunks {
                self.transfer_floating_to_layer(c);
            }
        }
        let id = manifest.layer.clone();
        let mpath = self.cfg.root.join("layers").join(format!("{}.json", id.0));
        // Durability ordering (the documented contract): the chunk data is
        // synced before the manifest that references it is published, and
        // the manifest's own bytes are synced before the rename.
        self.sync_data()?;
        Self::write_manifest_atomically(&mpath, &manifest)?;
        self.add_layer_to_cache(Arc::new(manifest));
        if let Some(j) = &self.journal {
            j.record(serde_json::json!({
                "ts": now_ms(), "session": "seal", "seq": 0, "op": "seal",
                "layer": id.0, "bytes": 0,
            }));
        }
        Ok(id)
    }

    /// Write a layer manifest durably: the bytes hit the tmp file and are
    /// fdatasync'd before the atomic rename publishes them. A manifest that
    /// exists on disk is then always readable after a crash.
    pub(crate) fn write_manifest_atomically(mpath: &Path, manifest: &LayerManifest) -> Result<(), FsError> {
        let tmp = mpath.with_extension("tmp");
        {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&serde_json::to_vec(manifest).unwrap())?;
            f.sync_data()?;
        }
        std::fs::rename(&tmp, mpath)?;
        Ok(())
    }

    /// Export a layer back into a real directory (checkout-equivalent).
    pub fn materialize_layer(&self, id: &LayerId, dest: &Path) -> Result<(), FsError> {
        let m = self.manifest_for(id)?;
        std::fs::create_dir_all(dest)?;
        for e in &m.entries {
            let path = dest.join(&e.path);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let mut buf = Vec::with_capacity(e.size as usize);
            for c in &e.chunks {
                buf.extend_from_slice(&self.get_chunk(c)?);
            }
            std::fs::write(&path, &buf)?;
        }
        Ok(())
    }

    /// The layer's hot pack, built once and shared by every session that
    /// opens this layer (the old path re-read and re-parsed the pack index
    /// per open — the measured 4 ms warm-boot floor).
    pub(crate) fn pack_for(&self, m: &Arc<LayerManifest>) -> Result<Option<Arc<crate::layer::Pack>>, FsError> {
        if !self.cfg.use_pack {
            return Ok(None);
        }
        if let Some(p) = self.pack_cache.lock().unwrap().get(&m.layer.0) {
            return Ok(Some(p.clone()));
        }
        // Serialize the build: N sessions opening the same new head build the
        // pack once, then hit the cache. Without the lock, concurrent builders
        // race the pack/idx tmp files (the ENOENT loser aborts its open).
        let _guard = self.pack_build.lock().unwrap();
        if let Some(p) = self.pack_cache.lock().unwrap().get(&m.layer.0) {
            return Ok(Some(p.clone()));
        }
        let store_get = |a: &Addr| self.get_chunk(a);
        let pack = Arc::new(crate::layer::Pack::ensure_for(&self.cfg.root, m, &store_get)?);
        self.pack_cache.lock().unwrap().insert(m.layer.0.clone(), pack.clone());
        Ok(Some(pack))
    }

    // ---- swarm namespace primitives (v1, additive) ---------------------------

    fn swarm_ns_path(&self, ns: &str) -> PathBuf {
        let safe: String = ns.chars().map(|c| if c.is_alphanumeric() || c == '-' || c == '_' { c } else { '_' }).collect();
        self.cfg.root.join("swarms").join(safe)
    }

    /// The swarm's current layer — the head every crew session opens on.
    pub fn swarm_head(&self, ns: &str) -> Result<Option<LayerId>, FsError> {
        let p = self.swarm_ns_path(ns).join("head");
        match std::fs::read_to_string(&p) {
            Ok(s) => {
                let id = s.trim().to_string();
                if id.is_empty() {
                    Ok(None)
                } else {
                    Ok(Some(LayerId(id)))
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(FsError::Io(e)),
        }
    }

    /// Publish a manifest as the swarm namespace's new head (compare-and-
    /// swap when `expect` is given). Atomic under the swarm lock; bumps the
    /// bus generation and wakes every in-process waiter. Returns the new
    /// head id (manifests dedup: republishing an identical tree is a no-op
    /// that still notifies — content, not identity, is the swarm's truth).
    pub fn swarm_commit(
        &self,
        ns: &str,
        manifest: crate::layer::LayerManifest,
        expect: Option<&LayerId>,
    ) -> Result<LayerId, FsError> {
        let _guard = self.swarm_lock.lock().unwrap();
        let current = self.swarm_head(ns)?;
        if let (Some(e), Some(c)) = (expect, &current) {
            if e != c {
                return Err(FsError::BadLayer(format!(
                    "swarm head moved: expected {e}, at {c}"
                )));
            }
        }
        let id = manifest.layer.clone();
        let mpath = self.cfg.root.join("layers").join(format!("{}.json", id.0));
        if !mpath.exists() {
            self.sync_data()?;
            Self::write_manifest_atomically(&mpath, &manifest)?;
        }
        self.add_layer_to_cache(Arc::new(manifest));
        let dir = self.swarm_ns_path(ns);
        std::fs::create_dir_all(&dir)?;
        let head = dir.join("head");
        // The head is the swarm's truth pointer: its bytes are fdatasync'd
        // before the rename publishes them (a crash then never leaves a
        // head that names a layer it cannot name).
        let tmp = head.with_extension("tmp");
        {
            use std::io::Write;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(format!("{}\n", id.0).as_bytes())?;
            f.sync_data()?;
        }
        std::fs::rename(&tmp, &head)?;
        // Bus wake: every waiter sees the new generation without polling.
        let mut gen = self.swarm_gen.lock().unwrap();
        *gen += 1;
        self.swarm_cv.notify_all();
        if let Some(j) = &self.journal {
            j.record(serde_json::json!({
                "ts": now_ms(), "session": "swarm", "seq": 0, "op": "swarm_commit",
                "path": ns, "layer": id.0, "bytes": 0,
            }));
        }
        Ok(id)
    }

    /// Block until the swarm generation exceeds `after` (or the timeout
    /// elapses). The reader's wait-notify arm of the FS bus.
    pub fn swarm_wait(&self, after: u64, timeout: std::time::Duration) -> u64 {
        let g = self.swarm_gen.lock().unwrap();
        if *g > after {
            return *g;
        }
        let (g, _t) = self.swarm_cv.wait_timeout_while(g, timeout, |g| *g <= after).unwrap();
        *g
    }

    pub fn swarm_generation(&self) -> u64 {
        *self.swarm_gen.lock().unwrap()
    }

    /// The atomic work-claim (the blackboard pattern, native): move `from`
    /// to `to` in the namespace's head layer, CAS against the head. Two
    /// agents racing on one item resolve serially; the loser sees the item
    /// gone and gets `false`. Chunks are shared, not copied.
    pub fn swarm_claim(
        &self,
        ns: &str,
        from: &str,
        to: &str,
        claimer: &str,
    ) -> Result<bool, FsError> {
        for _ in 0..8 {
            let head = match self.swarm_head(ns)? {
                Some(h) => h,
                None => return Ok(false),
            };
            let m = self.manifest_for(&head)?;
            let src = match m.lookup(from) {
                Some(e) => e.clone(),
                None => return Ok(false), // someone else claimed it first
            };
            if m.lookup(to).is_some() {
                return Ok(false); // target name taken
            }
            let mut entries: Vec<crate::layer::EntryManifest> = m
                .entries
                .iter()
                .filter(|e| e.path != from)
                .cloned()
                .collect();
            entries.push(crate::layer::EntryManifest {
                path: to.to_string(),
                chunks: src.chunks.clone(),
                size: src.size,
            });
            let new_manifest = crate::layer::LayerManifest::build(entries);
            match self.swarm_commit(ns, new_manifest, Some(&head)) {
                Ok(_) => {
                    if let Some(j) = &self.journal {
                        j.record(serde_json::json!({
                            "ts": now_ms(), "session": claimer, "seq": 0, "op": "claim",
                            "path": to, "from": from, "bytes": src.size,
                        }));
                    }
                    return Ok(true);
                }
                Err(FsError::BadLayer(_)) => continue, // head raced: retry
                Err(e) => return Err(e),
            }
        }
        Ok(false)
    }

    pub(crate) fn bump_pack_hit(&self) {
        self.stats.lock().unwrap().pack_hits += 1;
    }

    pub(crate) fn record_journal_op(&self, session: &str, seq: u64, op: &str, path: &str, chunks: &[Addr], bytes: u64) {
        if let Some(j) = &self.journal {
            j.record(serde_json::json!({
                "ts": now_ms(), "session": session, "seq": seq, "op": op,
                "path": path, "chunks": chunks, "bytes": bytes,
            }));
        }
    }

    pub fn stats(&self) -> StoreStats {
        let mut s = self.stats.lock().unwrap().store.clone();
        s.ram_bytes = self.ram.lock().unwrap().resident_bytes();
        s.sessions_open = self.sessions_open.load(Ordering::Relaxed);
        s
    }

    pub fn pack_hits(&self) -> u64 {
        self.stats.lock().unwrap().pack_hits
    }
}

impl crate::AgentFs for Arc<NodusStore> {
    fn open_session(&self, base: Option<LayerId>) -> Result<Box<dyn crate::AgentView + Send>, FsError> {
        Ok(Box::new(open_session_on(self, base)?))
    }

    fn swarm_open(&self, ns: &str) -> Result<Box<dyn crate::SwarmView + Send>, FsError> {
        let head = NodusStore::swarm_head(self, ns)?;
        let mut s = open_session_on(self, head)?;
        s.swarm_ns = Some(ns.to_string());
        Ok(Box::new(s))
    }

    fn seal_snapshot(&self, root: &std::path::Path) -> Result<LayerId, FsError> {
        self.seal_snapshot_dir(root)
    }

    fn materialize(&self, layer: &LayerId, dest: &std::path::Path) -> Result<(), FsError> {
        self.materialize_layer(layer, dest)
    }

    fn stats(&self) -> StoreStats {
        NodusStore::stats(self)
    }
}

/// The real session entry point: an `Arc` handle so sessions share the store.
pub fn open_session_on(
    store: &Arc<NodusStore>,
    base: Option<LayerId>,
) -> Result<session::Session, FsError> {
    session::Session::open(store.clone(), base)
}

fn walk_files(root: &Path, dir: &Path, out: &mut Vec<PathBuf>) -> Result<(), FsError> {
    for e in std::fs::read_dir(dir)? {
        let e = e?;
        let p = e.path();
        if p.is_dir() {
            walk_files(root, &p, out)?;
        } else {
            out.push(p.strip_prefix(root).unwrap_or(&p).to_path_buf());
        }
    }
    Ok(())
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk::addr_of;

    fn tmp() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    #[test]
    fn put_then_get_roundtrips_through_ram_and_disk() {
        let dir = tmp();
        let store = NodusStore::open(StoreConfig::new(dir.path())).unwrap();
        let data = vec![42u8; 1000];
        let addr = store.put_chunk(&data).unwrap();
        assert_eq!(store.get_chunk(&addr).unwrap().as_ref(), data.as_slice());
        // Force a disk read by evicting: a fresh store with a tiny budget.
        let tiny = StoreConfig { ram_budget_bytes: 1, ..StoreConfig::new(dir.path().join("b")) };
        let s2 = NodusStore::open(tiny).unwrap();
        let a2 = s2.put_chunk(&data).unwrap();
        assert_eq!(addr_of(&data), a2);
        assert_eq!(s2.get_chunk(&a2).unwrap().as_ref(), data.as_slice());
    }

    #[test]
    fn dedup_counts_only_on_reuse() {
        let dir = tmp();
        let store = NodusStore::open(StoreConfig::new(dir.path())).unwrap();
        let a1 = store.put_chunk(b"same bytes").unwrap();
        let before = store.stats();
        let a2 = store.put_chunk(b"same bytes").unwrap();
        assert_eq!(a1, a2);
        let after = store.stats();
        assert_eq!(after.dedup_saved_bytes - before.dedup_saved_bytes, 10);
        assert_eq!(after.chunks, before.chunks);
    }

    #[test]
    fn seal_and_materialize_roundtrip_a_tree() {
        let dir = tmp();
        let store = NodusStore::open(StoreConfig::new(dir.path().join("store"))).unwrap();
        let tree = dir.path().join("tree");
        std::fs::create_dir_all(tree.join("sub")).unwrap();
        std::fs::write(tree.join("a.txt"), b"alpha").unwrap();
        std::fs::write(tree.join("sub/b.txt"), b"beta").unwrap();
        let id = store.seal_snapshot_dir(&tree).unwrap();
        let out = dir.path().join("out");
        store.materialize_layer(&id, &out).unwrap();
        assert_eq!(std::fs::read(out.join("a.txt")).unwrap(), b"alpha");
        assert_eq!(std::fs::read(out.join("sub/b.txt")).unwrap(), b"beta");
    }
}

#[cfg(test)]
mod lru_tests {
    use super::*;
    use crate::{AgentFs, AgentView, StoreConfig};
    

    /// The W6 pattern at unit scale: a working set bigger than the budget,
    /// read round-robin; the LRU must hold exactly `budget` bytes and the
    /// hit rate must reflect the budget, not a fixed fraction.
    #[test]
    fn hit_rate_tracks_the_budget() {
        let dir = tempfile::tempdir().unwrap();
        // 4 files x 6144 B -> 8 chunks of 768 B each = 32 chunks.
        let tree = dir.path().join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        for i in 0..4u64 {
            // Distinct bytes per position so every chunk is distinct — a
            // constant-fill fixture collapses to one chunk per file (the
            // same trap the bench fixture's seed collision set).
            let data: Vec<u8> = (0..6144u64).map(|j| ((i * 31 + j / 3) % 251) as u8 + 1).collect();
            std::fs::write(tree.join(format!("f{i}.dat")), data).unwrap();
        }
        let budget = 12 * 768; // 12 chunks resident max
        let cfg = StoreConfig {
            root: dir.path().join("store"),
            ram_budget_bytes: budget,
            journal_enabled: false,
            use_pack: false,
            compression_level: 0,
        };
        let store = NodusStore::open(cfg).unwrap();
        let layer = store.seal_snapshot(&tree).unwrap();
        let view = open_session_on(&store, Some(layer)).unwrap();
        for _ in 0..2 {
            for i in 0..4 {
                let _ = view.read(&format!("f{i}.dat"));
            }
        }
        let s = store.stats();
        assert_eq!(s.ram_bytes, budget, "resident bytes must cap at the budget (got {})", s.ram_bytes);
        // Cyclic access over a working set larger than the budget: LRU hit
        // rate is 0% (every resident chunk is evicted before its next read —
        // the classic cyclic-sweep result the W6 curve prices).
        assert_eq!(s.ram_misses, 64);
        assert_eq!(s.ram_hits, 0);
        // A hot loop over a subset that FITS the budget: 100% hits.
        for _ in 0..3 {
            for i in 0..1 {
                let _ = view.read(&format!("f{i}.dat"));
            }
        }
        let s2 = store.stats();
        // Iteration 1 warms (8 misses), iterations 2-3 hit: 16 hits.
        assert_eq!(s2.ram_hits, 16, "a fitting hot set is served from RAM after warm-up");
        assert_eq!(s2.ram_misses, 64 + 8);
    }
}

#[cfg(test)]
mod ram_tier_tests {
    use super::RamTier;
    use std::sync::Arc;

    #[test]
    fn eviction_stops_at_the_budget() {
        let mut t = RamTier::new(300);
        for k in ['a', 'b', 'c', 'd', 'e', 'f'] {
            t.put(k.to_string(), Arc::from(vec![0u8; 100]));
        }
        assert_eq!(t.map.len(), 3, "three 100-byte chunks fit a 300-byte budget");
        assert_eq!(t.resident_bytes(), 300);
        // Re-put of a resident chunk must not double-count.
        t.put("f".to_string(), Arc::from(vec![0u8; 100]));
        assert_eq!(t.resident_bytes(), 300);
        assert_eq!(t.map.len(), 3);
    }

    #[test]
    fn get_bumps_recency() {
        let mut t = RamTier::new(300);
        for k in ['a', 'b', 'c'] {
            t.put(k.to_string(), Arc::from(vec![0u8; 100]));
        }
        t.get(&"a".to_string());
        t.put("d".to_string(), Arc::from(vec![0u8; 100])); // evicts b (LRU), not a
        assert!(t.map.contains_key("a"), "recently used chunk survives");
        assert!(!t.map.contains_key("b"));
    }
}
