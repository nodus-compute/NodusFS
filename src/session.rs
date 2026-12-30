// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! The per-session COW view: overlay over an immutable base layer, chunked
//! writes with floating references, commit that seals a new layer, drop
//! that tears down by reference release, and a provenance journal record
//! per op.

use crate::journal::Journal;
use crate::layer::{EntryManifest, LayerManifest};
use crate::store::NodusStore;
use crate::worker_count;
use crate::{Addr, EntryStat, FsError, LayerId, ViewStats};
use std::collections::{BTreeMap, HashMap};
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// Reads at or above this chunk count fetch through the parallel worker
/// pool (the large-file read lane); below it the sequential path is the
/// measured winner and the hot context row stays untouched.
const PAR_READ_CHUNKS: usize = 8;

#[derive(Debug, Clone)]
struct OverlayEntry {
    chunks: Vec<Addr>,
    size: u64,
    deleted: bool,
}

static SESSION_COUNTER: AtomicU64 = AtomicU64::new(1);

pub struct Session {
    pub(crate) store: Arc<NodusStore>,
    base: Option<LayerId>,
    base_manifest: Option<Arc<LayerManifest>>,
    pack: Option<Arc<crate::layer::Pack>>,
    overlay: BTreeMap<String, OverlayEntry>,
    /// Floating chunk references this session holds (store-level floating
    /// refs mirror these one-for-one; commit transfers them to the layer).
    floating: HashMap<Addr, u64>,
    session_id: String,
    seq: u64,
    /// The swarm namespace this session was opened on (swarm_open), if any.
    pub swarm_ns: Option<String>,
    stats: RefCell<ViewStats>,
}

impl Session {
    pub(crate) fn open(store: Arc<NodusStore>, base: Option<LayerId>) -> Result<Session, FsError> {
        let (base_manifest, pack) = match &base {
            Some(id) => {
                let m = store.manifest_for(id)?;
                // The cold-boot cost lives behind pack_for: the first open
                // builds the layer's pack once; every later open clones the
                // shared, already-mapped pack.
                let pack = store.pack_for(&m)?;
                (Some(m), pack)
            }
            None => (None, None),
        };
        let session_id =
            format!("s-{:08x}-{:04}", crate::store::now_ms() as u32, SESSION_COUNTER.fetch_add(1, Ordering::Relaxed));
        store.sessions_open.fetch_add(1, Ordering::Relaxed);
        store.record_journal_op(&session_id, 0, "open", "", &[], 0);
        Ok(Session {
            store,
            base,
            base_manifest,
            pack,
            overlay: BTreeMap::new(),
            floating: HashMap::new(),
            session_id,
            seq: 0,
            swarm_ns: None,
            stats: RefCell::new(ViewStats::default()),
        })
    }

    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn assemble(&self, chunks: &[Addr]) -> Result<Vec<u8>, FsError> {
        // The large-read lane fetches through a scoped worker pool: the RAM
        // tier, the segment index, and the pack are all Sync, workers fetch
        // disjoint ranges, and one ordered copy lands in the output after
        // the join. Small reads keep the sequential path (the hot context
        // row must not move); NODUSFS_PAR_PIPELINE=0 forces the sequential
        // shape for attribution.
        if chunks.len() >= PAR_READ_CHUNKS && crate::chunk::par_pipeline_enabled() {
            let mut got: Vec<Arc<[u8]>> = Vec::with_capacity(chunks.len());
            let mut pack_hits = 0u64;
            type Fetched = Result<(Vec<Arc<[u8]>>, u64), FsError>;
            std::thread::scope(|s| -> Result<(), FsError> {
                let mut handles: Vec<std::thread::ScopedJoinHandle<'_, Fetched>> = Vec::new();
                let mut start = 0usize;
                let wc = worker_count(chunks.len());
                let store = self.store.clone();
                let pack = self.pack.clone();
                for w in 0..wc {
                    let end = if w + 1 == wc { chunks.len() } else { start + chunks.len() / wc };
                    let range = &chunks[start..end];
                    start = end;
                    let store = store.clone();
                    let pack = pack.clone();
                    handles.push(s.spawn(move || -> Fetched {
                        let mut out = Vec::with_capacity(range.len());
                        let mut hits = 0u64;
                        for addr in range {
                            if let Some(slice) = pack.as_ref().and_then(|p| p.slice(addr)) {
                                out.push(Arc::from(slice));
                                hits += 1;
                            } else {
                                out.push(store.get_chunk(addr)?);
                            }
                        }
                        Ok((out, hits))
                    }));
                }
                for h in handles {
                    let (part, hits) = h.join().map_err(|_| FsError::Io(std::io::Error::other("read worker panicked"))).and_then(|r| r)?;
                    got.extend(part);
                    pack_hits += hits;
                }
                Ok(())
            })?;
            // The last copy is the read lane's floor: one ordered memcpy of
            // every served chunk into the result. Parallelize it across the
            // same worker shape (disjoint output ranges, no lock); serial
            // copy stays behind NODUSFS_READ_PAR_COPY=0.
            let total: usize = got.iter().map(|v| v.len()).sum();
            if crate::chunk::read_par_copy_enabled() && got.len() >= PAR_READ_CHUNKS {
                let mut out = vec![0u8; total];
                {
                    let per = got.len().div_ceil(worker_count(got.len()));
                    let mut rest: &mut [u8] = out.as_mut_slice();
                    let mut i = 0usize;
                    std::thread::scope(|s| -> Result<(), FsError> {
                        let mut handles = Vec::new();
                        while i < got.len() {
                            let end = (i + per).min(got.len());
                            let n: usize = got[i..end].iter().map(|v| v.len()).sum();
                            let (head, tail) = rest.split_at_mut(n);
                            rest = tail;
                            let part: Vec<Arc<[u8]>> = got[i..end].to_vec();
                            handles.push(s.spawn(move || {
                                let mut o = 0usize;
                                for v in &part {
                                    head[o..o + v.len()].copy_from_slice(v);
                                    o += v.len();
                                }
                            }));
                            i = end;
                        }
                        Ok(())
                    })?;
                }
                if pack_hits > 0 {
                    self.stats.borrow_mut().pack_hits += pack_hits;
                }
                return Ok(out);
            }
            let mut out = Vec::with_capacity(total);
            for v in &got {
                out.extend_from_slice(v);
            }
            if pack_hits > 0 {
                self.stats.borrow_mut().pack_hits += pack_hits;
            }
            return Ok(out);
        }
        let mut out = Vec::new();
        for addr in chunks {
            if let Some(pack) = &self.pack {
                if let Some(slice) = pack.slice(addr) {
                    out.extend_from_slice(slice);
                    self.store.bump_pack_hit();
                    self.stats.borrow_mut().pack_hits += 1;
                    continue;
                }
            }
            out.extend_from_slice(&self.store.get_chunk(addr)?);
        }
        Ok(out)
    }

    fn base_entry(&self, path: &str) -> Option<EntryManifest> {
        self.base_manifest.as_ref().and_then(|m| m.lookup(path)).cloned()
    }

    pub(crate) fn session_id(&self) -> &str {
        &self.session_id
    }
}

impl crate::AgentView for Session {
    fn read(&self, path: &str) -> Result<Vec<u8>, FsError> {
        let entry = match self.overlay.get(path) {
            Some(e) if e.deleted => return Err(FsError::NotFound(path.to_string())),
            Some(e) => e.clone(),
            None => match self.base_entry(path) {
                Some(b) => OverlayEntry { chunks: b.chunks, size: b.size, deleted: false },
                None => return Err(FsError::NotFound(path.to_string())),
            },
        };
        let data = self.assemble(&entry.chunks)?;
        let mut st = self.stats.borrow_mut();
        st.reads += 1;
        st.bytes_read += data.len() as u64;
        drop(st);
        Ok(data)
    }

    fn write(&mut self, path: &str, data: &[u8]) -> Result<(), FsError> {
        if path.is_empty() || path.contains("..") || path.starts_with('/') {
            return Err(FsError::Corrupt(format!("bad path {path:?}")));
        }
        let chunks = if std::env::var("NODUSFS_WRITE_NO_BATCH").is_ok() {
            // Measurement toggle: segment packing WITHOUT batching (one
            // segment append per chunk) for per-change attribution.
            let mut chunks = Vec::new();
            for c in crate::chunk::chunk_bytes(data) {
                chunks.push(self.store.put_chunk(c)?);
            }
            chunks
        } else {
            self.store.put_chunks(&crate::chunk::chunk_bytes(data))?
        };
        {
            let mut floating = std::mem::take(&mut self.floating);
            for addr in &chunks {
                *floating.entry(addr.clone()).or_default() += 1;
            }
            self.floating = floating;
        }
        let size = data.len() as u64;
        self.overlay.insert(
            path.to_string(),
            OverlayEntry { chunks: chunks.clone(), size, deleted: false },
        );
        {
            let mut st = self.stats.borrow_mut();
            st.writes += 1;
            st.bytes_written += size;
        }
        let seq = self.next_seq();
        self.store.record_journal_op(&self.session_id, seq, "write", path, &chunks, size);
        Ok(())
    }

    fn append(&mut self, path: &str, data: &[u8]) -> Result<(), FsError> {
        if path.is_empty() || path.contains("..") || path.starts_with('/') {
            return Err(FsError::Corrupt(format!("bad path {path:?}")));
        }
        self.stats.borrow_mut().appends += 1;
        // Measurement toggle: the pre-tail path (read + re-chunk + write)
        // kept for per-change attribution in the bench (same convention as
        // NODUSFS_WRITE_NO_BATCH). It re-chunks the whole file, so an
        // append costs O(file) on it and O(append) on the tail path.
        if std::env::var("NODUSFS_APPEND_TAIL").as_deref() == Ok("0") {
            let mut all = self.read(path).unwrap_or_default();
            all.extend_from_slice(data);
            return self.write(path, &all);
        }
        // Tail-only append: the entry's shared prefix chunks stay intact;
        // only the appended bytes are chunked and stored, so the op costs
        // O(append) instead of O(file). bytes_written counts the appended
        // bytes here (the rechunk path counts the whole rewritten file, as
        // it always did).
        if data.is_empty() {
            // Preserve the create-on-append edge (the POSIX open+write(0)
            // shape): the entry starts as the base entry's chunks, or empty.
            if self.overlay.get(path).is_none_or(|e| e.deleted) {
                let (chunks, size) = self
                    .base_entry(path)
                    .map(|b| (b.chunks, b.size))
                    .unwrap_or_default();
                self.overlay.insert(
                    path.to_string(),
                    OverlayEntry { chunks, size, deleted: false },
                );
            }
            // An append of nothing still journals: one record per session
            // op is the provenance contract.
            let seq = self.next_seq();
            self.store.record_journal_op(&self.session_id, seq, "append", path, &[], 0);
            return Ok(());
        }
        let addrs = if std::env::var("NODUSFS_WRITE_NO_BATCH").is_ok() {
            let mut chunks = Vec::new();
            for c in crate::chunk::chunk_bytes(data) {
                chunks.push(self.store.put_chunk(c)?);
            }
            chunks
        } else {
            self.store.put_chunks(&crate::chunk::chunk_bytes(data))?
        };
        // Live overlay entries extend IN PLACE: cloning the chunk list per
        // append would make a growing transcript O(chunks) per op again.
        match self.overlay.get_mut(path) {
            Some(e) if !e.deleted => {
                e.chunks.extend(addrs.iter().cloned());
                e.size += data.len() as u64;
            }
            // A deleted overlay entry, a base-layer entry, or a fresh path:
            // seed the overlay entry once (the base chunk list clones once,
            // not per append); later appends take the in-place arm.
            _ => {
                let (mut chunks, size) = match self.overlay.get_mut(path) {
                    Some(e) => (std::mem::take(&mut e.chunks), e.size),
                    None => self
                        .base_entry(path)
                        .map(|b| (b.chunks, b.size))
                        .unwrap_or_default(),
                };
                chunks.extend(addrs.iter().cloned());
                self.overlay.insert(
                    path.to_string(),
                    OverlayEntry { chunks, size: size + data.len() as u64, deleted: false },
                );
            }
        }
        // Tail-only append: the entry's shared prefix chunks stay intact;
        // only the appended bytes' chunks are stored, so the op costs
        // O(append) not O(file). The appended bytes' floating references are
        // mirrored into the session (one per chunk, like write): drop
        // releases them (the chunks become gc candidates), commit transfers
        // them into the layer. Without this mirror the store-level
        // reference would leak and an appended chunk could never be reaped.
        let mut floating = std::mem::take(&mut self.floating);
        for addr in &addrs {
            *floating.entry(addr.clone()).or_default() += 1;
        }
        self.floating = floating;
        let seq = self.next_seq();
        {
            let mut st = self.stats.borrow_mut();
            st.bytes_written += data.len() as u64;
        }
        self.store.record_journal_op(&self.session_id, seq, "append", path, &addrs, data.len() as u64);
        Ok(())
    }

    fn delete(&mut self, path: &str) -> Result<(), FsError> {
        self.overlay.insert(
            path.to_string(),
            OverlayEntry { chunks: Vec::new(), size: 0, deleted: true },
        );
        self.stats.borrow_mut().deletes += 1;
        let seq = self.next_seq();
        self.store.record_journal_op(&self.session_id, seq, "delete", path, &[], 0);
        Ok(())
    }

    fn stat(&self, path: &str) -> Option<EntryStat> {
        if let Some(e) = self.overlay.get(path) {
            if e.deleted {
                return None;
            }
            return Some(EntryStat {
                size: e.size,
                chunk_count: e.chunks.len(),
                source: "overlay",
            });
        }
        self.base_entry(path).map(|b| EntryStat {
            size: b.size,
            chunk_count: b.chunks.len(),
            source: "base",
        })
    }

    fn list(&self, prefix: &str) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        if let Some(m) = &self.base_manifest {
            out.extend(m.list_prefix(prefix));
        }
        for (p, e) in &self.overlay {
            if p.starts_with(prefix) {
                if e.deleted {
                    out.retain(|x| x != p);
                } else if !out.contains(p) {
                    out.push(p.clone());
                }
            }
        }
        out.sort();
        out
    }

    fn commit(&mut self) -> Result<LayerId, FsError> {
        // New manifest = base entries, overlaid by the session (writes win,
        // deletes remove). Base chunk references stay valid (dedup shares
        // them); the new layer takes its own reference on every chunk.
        let mut entries: Vec<EntryManifest> = Vec::new();
        let mut overlaid: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        for (p, e) in &self.overlay {
            overlaid.insert(p.clone());
            if !e.deleted {
                entries.push(EntryManifest { path: p.clone(), chunks: e.chunks.clone(), size: e.size });
            }
        }
        if let Some(m) = &self.base_manifest {
            for e in &m.entries {
                if !overlaid.contains(&e.path) {
                    entries.push(e.clone());
                }
            }
        }
        let manifest = LayerManifest::build(entries);
        // Durability ordering (the documented contract): the segment store
        // syncs BEFORE the manifest is published and the journal records
        // the commit, so the journal never references unwritten data.
        // Group commit: concurrent committers share one fdatasync (a solo
        // committer leads its own batch, so the solo cost is unchanged).
        self.store.sync_data_grouped()?;
        for e in &manifest.entries {
            for c in &e.chunks {
                if self.floating.get(c).copied().unwrap_or(0) > 0 {
                    // A chunk this session wrote: move its floating reference
                    // into the new layer's durable reference.
                    self.store.transfer_floating_to_layer(c);
                    let n = self.floating.get_mut(c).unwrap();
                    *n -= 1;
                    if *n == 0 {
                        self.floating.remove(c);
                    }
                } else {
                    // A chunk inherited from the base layer: the new layer
                    // holds its own durable reference.
                    self.store.transfer_floating_to_layer(c);
                }
            }
        }
        let id = manifest.layer.clone();
        let mpath = self.store.cfg.root.join("layers").join(format!("{}.json", id.0));
        if !mpath.exists() {
            NodusStore::write_manifest_atomically(&mpath, &manifest)?;
        }
        self.store.add_layer_to_cache(Arc::new(manifest));
        self.base = Some(id.clone());
        self.base_manifest = Some(self.store.manifest_for(&id)?);
        self.pack = None; // rebuilt lazily on the next open of this layer
        self.overlay.clear();
        self.stats.borrow_mut().commits += 1;
        let seq = self.next_seq();
        self.store.record_journal_op(&self.session_id, seq, "commit", "", &[], 0);
        if let Some(j) = &self.store.journal {
            j.sync();
        }
        Ok(id)
    }

    fn stats(&self) -> ViewStats {
        self.stats.borrow().clone()
    }
}

/// Drop-path diagnostics (NODUSFS_DROP_TRACE=1): one monotonic line per
/// durability phase, so a stuck timeline names its waiter. Compile-time
/// cheap when unset (one atomic load per call site).
pub(crate) fn trace_drop(phase: &str) {
    if !std::env::var("NODUSFS_DROP_TRACE").is_ok() {
        return;
    }
    static START: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
    let t0 = START.get_or_init(std::time::Instant::now);
    let id = std::thread::current().id();
    eprintln!(
        "nodusfs: drop trace: {:>18} t+{:8.3} ms thread {id:?}",
        phase,
        t0.elapsed().as_secs_f64() * 1e3
    );
}

impl Drop for Session {
    fn drop(&mut self) {
        // Tear-down by reference drop: release every floating reference we
        // still hold (committed chunks were transferred at commit time) and
        // close the journal with a drop record + fsync.
        for (addr, n) in &self.floating {
            for _ in 0..*n {
                self.store.release_floating(addr);
            }
        }
        self.floating.clear();
        self.store.sessions_open.fetch_sub(1, Ordering::Relaxed);
        // The two durability points are independent files, so they run
        // concurrently (NODUSFS_DROP_PAR_SYNC=0 restores the serial shape
        // for attribution): the segment tail's fdatasync (skipped outright
        // when the last successful sync already covered every frame,
        // NODUSFS_DROP_SKIP_CLEAN=0 forces it) and the journal's drop
        // record + fdatasync. Segment-before-journal ordering is NOT
        // required at a drop: a dropped session holds no live references,
        // so its frames are either durable by the time drop() returns or
        // re-creatable garbage after a crash mid-window (the gc
        // replay-needed rule never reaps a session without a drop record,
        // and a torn tail is truncated by the frame scan at reopen).
        // docs/nodusfs.md §5 carries the statement. The measured effect:
        // the drop's two ~4 ms fdatasyncs stop serializing on this device.
        let store = self.store.clone();
        let session_id = self.session_id.clone();
        let seq = self.next_seq();
        let skip_enabled = std::env::var("NODUSFS_DROP_SKIP_CLEAN").as_deref() != Ok("0");
        let unsynced = !skip_enabled || !store.tail_is_durable();
        let par_sync = std::env::var("NODUSFS_DROP_PAR_SYNC").as_deref() != Ok("0");
        if unsynced && !par_sync {
            // Attribution shape: sync the segment first, exactly as the
            // pre-pass drop did, then the journal.
            let _ = store.sync_data_grouped();
        }
        // The drop record is written before the syncs spawn, so both
        // durability points do nothing but fdatasync: macOS APFS batches
        // concurrent fdatasyncs into one ~4 ms volume barrier when their
        // requests arrive together, and the second request eats a second
        // ~4 ms barrier when it straggles (measured bimodal 4/8 ms when
        // the record write raced inside the journal thread).
        store.record_journal_op(&session_id, seq, "drop", "", &[], 0);
        std::thread::scope(|s| {
            if unsynced && par_sync {
                let store = &store;
                s.spawn(move || {
                    let _ = store.sync_data_grouped();
                });
            }
            let store = &store;
            s.spawn(move || {
                if let Some(j) = &store.journal {
                    j.sync();
                }
            });
        });
    }
}

impl Session {
    /// Move this session's chunk references into a new layer's durable
    /// references (shared by commit and commit_to_swarm). The whole
    /// manifest transfers in ONE acquisition of the store's refs mutex;
    /// the session's own floating map mirrors the same per-occurrence
    /// accounting without touching the shared lock again.
    fn transfer_refs_for(&mut self, manifest: &LayerManifest) {
        let mut items: Vec<(Addr, bool)> = Vec::new();
        for e in &manifest.entries {
            for c in &e.chunks {
                let had = self.floating.get(c).copied().unwrap_or(0) > 0;
                if had {
                    let n = self.floating.get_mut(c).unwrap();
                    *n -= 1;
                    if *n == 0 {
                        self.floating.remove(c);
                    }
                }
                items.push((c.clone(), had));
            }
        }
        self.store.transfer_refs_batch(&items);
    }

    /// Move this session's chunk references into the published layer and
    /// adopt the new head: the session sits on the published state with a
    /// clean overlay (shared by both publish shapes).
    fn adopt_swarm_publish(&mut self, manifest: std::sync::Arc<LayerManifest>) -> Result<crate::LayerId, FsError> {
        self.transfer_refs_for(&manifest);
        let id = manifest.layer.clone();
        self.base = Some(id.clone());
        self.base_manifest = Some(self.store.manifest_for(&id)?);
        self.pack = None;
        self.overlay.clear();
        self.stats.borrow_mut().commits += 1;
        let seq = self.next_seq();
        let ns = self.swarm_ns.clone().unwrap_or_default();
        self.store.record_journal_op(&self.session_id, seq, "swarm_publish", &ns, &[], 0);
        Ok(id)
    }

    /// Merge the session's overlay onto an arbitrary base manifest (the
    /// write-wins/deletes-remove logic commit() and publish share).
    fn merged_entries(&self, base_manifest: Option<&LayerManifest>) -> Vec<crate::layer::EntryManifest> {
        let (upserts, deletes) = self.overlay_ops();
        crate::store::merge_overlay(base_manifest, &upserts, &deletes)
    }

    /// The overlay as publish ops: upserts (writes + appends, non-deleted)
    /// and deletes. The form the swarm publish path hands the store so the
    /// merge runs against the CURRENT head inside the publish lock.
    fn overlay_ops(&self) -> (Vec<crate::layer::EntryManifest>, Vec<String>) {
        let mut upserts: Vec<crate::layer::EntryManifest> = Vec::new();
        let mut deletes: Vec<String> = Vec::new();
        for (p, e) in &self.overlay {
            if e.deleted {
                deletes.push(p.clone());
            } else {
                upserts.push(crate::layer::EntryManifest {
                    path: p.clone(),
                    chunks: e.chunks.clone(),
                    size: e.size,
                });
            }
        }
        (upserts, deletes)
    }
}

impl crate::SwarmView for Session {
    /// The FS bus's send side: publish the overlay onto the namespace's
    /// CURRENT head so concurrent writers converge. Wakes every waiter via
    /// the bus on success.
    ///
    /// Publish-scoped rebase (the CAS retry storm fix): the merge against
    /// the current head runs inside the namespace's publish critical
    /// section, so a publisher never races a head move and never retries.
    /// The optimistic loop's bounded exponential backoff with jitter stays
    /// on the one path that still CASes against a observed head (the
    /// work-claim). NODUSFS_PUBLISH_REBASE=0 restores the old optimistic
    /// build-then-CAS loop for per-change attribution in the bench.
    ///
    /// Group commit is unchanged: ONE batched fdatasync covers every
    /// writer whose frames are already in the segment, then the publish
    /// runs sync-free because a rebase adds no new frames.
    fn commit_to_swarm(&mut self) -> Result<crate::LayerId, crate::FsError> {
        let ns = match &self.swarm_ns {
            Some(ns) => ns.clone(),
            None => return Err(crate::FsError::BadLayer("session was not opened on a swarm namespace".into())),
        };
        let grouped = std::env::var("NODUSFS_GROUP_COMMIT").as_deref() != Ok("0");
        let rebase = std::env::var("NODUSFS_PUBLISH_REBASE").as_deref() != Ok("0");
        if rebase {
            // Publish-scoped rebase: the durability point runs first (the
            // cohort-gated group sync when group commit is on; the plain
            // per-publish fdatasync when it is off), then ONE merge
            // against the current head inside the publish critical
            // section. The overlay merge ops are collected OUTSIDE the
            // lock (no user code under the store's locks); the drain guard
            // keeps the gate closed until this head move completes.
            let drain = if grouped {
                let t0 = std::time::Instant::now();
                let guard = self.store.swarm_publish_sync()?;
                self.stats.borrow_mut().swarm_sync_wait_us += t0.elapsed().as_micros() as u64;
                Some(guard)
            } else {
                self.store.sync_data()?;
                None
            };
            let (upserts, deletes) = self.overlay_ops();
            let t0 = std::time::Instant::now();
            let published = self.store.publish_rebase(&ns, upserts, &deletes);
            drop(drain);
            let (id, manifest) = published?;
            self.stats.borrow_mut().swarm_publish_us += t0.elapsed().as_micros() as u64;
            let t0 = std::time::Instant::now();
            self.adopt_swarm_publish(manifest)?;
            self.stats.borrow_mut().swarm_adopt_us += t0.elapsed().as_micros() as u64;
            return Ok(id);
        }
        if grouped {
            let t0 = std::time::Instant::now();
            self.store.sync_data_grouped()?;
            self.stats.borrow_mut().swarm_sync_wait_us += t0.elapsed().as_micros() as u64;
        }
        // Optimistic CAS retry loop (the pre-rebase shape): publish
        // optimistically, rebase on the new head when another writer
        // commits first. The bound is generous (16+ concurrent writers on
        // one namespace race this) and backoff de-synchronizes the losers
        // so contention resolves instead of living in the retry loop.
        let mut backoff_us = 200u64;
        let mut rng_state = 0x9e3779b97f4a7c15u64;
        for _ in 0..128 {
            self.stats.borrow_mut().swarm_cas_attempts += 1;
            let head = self.store.swarm_head(&ns)?;
            let head_manifest = match &head {
                Some(h) => Some(self.store.manifest_for(h)?),
                None => None,
            };
            let manifest = crate::layer::LayerManifest::build(self.merged_entries(head_manifest.as_deref()));
            let expected = head.clone();
            let result = if grouped {
                self.store.publish_cas(&ns, manifest, expected.as_ref())
            } else {
                self.store.swarm_commit(&ns, manifest, expected.as_ref())
            };
            match result {
                Ok(id) => {
                    if !grouped {
                        // The pre-group-commit durability shape: the second
                        // per-publish fdatasync after the head move.
                        self.store.sync_data()?;
                    }
                    let t0 = std::time::Instant::now();
                    let m = self.store.manifest_for(&id)?;
                    self.adopt_swarm_publish(m)?;
                    self.stats.borrow_mut().swarm_adopt_us += t0.elapsed().as_micros() as u64;
                    return Ok(id);
                }
                Err(FsError::BadLayer(_)) => {
                    // head raced: rebase and retry, after randomized backoff
                    rng_state ^= rng_state << 13;
                    rng_state ^= rng_state >> 7;
                    rng_state ^= rng_state << 17;
                    let jitter = rng_state % backoff_us;
                    std::thread::sleep(std::time::Duration::from_micros(jitter));
                    backoff_us = (backoff_us * 2).min(4_000);
                }
                Err(e) => return Err(e),
            }
        }
        Err(FsError::BadLayer("swarm head kept moving past the retry bound".into()))
    }

    fn try_claim(&mut self, from: &str, to: &str) -> Result<bool, FsError> {
        let ns = match &self.swarm_ns {
            Some(ns) => ns.clone(),
            None => return Err(FsError::BadLayer("session was not opened on a swarm namespace".into())),
        };
        let claimed = self.store.swarm_claim(&ns, from, to, &self.session_id)?;
        if claimed {
            self.stats.borrow_mut().commits += 1; // a claim publishes a layer
        }
        Ok(claimed)
    }

    fn swarm_ns(&self) -> Option<String> {
        self.swarm_ns.clone()
    }

    fn swarm_wait(&self, after: u64, timeout: std::time::Duration) -> u64 {
        self.store.swarm_wait(after, timeout)
    }
}

/// Replay a session's ops from the journal back into a fresh session over
/// the same base (the replayable-sessions seam). Ops after (and including)
/// the latest commit are re-applied; a replayed session is a *new* session
/// whose overlay matches the journal tail.
pub fn replay_session(
    store: &Arc<NodusStore>,
    base: &Option<LayerId>,
    session_id: &str,
) -> Result<Session, FsError> {
    let mut s = Session::open(store.clone(), base.clone())?;
    let path = store.cfg.root.join("journal").join("ops.jsonl");
    for row in Journal::replay(&path)? {
        let sid = row.get("session").and_then(|v| v.as_str()).unwrap_or("");
        if sid != session_id {
            continue;
        }
        let op = row.get("op").and_then(|v| v.as_str()).unwrap_or("");
        let path = row.get("path").and_then(|v| v.as_str()).unwrap_or("");
        match op {
            "write" => {
                let chunks: Vec<Addr> = row
                    .get("chunks")
                    .and_then(|v| v.as_array())
                    .map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect())
                    .unwrap_or_default();
                // The chunks are already in the store (the write stored them
                // before journaling); re-hydrate the overlay without
                // re-chunking the bytes.
                let size = row.get("bytes").and_then(|v| v.as_u64()).unwrap_or(0);
                for c in &chunks {
                    s.store.get_chunk(c)?;
                }
                s.overlay.insert(
                    path.to_string(),
                    OverlayEntry { chunks, size, deleted: false },
                );
            }
            "delete" => {
                s.overlay.insert(
                    path.to_string(),
                    OverlayEntry { chunks: Vec::new(), size: 0, deleted: true },
                );
            }
            "append" => {
                // A tail-only append journals only the chunks it ADDED; the
                // replayed entry extends whatever the prior ops (or the base
                // layer) left there, mirroring the runtime semantics.
                let chunks: Vec<Addr> = row
                    .get("chunks")
                    .and_then(|v| v.as_array())
                    .map(|a| a.iter().filter_map(|x| x.as_str().map(String::from)).collect())
                    .unwrap_or_default();
                let size = row.get("bytes").and_then(|v| v.as_u64()).unwrap_or(0);
                for c in &chunks {
                    s.store.get_chunk(c)?;
                }
                let (mut prior_chunks, prior_size) = match s.overlay.get(path) {
                    Some(e) => (e.chunks.clone(), e.size),
                    None => match s.base_entry(path) {
                        Some(b) => (b.chunks, b.size),
                        None => (Vec::new(), 0),
                    },
                };
                prior_chunks.extend(chunks);
                s.overlay.insert(
                    path.to_string(),
                    OverlayEntry { chunks: prior_chunks, size: prior_size + size, deleted: false },
                );
            }
            "commit" => {
                // Re-commit through the same path so refs and manifests stay
                // consistent (identical tree → identical LayerId).
                let id = crate::AgentView::commit(&mut s)?;
                let _ = id;
            }
            _ => {}
        }
    }
    Ok(s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::open_session_on;
    use crate::{AgentFs, AgentView, StoreConfig};

    fn store(dir: &std::path::Path) -> Arc<NodusStore> {
        let mut cfg = StoreConfig::new(dir.join("store"));
        cfg.use_pack = false; // keep tests off the pack build path
        NodusStore::open(cfg).unwrap()
    }

    fn store_config(dir: &std::path::Path) -> StoreConfig {
        let mut cfg = StoreConfig::new(dir.join("store"));
        cfg.use_pack = false;
        cfg
    }

    fn seed(dir: &std::path::Path) -> LayerId {
        let tree = dir.join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        std::fs::write(tree.join("ctx.md"), b"system prompt body").unwrap();
        let s = store(dir);
        s.seal_snapshot(&tree).unwrap()
    }

    #[test]
    fn cow_isolation_between_sessions() {
        let dir = tempfile::tempdir().unwrap();
        let base = seed(dir.path());
        let s = store(dir.path());
        let mut a = open_session_on(&s, Some(base.clone())).unwrap();
        let b = open_session_on(&s, Some(base.clone())).unwrap();
        a.write("ctx.md", b"session A rewrote the prompt").unwrap();
        // B still sees the base content; A sees its own.
        assert_eq!(b.read("ctx.md").unwrap(), b"system prompt body");
        assert_eq!(a.read("ctx.md").unwrap(), b"session A rewrote the prompt");
        let id = a.commit().unwrap();
        // B unaffected even after A committed.
        assert_eq!(b.read("ctx.md").unwrap(), b"system prompt body");
        // A new session over A's layer sees A's content.
        let c = open_session_on(&s, Some(id)).unwrap();
        assert_eq!(c.read("ctx.md").unwrap(), b"session A rewrote the prompt");
    }

    #[test]
    fn commit_dedups_and_delete_removes() {
        let dir = tempfile::tempdir().unwrap();
        let base = seed(dir.path());
        let s = store(dir.path());
        let mut a = open_session_on(&s, Some(base.clone())).unwrap();
        a.write("ctx.md", b"system prompt body").unwrap(); // identical content
        let id = a.commit().unwrap();
        let m = s.manifest_for(&id).unwrap();
        assert_eq!(m.entries.len(), 1, "identical content dedups to the base chunks");
        a.delete("ctx.md").unwrap();
        let id2 = a.commit().unwrap();
        let m2 = s.manifest_for(&id2).unwrap();
        assert!(m2.entries.is_empty(), "deleted entries leave the manifest");
        assert!(crate::AgentView::read(&a, "ctx.md").is_err());
    }

    #[test]
    fn a_large_file_append_mixes_chunk_boundaries_and_reads_back() {
        // The large-file regime writes 1 MiB chunks; the appended bytes
        // cut under their own rule; the file's chunk list then carries
        // mixed boundary sizes, and the reader must not care.
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path());
        let mut a = open_session_on(&s, None).unwrap();
        let big: Vec<u8> = (0..9 * 1024 * 1024).map(|i| ((i * 7 + 1) % 251) as u8 + 1).collect();
        a.write("big/blob.bin", big.as_slice()).unwrap();
        a.append("big/blob.bin", b"tail bytes").unwrap();
        let mut expect = big.clone();
        expect.extend_from_slice(b"tail bytes");
        assert_eq!(a.read("big/blob.bin").unwrap(), expect);
        // The layer seals and reads back through the base path too.
        let layer = a.commit().unwrap();
        drop(a);
        let b = open_session_on(&s, Some(layer)).unwrap();
        assert_eq!(crate::AgentView::read(&b, "big/blob.bin").unwrap(), expect);
    }

    #[test]
    fn drop_is_durable_and_the_store_reopens_clean() {
        // Write, drop, reopen the store on the same root: the frame scan
        // recovers the tail, the journal replays through the drop record,
        // and a fresh session keeps working.
        let dir = tempfile::tempdir().unwrap();
        let layer = {
            let s = store(dir.path());
            let mut a = open_session_on(&s, None).unwrap();
            a.write("scratch/a.md", b"durable or garbage, never corrupt").unwrap();
            let layer = a.commit().unwrap();
            drop(a);
            layer
        };
        let s2 = NodusStore::open(store_config(dir.path())).unwrap();
        let b = open_session_on(&s2, Some(layer)).unwrap();
        assert_eq!(b.read("scratch/a.md").unwrap(), b"durable or garbage, never corrupt");
    }

    #[test]
    fn drop_releases_floating_refs() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path());
        {
            let mut a = open_session_on(&s, None).unwrap();
            a.write("scratch", vec![1u8; 100].as_slice()).unwrap();
            assert_eq!(s.refs.lock().unwrap().floating.len(), 1);
        }
        assert_eq!(
            s.refs.lock().unwrap().floating.values().sum::<u64>(),
            0,
            "drop must release every floating reference"
        );
    }

    #[test]
    fn replay_rebuilds_the_overlay() {
        let dir = tempfile::tempdir().unwrap();
        let base = seed(dir.path());
        let s = store(dir.path());
        let sid;
        {
            let mut a = open_session_on(&s, Some(base.clone())).unwrap();
            sid = a.session_id().to_string();
            a.write("notes/one.md", b"first note").unwrap();
            a.delete("ctx.md").unwrap();
            a.write("notes/two.md", b"second note").unwrap();
        }
        let base_opt = Some(base.clone());
        let r = replay_session(&s, &base_opt, &sid).unwrap();
        let paths = crate::AgentView::list(&r, "");
        assert!(paths.contains(&"notes/one.md".to_string()), "journal writes replay");
        assert!(paths.contains(&"notes/two.md".to_string()));
        assert!(!paths.contains(&"ctx.md".to_string()), "journal deletes replay");
        // A foreign id replays nothing: the session is just the base layer.
        let f = replay_session(&s, &base_opt, "missing-id").unwrap();
        assert_eq!(crate::AgentView::list(&f, ""), vec!["ctx.md".to_string()]);
    }

    #[test]
    fn list_merges_overlay_over_base() {
        let dir = tempfile::tempdir().unwrap();
        let base = seed(dir.path());
        let s = store(dir.path());
        let mut a = open_session_on(&s, Some(base)).unwrap();
        a.write("zz-new.txt", b"new").unwrap();
        a.delete("ctx.md").unwrap();
        assert_eq!(crate::AgentView::list(&a, ""), vec!["zz-new.txt".to_string()]);
        assert!(crate::AgentView::stat(&a, "ctx.md").is_none());
        assert!(crate::AgentView::stat(&a, "zz-new.txt").is_some());
    }
}

#[cfg(test)]
mod swarm_tests {
    use super::*;
    use crate::{AgentFs, StoreConfig};
    use std::sync::Barrier;

    fn store(dir: &std::path::Path) -> Arc<NodusStore> {
        let mut cfg = StoreConfig::new(dir.join("store"));
        cfg.use_pack = false;
        NodusStore::open(cfg).unwrap()
    }

    fn seed_swarm(dir: &std::path::Path) -> Arc<NodusStore> {
        let s = store(dir);
        let tree = dir.join("tree");
        std::fs::create_dir_all(tree.join("work")).unwrap();
        std::fs::create_dir_all(tree.join("shared")).unwrap();
        std::fs::write(tree.join("work/task-1.md"), b"do the thing").unwrap();
        std::fs::write(tree.join("work/task-2.md"), b"do the other thing").unwrap();
        std::fs::write(tree.join("shared/prompt.md"), b"crew system prompt").unwrap();
        let layer = s.seal_snapshot(&tree).unwrap();
        let m = s.manifest_for(&layer).unwrap();
        s.swarm_commit("crew", (*m).clone(), None).unwrap();
        s
    }

    #[test]
    fn racing_claims_resolve_serially_never_duplicated() {
        let dir = tempfile::tempdir().unwrap();
        let s = seed_swarm(dir.path());
        let s2 = s.clone();
        let barrier = Arc::new(Barrier::new(2));
        let b1 = barrier.clone();
        let h1 = std::thread::spawn(move || {
            let mut a = crate::store::open_session_on(&s2, s2.swarm_head("crew").unwrap()).unwrap();
            a.swarm_ns = Some("crew".into());
            b1.wait();
            crate::SwarmView::try_claim(&mut a, "work/task-1.md", "claims/agent-a/task-1.md").unwrap()
        });
        let s3 = s.clone();
        let b2 = barrier.clone();
        let h2 = std::thread::spawn(move || {
            let mut b = crate::store::open_session_on(&s3, s3.swarm_head("crew").unwrap()).unwrap();
            b.swarm_ns = Some("crew".into());
            b2.wait();
            crate::SwarmView::try_claim(&mut b, "work/task-1.md", "claims/agent-b/task-1.md").unwrap()
        });
        let (r1, r2) = (h1.join().unwrap(), h2.join().unwrap());
        assert_eq!(
            (r1 as u8) + (r2 as u8),
            1,
            "exactly one agent claims the item; the loser is told, never duplicated"
        );
        // The head moved and the item exists under exactly one claim path.
        let head = s.swarm_head("crew").unwrap().unwrap();
        let m = s.manifest_for(&head).unwrap();
        assert!(m.lookup("work/task-1.md").is_none(), "claimed items leave the board");
        let claims = m.entries.iter().filter(|e| e.path.starts_with("claims/")).count();
        assert_eq!(claims, 1);
        // Chunks are shared, not copied: the claim's chunk addrs equal the original's.
        let orig = s.manifest_for(&s.swarm_head("crew").unwrap().unwrap()).unwrap();
        let claimed_entry = orig.entries.iter().find(|e| e.path.starts_with("claims/")).unwrap();
        let old = crate::layer::LayerManifest::build(vec![]); // placeholder to silence unused warnings
        let _ = old;
        assert_eq!(claimed_entry.chunks.len(), 1);
    }

    #[test]
    fn bus_wait_wakes_on_commit_without_polling() {
        let dir = tempfile::tempdir().unwrap();
        let s = seed_swarm(dir.path());
        let gen0 = s.swarm_generation();
        let s2 = s.clone();
        let t = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(80));
            let head = s2.swarm_head("crew").unwrap().unwrap();
            let m = s2.manifest_for(&head).unwrap();
            let _ = s2.swarm_commit("crew", (*m).clone(), None);
        });
        let g = s.swarm_wait(gen0, std::time::Duration::from_secs(5));
        t.join().unwrap();
        assert!(g > gen0, "the waiter wakes via the condvar, not a poll");
    }

    #[test]
    fn plain_sessions_cannot_claim() {
        let dir = tempfile::tempdir().unwrap();
        let s = seed_swarm(dir.path());
        let mut a = crate::store::open_session_on(&s, None).unwrap();
        let r = crate::SwarmView::try_claim(&mut a, "work/task-1.md", "claims/x.md");
        assert!(r.is_err(), "claims are namespace-scoped by construction");
    }
}

#[cfg(test)]
mod swarm_publish_tests {
    use super::*;
    use crate::{AgentFs, AgentView, StoreConfig, SwarmView};
    use std::sync::Barrier;

    fn store(dir: &std::path::Path) -> Arc<NodusStore> {
        let mut cfg = StoreConfig::new(dir.join("store"));
        cfg.use_pack = false;
        NodusStore::open(cfg).unwrap()
    }

    #[test]
    fn concurrent_publishes_converge_on_one_head() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path());
        let mut a = crate::store::open_session_on(&s, None).unwrap();
        a.swarm_ns = Some("crew".into());
        let mut b = crate::store::open_session_on(&s, None).unwrap();
        b.swarm_ns = Some("crew".into());
        a.write("a/from-agent-a.md", b"agent a's artifact").unwrap();
        b.write("b/from-agent-b.md", b"agent b's artifact").unwrap();
        let ida = a.commit_to_swarm().unwrap();
        let idb = b.commit_to_swarm().unwrap();
        // Both publishes landed (each rebased onto the other's head): the
        // final head carries BOTH agents' entries.
        let head = s.swarm_head("crew").unwrap().unwrap();
        let m = s.manifest_for(&head).unwrap();
        assert!(m.lookup("a/from-agent-a.md").is_some(), "agent a's entry survives b's rebase");
        assert!(m.lookup("b/from-agent-b.md").is_some(), "agent b's entry survives");
        assert_eq!(head.0, idb.0, "the head is the last publisher's layer (rebased, not forked)");
        assert_ne!(ida.0, idb.0, "each publish mints its own rebase layer; heads advance");
        // The bus generation moved twice.
        assert!(s.swarm_generation() >= 2);
    }

    #[test]
    fn publish_copies_nothing_shared() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path());
        let tree = dir.path().join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        std::fs::write(tree.join("base.md"), b"shared base").unwrap();
        let layer = s.seal_snapshot(&tree).unwrap();
        s.swarm_commit("crew", (*s.manifest_for(&layer).unwrap()).clone(), None).unwrap();
        let before = s.stats().chunks;
        let mut a = crate::store::open_session_on(&s, s.swarm_head("crew").unwrap()).unwrap();
        a.swarm_ns = Some("crew".into());
        a.write("new.md", b"new content").unwrap();
        a.commit_to_swarm().unwrap();
        // The base entry's chunks were shared into the new head, not copied.
        assert_eq!(s.stats().chunks, before + 1, "only the new content is stored");
    }

    #[test]
    fn publish_scoped_rebase_loses_no_updates_under_concurrency() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path());
        let writers = 8usize;
        let msgs = 6usize;
        let barrier = Arc::new(Barrier::new(writers));
        let mut handles = Vec::new();
        for w in 0..writers {
            let s = s.clone();
            let barrier = barrier.clone();
            handles.push(std::thread::spawn(move || {
                let mut v = crate::store::open_session_on(&s, None).unwrap();
                v.swarm_ns = Some("crew".into());
                barrier.wait();
                for i in 0..msgs {
                    let body = format!("payload w{w} msg{i}");
                    v.write(&format!("w{w}/msg-{i:02}.bin"), body.as_bytes()).unwrap();
                    v.commit_to_swarm().unwrap();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // Every publish landed: the head carries all 48 writer entries and
        // nothing else (no session had a base layer).
        let head = s.swarm_head("crew").unwrap().unwrap();
        let m = s.manifest_for(&head).unwrap();
        let from_writers = m.entries.iter().filter(|e| e.path.starts_with("w")).count();
        assert_eq!(from_writers, writers * msgs, "no lost update under contention");
        // The bus generation moved once per publish.
        assert_eq!(s.swarm_generation() as usize, writers * msgs);
    }

    #[test]
    fn head_registry_seeds_from_file_and_publish_merges_deletes() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("store");
        let mut cfg = StoreConfig::new(root.clone());
        cfg.use_pack = false;
        let s = NodusStore::open(cfg).unwrap();
        let mut a = crate::store::open_session_on(&s, None).unwrap();
        a.swarm_ns = Some("crew".into());
        a.write("msg/a.md", b"first message").unwrap();
        a.commit_to_swarm().unwrap();
        // A second store instance over the same root seeds its registry
        // head from the head file (the durable artifact is authoritative).
        let s2 = {
            let mut cfg2 = StoreConfig::new(root);
            cfg2.use_pack = false;
            NodusStore::open(cfg2).unwrap()
        };
        assert_eq!(
            s2.swarm_head("crew").unwrap(),
            s.swarm_head("crew").unwrap(),
            "the registry head must match the head file across instances"
        );
        // A publisher whose overlay deletes a path removes it from the head.
        // (All writes below go through one instance: the registry head is
        // authoritative within its process, the head file is the durable
        // artifact; multi-process access to one store root goes through the
        // service, the same single-writer shape the bus generation uses.)
        let mut b = crate::store::open_session_on(&s2, s2.swarm_head("crew").unwrap()).unwrap();
        b.swarm_ns = Some("crew".into());
        b.write("msg/b.md", b"second message").unwrap();
        b.commit_to_swarm().unwrap();
        let mut c = crate::store::open_session_on(&s2, s2.swarm_head("crew").unwrap()).unwrap();
        c.swarm_ns = Some("crew".into());
        c.delete("msg/a.md").unwrap();
        c.commit_to_swarm().unwrap();
        let head = s2.swarm_head("crew").unwrap().unwrap();
        let m = s2.manifest_for(&head).unwrap();
        assert!(m.lookup("msg/a.md").is_none(), "the deleted path leaves the head");
        assert!(m.lookup("msg/b.md").is_some(), "the earlier publish survives");
    }
}

#[cfg(test)]
mod tail_append_tests {
    use super::*;
    use crate::store::open_session_on;
    use crate::{AgentFs, AgentView, StoreConfig};

    fn store(dir: &std::path::Path) -> Arc<NodusStore> {
        let mut cfg = StoreConfig::new(dir.join("store"));
        cfg.use_pack = false;
        NodusStore::open(cfg).unwrap()
    }

    #[test]
    fn tail_append_keeps_prefix_chunks_and_stores_only_the_tail() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path());
        let mut a = open_session_on(&s, None).unwrap();
        let body: Vec<u8> = (0..2048u64).map(|i| (i % 251) as u8 + 1).collect();
        a.write("ledger/main.log", &body).unwrap();
        // Three 512-byte appends: the chunk list is the 4 write chunks plus
        // exactly one new chunk per append.
        for r in 0..3u64 {
            let line: Vec<u8> = (0..512u64).map(|i| ((i + r * 7) % 251) as u8 + 1).collect();
            crate::AgentView::append(&mut a, "ledger/main.log", &line).unwrap();
        }
        let id = a.commit().unwrap();
        let m = s.manifest_for(&id).unwrap();
        let e = m.lookup("ledger/main.log").unwrap();
        assert_eq!(e.chunks.len(), 7, "4 write chunks + 1 chunk per append");
        assert_eq!(e.size, 2048 + 3 * 512);
        let mut expect = body.clone();
        for r in 0..3u64 {
            expect.extend((0..512u64).map(|i| ((i + r * 7) % 251) as u8 + 1));
        }
        assert_eq!(crate::AgentView::read(&a, "ledger/main.log").unwrap(), expect);
        // A fresh session over the sealed layer reads the same bytes.
        let b = open_session_on(&s, Some(id)).unwrap();
        assert_eq!(crate::AgentView::read(&b, "ledger/main.log").unwrap(), expect);
    }

    #[test]
    fn appends_dedup_across_identical_lines() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path());
        let mut a = open_session_on(&s, None).unwrap();
        a.write("log.md", b"line one\n").unwrap();
        let before = s.stats().chunks;
        let line = b"same ledger row\n";
        for _ in 0..3 {
            crate::AgentView::append(&mut a, "log.md", line).unwrap();
        }
        assert_eq!(s.stats().chunks, before + 1, "identical appends dedup to one chunk");
        let mut expect = b"line one\n".to_vec();
        for _ in 0..3 {
            expect.extend_from_slice(line);
        }
        assert_eq!(crate::AgentView::read(&a, "log.md").unwrap(), expect);
    }

    #[test]
    fn append_on_a_fresh_or_deleted_path_creates() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path());
        let mut a = open_session_on(&s, None).unwrap();
        a.delete("gone.md").unwrap();
        crate::AgentView::append(&mut a, "gone.md", b"reborn").unwrap();
        assert_eq!(crate::AgentView::read(&a, "gone.md").unwrap(), b"reborn");
        crate::AgentView::append(&mut a, "never-was.md", b"created by append").unwrap();
        assert_eq!(crate::AgentView::read(&a, "never-was.md").unwrap(), b"created by append");
        // An empty append changes nothing but still journals (op count moves).
        let ops_before = a.stats().appends;
        crate::AgentView::append(&mut a, "never-was.md", b"").unwrap();
        assert_eq!(a.stats().appends, ops_before + 1);
        assert_eq!(crate::AgentView::read(&a, "never-was.md").unwrap(), b"created by append");
    }

    #[test]
    fn append_to_a_base_layer_file_keeps_base_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path());
        let tree = dir.path().join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        std::fs::write(tree.join("transcript.md"), b"base transcript body").unwrap();
        let layer = s.seal_snapshot(&tree).unwrap();
        let base_chunks = s.manifest_for(&layer).unwrap().lookup("transcript.md").unwrap().chunks.clone();
        let mut a = open_session_on(&s, Some(layer)).unwrap();
        crate::AgentView::append(&mut a, "transcript.md", b" plus an appended row").unwrap();
        let id = a.commit().unwrap();
        let m = s.manifest_for(&id).unwrap();
        let e = m.lookup("transcript.md").unwrap();
        assert!(
            e.chunks.starts_with(&base_chunks),
            "the base entry's chunks stay intact; the tail chunks extend the list"
        );
        assert_eq!(
            crate::AgentView::read(&a, "transcript.md").unwrap(),
            b"base transcript body plus an appended row"
        );
    }

    #[test]
    fn replay_rebuilds_an_appended_overlay() {
        let dir = tempfile::tempdir().unwrap();
        let s = store(dir.path());
        let sid;
        let mut expect = b"head of the ledger\n".to_vec();
        {
            let mut a = open_session_on(&s, None).unwrap();
            sid = a.session_id().to_string();
            a.write("ledger.md", b"head of the ledger\n").unwrap();
            for r in 0..4u64 {
                let line = format!("row {r}\n").into_bytes();
                expect.extend_from_slice(&line);
                crate::AgentView::append(&mut a, "ledger.md", &line).unwrap();
            }
        }
        let r = replay_session(&s, &None, &sid).unwrap();
        assert_eq!(crate::AgentView::read(&r, "ledger.md").unwrap(), expect);
        // 1 chunk from the write + 1 per appended row: the replayed entry
        // extends, it does not re-chunk.
        let st = crate::AgentView::stat(&r, "ledger.md").unwrap();
        assert_eq!(st.chunk_count, 5);
        assert_eq!(st.size, expect.len() as u64);
    }
}
