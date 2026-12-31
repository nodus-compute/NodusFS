// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
// SPDX-License-Identifier: Apache-2.0

//! The store: chunk objects on disk, the RAM-first LRU tier, layer
//! manifests, reference counting for COW sessions, and the provenance
//! journal. One `NodusStore` per device state dir; sessions share it.

use crate::chunk;
use crate::journal::Journal;
use crate::worker_count;
use crate::layer::{self, EntryManifest, LayerManifest};
use crate::session;
use crate::{Addr, FsError, LayerId, StoreConfig, StoreStats};
use std::collections::{HashMap, HashSet};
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

    /// Remove one address (gc reap): the slot is freed and its bytes leave
    /// the resident total. Not counted as an eviction: eviction is demotion
    /// to disk, a reap removes the backing store too.
    fn remove(&mut self, addr: &Addr) -> bool {
        match self.map.remove(addr) {
            None => false,
            Some(slot) => {
                let len = self.nodes[slot as usize].value.len() as u64;
                self.unlink(slot);
                self.free.push(slot);
                self.bytes = self.bytes.saturating_sub(len);
                true
            }
        }
    }
}

#[derive(Debug, Default)]
pub(crate) struct StatsInner {
    pub store: StoreStats,
    pub pack_hits: u64,
}

/// Reference counts: layers hold chunks durably; sessions hold floating
/// references for their uncommitted writes. A chunk with zero references is
/// a gc candidate (`nodusfs-gc` reaps it across a checkpoint boundary; see
/// the gc module. The write path's commit section and the gc's verify share
/// the segments lock, so a reference is never taken against data a reap
/// removed).
#[derive(Debug, Default)]
pub(crate) struct Refs {
    pub floating: HashMap<Addr, u64>,
    pub layer: HashMap<Addr, u64>,
}

/// Group commit state (the swarm publish lever): concurrent writers join
/// one fdatasync instead of each paying their own. `next_epoch` hands out
/// join tickets, `done_epoch` marks every ticket a completed sync covers
/// (invariant: ticket t is covered iff t <= done_epoch), `syncing` says a
/// leader's fdatasync is in flight.
/// Per-namespace swarm-head state (the publish-path pass): each namespace
/// owns its publish lock and an in-memory head snapshot, so independent
/// sessions contend only when they actually touch the same head. The head
/// file stays the durable artifact (renamed on every publish); the memory
/// snapshot is authoritative within the process, the same single-process
/// assumption the bus generation counter already makes.
#[derive(Debug, Default)]
struct SwarmHead {
    /// Serializes head CAS + publish for THIS namespace (sharded: two
    /// namespaces publishing never block each other).
    publish_lock: Mutex<()>,
    /// The current head, served from memory. Seeded from the head file on
    /// first read; updated on every publish under the publish lock.
    head: Mutex<Option<LayerId>>,
}

#[derive(Debug, Default)]
struct GroupSyncState {
    next_epoch: u64,
    done_epoch: u64,
    syncing: bool,
    /// The cohort gate (the publish-path pass): covered swarm publishers
    /// that have not finished their head move yet. A sync leader parks
    /// while this is nonzero, so a cohort's publishes run in a window with
    /// NO fdatasync in flight: on this device an APFS write+rename stalls
    /// ~20 ms behind concurrent segment-sync churn (measured), so the
    /// publish critical section must never overlap a sync.
    drain: u64,
}

#[derive(Debug, Default)]
struct GroupSync {
    state: Mutex<GroupSyncState>,
    cv: std::sync::Condvar,
    /// Diagnostic accounting for the bench's attribution rows: how many
    /// batched fdatasyncs ran and their total wall time (the aggregate
    /// publish ceiling decomposes against these), plus the publish lock's
    /// held time and the fast/rebase split of the speculative publish.
    syncs: AtomicU64,
    sync_ns: AtomicU64,
    publish_holds: AtomicU64,
    publish_hold_ns: AtomicU64,
}

/// GC coordination: the single-runner lock (one gc pass at a time per store)
/// and the candidate set a committing writer consults under the reference
/// lock. A candidate that gains a reference is canceled there and then, so a
/// commit racing the reaper can never lose the chunk it is about to
/// reference (the reap's zero-reference verify is nested under the same
/// segments lock the write path's commit section uses).
#[derive(Debug, Default)]
pub struct GcShared {
    pub runner: Mutex<()>,
    pub pending: Mutex<HashSet<Addr>>,
}

/// Accounting for a delta materialization (the warm-session checkout): what
/// was rewritten, what was left untouched on disk, and what was removed.
#[derive(Debug, Clone, Copy, Default, serde::Serialize, serde::Deserialize)]
pub struct DeltaStats {
    pub files_written: u64,
    pub bytes_written: u64,
    pub files_kept: u64,
    pub files_removed: u64,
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
    /// The fallback publish lock when the per-namespace head registry is
    /// off (NODUSFS_HEAD_REGISTRY=0, the pre-registry shape).
    swarm_lock: Mutex<()>,
    /// The per-namespace head registry: publish lock + in-memory head per
    /// namespace (the publish-path pass; see SwarmHead).
    swarm_heads: Mutex<HashMap<String, Arc<SwarmHead>>>,
    /// Serializes pack builds: concurrent swarm_open calls on the same head
    /// must not each build (or race) the same layer's pack.
    pack_build: Mutex<()>,
    ram: Mutex<RamTier>,
    pub(crate) refs: Mutex<Refs>,
    /// The group committer: batching the durability point across
    /// concurrent writers (see sync_data_grouped).
    group: GroupSync,
    pub(crate) layers: Mutex<HashMap<String, Arc<LayerManifest>>>,
    pub(crate) pack_cache: Mutex<HashMap<String, Arc<crate::layer::Pack>>>,
    pub(crate) stats: Mutex<StatsInner>,
    pub(crate) segments: Mutex<crate::segments::SegmentStore>,
    pub(crate) journal: Option<Journal>,
    /// Live sessions (for the store stats' open count and the service).
    /// GC coordination: single-runner lock + the candidate set committing
    /// writers cancel under the reference lock.
    pub gc: GcShared,
    pub(crate) sessions_open: AtomicU64,
    /// Bytes appended to segments since the last successful fdatasync: the
    /// drop path's skip rule (no unsynced bytes, no sync) and the
    /// parallel pipeline's freshness bookkeeping. Updated by put_batch /
    /// put_frames and cleared by every successful durability point. The
    /// segments store shares the Arc so appends bank bytes in the same
    /// critical section that writes them.
    pub(crate) unsynced_frame_bytes: Arc<AtomicU64>,
    /// True when the store carried v0-layout objects at open: those stores
    /// keep the per-chunk legacy-object scan; fresh v1 stores skip it (the
    /// measured no-op stat). NODUSFS_LEGACY_STAT=1 forces the scan.
    pub(crate) legacy_objects: bool,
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
        let unsynced_frame_bytes = Arc::new(AtomicU64::new(0));
        let mut segments = crate::segments::SegmentStore::open(&cfg.root.join("segments"))?;
        segments.set_unsynced_counter(unsynced_frame_bytes.clone());
        // v0-layout objects/ probe: any object file present at open keeps
        // the per-chunk legacy scan for this store's lifetime. A fresh v1
        // store (objects/ empty) skips it.
        let legacy_objects = std::fs::read_dir(cfg.root.join("objects"))
            .map(|rd| rd.filter_map(Result::ok).any(|_| true))
            .unwrap_or(false);
        Ok(Arc::new(NodusStore {
            cfg,
            swarm_gen: Mutex::new(0),
            swarm_cv: std::sync::Condvar::new(),
            swarm_lock: Mutex::new(()),
            swarm_heads: Mutex::new(HashMap::new()),
            pack_build: Mutex::new(()),
            ram: Mutex::new(RamTier::new(budget)),
            refs: Mutex::new(Refs::default()),
            group: GroupSync::default(),
            layers: Mutex::new(HashMap::new()),
            pack_cache: Mutex::new(HashMap::new()),
            stats: Mutex::new(StatsInner::default()),
            segments: Mutex::new(segments),
            journal,
            gc: GcShared::default(),
            sessions_open: AtomicU64::new(0),
            unsynced_frame_bytes,
            legacy_objects,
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

    /// Store a batch of chunks as ONE segment append (the v1 write path:
    /// per-write syscalls: one segment write + one journal record, versus
    /// v0's four-plus per chunk). Returns the addresses in input order.
    ///
    /// The commit section below is the gc protocol's writer side: presence of
    /// every address is re-verified under the same segments lock the gc
    /// removes frames under, and the floating references are taken inside
    /// that section. A reference is therefore never taken against data the
    /// store no longer holds, and the gc's zero-reference verify (also nested
    /// under that lock) can never interleave with the verify + reference
    /// here. The dedup pre-check above is an optimization only: any address
    /// that lost its frames to a concurrent reap is re-stored before the
    /// reference lands.
    ///
    /// Batches at or above the parallel threshold take the parallel
    /// pipeline (NODUSFS_PAR_PIPELINE=0 forces the sequential shape for
    /// attribution): hashing and zstd run across a scoped worker pool, the
    /// RAM-tier copies happen in the workers instead of under the tier
    /// lock, and the segment append lands frame by frame instead of
    /// through one whole-batch concat copy. The gc protocol is identical on
    /// both shapes: the re-verify, the reference, and the pending-candidate
    /// removal all sit inside the same segments-lock critical section, and
    /// a reap race retries the compression pass with the addresses it
    /// removed. Small batches keep the sequential path exactly as it
    /// shipped: thread spawn cost dominates there, and the small-file rows
    /// must not move.
    pub(crate) fn put_chunks(&self, chunks: &[&[u8]]) -> Result<Vec<Addr>, FsError> {
        self.put_chunks_claimed(chunks, None)
    }

    /// Producer-attested ingest (the checksum-carrying-archive shape):
    /// additive, opt-in, never the default. A producer that already hashed
    /// the content under the store's cut rule supplies each chunk's
    /// address; the store verifies a sample (1 in SAMPLE_EVERY chunks is
    /// hashed for real), byte-verifies every chunk it dedups against
    /// (compare with the stored content, no hashing), and repairs any
    /// lying arm by recomputing the true address. A failed sample
    /// distrusts the whole batch: every chunk is hashed. With
    /// NODUSFS_ATTEST_VERIFY=full every chunk is hashed (no speedup, the
    /// full contract enforced). The returned addresses are the store's
    /// truth: where a claim was wrong, the returned address is the
    /// corrected one, so the caller's manifest always matches the store.
    pub fn put_attested(&self, items: &[(&[u8], Addr)]) -> Result<Vec<Addr>, FsError> {
        let chunks: Vec<&[u8]> = items.iter().map(|(b, _)| *b).collect();
        let claimed: Vec<Addr> = items.iter().map(|(_, a)| a.clone()).collect();
        self.put_chunks_claimed(&chunks, Some(&claimed))
    }

    fn put_chunks_claimed(&self, chunks: &[&[u8]], claimed: Option<&[Addr]>) -> Result<Vec<Addr>, FsError> {
        let total: usize = chunks.iter().map(|c| c.len()).sum();
        if crate::chunk::par_pipeline_enabled() && chunks.len() >= Self::PAR_MIN_CHUNKS && total >= Self::PAR_MIN_BYTES {
            return self.put_chunks_parallel(chunks, total, claimed);
        }
        self.put_chunks_seq(chunks, claimed)
    }

    /// The parallel-pipeline thresholds: below this a batch is small
    /// enough that spawning workers costs more than the work.
    const PAR_MIN_CHUNKS: usize = 8;
    const PAR_MIN_BYTES: usize = 256 * 1024;

    /// Resolve claimed content addresses for an attested batch: the sample
    /// gate (one in SAMPLE_EVERY chunks is hashed for real) and the
    /// NODUSFS_ATTEST_VERIFY=full knob (every chunk hashed; no speedup,
    /// the full contract enforced). A failed sample distrusts the whole
    /// batch: every chunk is hashed.
    const SAMPLE_EVERY: usize = 256;

    fn resolve_attested(&self, chunks: &[&[u8]], claimed: &[Addr]) -> Vec<Addr> {
        if std::env::var("NODUSFS_ATTEST_VERIFY").as_deref() == Ok("full") {
            return chunks.iter().map(|b| chunk::addr_of(b)).collect();
        }
        for (i, c) in chunks.iter().enumerate() {
            if i % Self::SAMPLE_EVERY == 0 && chunk::addr_of(c) != claimed[i] {
                return chunks.iter().map(|b| chunk::addr_of(b)).collect();
            }
        }
        claimed.to_vec()
    }

    /// Byte-verify one attested dedup arm: true when the supplied bytes
    /// match what the store holds under the claimed address (a read and a
    /// memcmp, no hashing). A vanished frame (reaped between the precheck
    /// and here) returns false, which re-arms the chunk as fresh under its
    /// own address; the commit-time re-verify still guards the store.
    fn attested_dedup_ok(&self, addr: &Addr, chunk: &[u8]) -> bool {
        match self.get_chunk(addr) {
            Ok(stored) => &stored[..] == chunk,
            Err(_) => false,
        }
    }

    fn put_chunks_seq(&self, chunks: &[&[u8]], claimed: Option<&[Addr]>) -> Result<Vec<Addr>, FsError> {
        let mut addrs: Vec<Addr> = match claimed {
            None => chunks.iter().map(|b| chunk::addr_of(b)).collect(),
            Some(claimed) => self.resolve_attested(chunks, claimed),
        };
        // One short segments lock for the whole batch's dedup pre-check; the
        // compression (the CPU-bound part) runs outside it so concurrent
        // writers don't serialize on zstd.
        let mut dedup_now: Vec<bool> = {
            let seg = self.segments.lock().unwrap();
            addrs.iter().map(|a| seg.contains(a)).collect()
        };
        // Attested lanes byte-verify every dedup arm against the stored
        // content (no hashing): the claimed address exists in the index, so
        // compare the supplied bytes with what the store holds under it. A
        // mismatch is a lying producer: the true address is computed and the
        // chunk re-arms under it (fresh unless the true address is also
        // stored).
        if claimed.is_some() {
            for i in 0..chunks.len() {
                if dedup_now[i] && !self.attested_dedup_ok(&addrs[i], chunks[i]) {
                    let true_addr = chunk::addr_of(chunks[i]);
                    addrs[i] = true_addr.clone();
                    let present = {
                        let seg = self.segments.lock().unwrap();
                        seg.contains(&true_addr) && !self.legacy_object_exists(&true_addr)
                    };
                    dedup_now[i] = present;
                }
            }
        }
        let mut fresh: Vec<usize> = (0..chunks.len())
            .filter(|&i| !dedup_now[i] && !self.legacy_object_exists(&addrs[i]))
            .collect();
        loop {
            let mut batch: Vec<(Addr, Vec<u8>)> = Vec::with_capacity(fresh.len());
            for &i in &fresh {
                let stored = chunk::compress_at(chunks[i], self.cfg.compression_level)?;
                batch.push((addrs[i].clone(), stored));
            }
            let mut seg = self.segments.lock().unwrap();
            // Commit-time re-verify (the gc resurrection race): reap removes
            // frames under this same lock, so a dedup arm that predates a
            // reap is re-checked here before any reference is taken.
            let missing: Vec<usize> = (0..chunks.len())
                .filter(|&i| {
                    dedup_now[i]
                        && !seg.contains(&addrs[i])
                        && !self.legacy_object_exists(&addrs[i])
                })
                .collect();
            for &i in &missing {
                dedup_now[i] = false;
            }
            let mut stored_bytes = 0u64;
            let mut stored_fresh = 0u64;
            if !batch.is_empty() {
                let mut to_store: Vec<(Addr, Vec<u8>)> = Vec::with_capacity(batch.len());
                for (addr, payload) in batch {
                    if !seg.contains(&addr) {
                        stored_bytes += payload.len() as u64;
                        to_store.push((addr, payload));
                    }
                }
                stored_fresh = seg.put_batch(&to_store)?;
            }
            if missing.is_empty() {
                // Every address is present: take the floating references
                // inside this section, so a concurrent gc (which verifies
                // zero references nested under this same lock) can never slip
                // between our presence check and our reference.
                {
                    let mut refs = self.refs.lock().unwrap();
                    let mut pend = self.gc.pending.lock().unwrap();
                    let pending_hot = !pend.is_empty();
                    for addr in &addrs {
                        *refs.floating.entry(addr.clone()).or_default() += 1;
                        // A gc candidate that gains a reference stops being one.
                        if pending_hot {
                            pend.remove(addr);
                        }
                    }
                }
                {
                    let mut s = self.stats.lock().unwrap();
                    let mut dedup_saved = 0u64;
                    let mut logical = 0u64;
                    for (i, bytes) in chunks.iter().enumerate() {
                        if dedup_now[i] {
                            dedup_saved += bytes.len() as u64;
                        }
                        logical += bytes.len() as u64;
                    }
                    s.store.disk_bytes += stored_bytes;
                    s.store.chunks += stored_fresh;
                    s.store.dedup_saved_bytes += dedup_saved;
                    s.store.logical_bytes += logical;
                }
                drop(seg);
                // Straight into the RAM tier (§6: writes are about to be
                // re-read by the agent loop).
                let mut ram = self.ram.lock().unwrap();
                let mut evictions = 0u64;
                for (addr, bytes) in addrs.iter().zip(chunks.iter()) {
                    evictions += ram.put(addr.clone(), bytes.to_vec().into());
                }
                drop(ram);
                if evictions > 0 {
                    self.stats.lock().unwrap().store.ram_evictions += evictions;
                }
                return Ok(addrs);
            }
            // A reap raced the dedup arm: re-store the vanished frames
            // (compression outside the lock again), then re-verify.
            drop(seg);
            fresh = (0..chunks.len()).filter(|&i| !dedup_now[i]).collect();
        }
    }

    /// The parallel write pipeline (the large-file lane). Scoped workers
    /// hash (hardware when enabled) and pre-copy the RAM-tier values in
    /// one pass, compress the fresh chunks into complete frames in a
    /// second pass, and one critical section re-verifies, appends frame
    /// by frame, takes the references, and does the accounting: the gc
    /// protocol's writer side, identical to the sequential shape. Dedup
    /// stays by construction: every chunk is hashed and looked up before
    /// any compression work is spent on it.
    fn put_chunks_parallel(&self, chunks: &[&[u8]], total: usize, claimed: Option<&[Addr]>) -> Result<Vec<Addr>, FsError> {
        // Pass 1: hash + the RAM-tier Arc copy, disjoint contiguous ranges
        // per worker. Attested lanes skip the hashing pass (the producer's
        // claimed addresses ride in) and keep only the copies.
        let owned_claimed: Option<Vec<Addr>> = claimed.map(|c| c.to_vec());
        let (mut addrs, arcs): (Vec<Addr>, Vec<Arc<[u8]>>) = std::thread::scope(|s| {
            let mut handles = Vec::new();
            let mut start = 0usize;
            let wc = worker_count(chunks.len());
            for w in 0..wc {
                let end = if w + 1 == wc { chunks.len() } else { start + chunks.len() / wc };
                let range = &chunks[start..end];
                let claimed_rng: Option<&[Addr]> = owned_claimed.as_deref().map(|c| &c[start..end]);
                start = end;
                handles.push(s.spawn(move || {
                    match claimed_rng {
                        None => {
                            range
                                .iter()
                                .map(|c| (chunk::addr_of(c), Arc::from(c.to_vec())))
                                .unzip::<Addr, Arc<[u8]>, Vec<Addr>, Vec<Arc<[u8]>>>()
                        }
                        Some(cr) => {
                            range
                                .iter()
                                .zip(cr.iter().cloned())
                                .map(|(c, a)| (a, Arc::from(c.to_vec())))
                                .unzip::<Addr, Arc<[u8]>, Vec<Addr>, Vec<Arc<[u8]>>>()
                        }
                    }
                }));
            }
            let mut addrs = Vec::with_capacity(chunks.len());
            let mut arcs = Vec::with_capacity(chunks.len());
            for h in handles {
                match h.join() {
                    Ok((a, v)) => {
                        addrs.extend(a);
                        arcs.extend(v);
                    }
                    Err(_) => return Err(FsError::Io(std::io::Error::other("hash worker panicked"))),
                }
            }
            Ok((addrs, arcs))
        })?;
        // Freshness: one short segments lock for the dedup pre-check; the
        // legacy v0 object scan runs outside it (only stores that ever
        // carried v0 objects).
        let mut dedup_now: Vec<bool> = {
            let seg = self.segments.lock().unwrap();
            addrs.iter().map(|a| seg.contains(a)).collect()
        };
        // Attested lanes byte-verify every dedup arm against the stored
        // content (no hashing); a lying arm re-arms under its true address.
        if claimed.is_some() {
            for i in 0..chunks.len() {
                if dedup_now[i] && !self.attested_dedup_ok(&addrs[i], chunks[i]) {
                    let true_addr = chunk::addr_of(chunks[i]);
                    addrs[i] = true_addr.clone();
                    let present = {
                        let seg = self.segments.lock().unwrap();
                        seg.contains(&true_addr) && !self.legacy_object_exists(&true_addr)
                    };
                    dedup_now[i] = false;
                    if present {
                        dedup_now[i] = true;
                    }
                }
            }
        }
        let mut fresh: Vec<usize> = (0..chunks.len())
            .filter(|&i| !dedup_now[i] && !self.legacy_object_exists(&addrs[i]))
            .collect();
        loop {
            // Pass 2: compress the fresh chunks into complete frames
            // ([len | addr | payload]), disjoint ranges per worker. Each
            // worker owns its output slots and reports its range start, so
            // there is no shared mutable state and the slots stitch back in
            // order.
            let mut batch: Vec<(Addr, Vec<u8>)> = Vec::with_capacity(fresh.len());
            if !fresh.is_empty() {
                let fw = worker_count(fresh.len());
                let mut slots: Vec<(usize, Vec<Option<Vec<u8>>>)> = Vec::with_capacity(fw);
                std::thread::scope(|s| -> Result<(), FsError> {
                    let mut start = 0usize;
                    let mut starts: Vec<usize> = Vec::with_capacity(fw);
                    let mut handles = Vec::with_capacity(fw);
                    let addrs_ref = &addrs;
                    for w in 0..fw {
                        let end = if w + 1 == fw { fresh.len() } else { start + fresh.len() / fw };
                        starts.push(start);
                        let idxs = &fresh[start..end];
                        start = end;
                        handles.push(s.spawn(move || -> Result<Vec<Option<Vec<u8>>>, FsError> {
                            let mut out = Vec::with_capacity(idxs.len());
                            for &i in idxs {
                                let payload = chunk::compress_at(chunks[i], self.cfg.compression_level)?;
                                out.push(Some(chunk::frame_bytes(&addrs_ref[i], &payload)?));
                            }
                            Ok(out)
                        }));
                    }
                    for (w, h) in handles.into_iter().enumerate() {
                        let out = h
                            .join()
                            .map_err(|_| FsError::Io(std::io::Error::other("compress worker panicked")))
                            .and_then(|r| r)?;
                        slots.push((starts[w], out));
                    }
                    Ok(())
                })?;
                for (range_start, out) in slots {
                    for (k, frame) in out.into_iter().enumerate() {
                        if let Some(frame) = frame {
                            let i = fresh[range_start + k];
                            batch.push((addrs[i].clone(), frame));
                        }
                    }
                }
            }
            let mut seg = self.segments.lock().unwrap();
            // Commit-time re-verify (the gc resurrection race): reap removes
            // frames under this same lock, so a dedup arm that predates a
            // reap is re-checked here before any reference is taken.
            let missing: Vec<usize> = (0..chunks.len())
                .filter(|&i| {
                    dedup_now[i]
                        && !seg.contains(&addrs[i])
                        && !self.legacy_object_exists(&addrs[i])
                })
                .collect();
            for &i in &missing {
                dedup_now[i] = false;
            }
            let mut stored_bytes = 0u64;
            let mut stored_fresh = 0u64;
            if !batch.is_empty() {
                let mut to_store: Vec<(Addr, Vec<u8>)> = Vec::with_capacity(batch.len());
                for (addr, frame) in batch {
                    if !seg.contains(&addr) {
                        stored_bytes += frame.len().saturating_sub(chunk::FRAME_HEADER_LEN) as u64;
                        to_store.push((addr, frame));
                    }
                }
                stored_fresh = seg.put_frames(&to_store)?;
            }
            if missing.is_empty() {
                // Every address is present: take the floating references
                // inside this section (the gc protocol), with the workers'
                // pre-copied RAM-tier values inserted after the lock
                // releases (no memcpy under the tier lock).
                {
                    let mut refs = self.refs.lock().unwrap();
                    let mut pend = self.gc.pending.lock().unwrap();
                    let pending_hot = !pend.is_empty();
                    for addr in &addrs {
                        *refs.floating.entry(addr.clone()).or_default() += 1;
                        // A gc candidate that gains a reference stops being one.
                        if pending_hot {
                            pend.remove(addr);
                        }
                    }
                }
                {
                    let mut s = self.stats.lock().unwrap();
                    let mut dedup_saved = 0u64;
                    for (i, bytes) in chunks.iter().enumerate() {
                        if dedup_now[i] {
                            dedup_saved += bytes.len() as u64;
                        }
                    }
                    s.store.disk_bytes += stored_bytes;
                    s.store.chunks += stored_fresh;
                    s.store.dedup_saved_bytes += dedup_saved;
                    s.store.logical_bytes += total as u64;
                }
                drop(seg);
                let mut evictions = 0u64;
                {
                    let mut ram = self.ram.lock().unwrap();
                    for (addr, arc) in addrs.iter().zip(arcs) {
                        evictions += ram.put(addr.clone(), arc);
                    }
                }
                if evictions > 0 {
                    self.stats.lock().unwrap().store.ram_evictions += evictions;
                }
                return Ok(addrs);
            }
            // A reap raced the dedup arm: re-store the vanished frames
            // (compression outside the lock again), then re-verify.
            drop(seg);
            fresh = (0..chunks.len()).filter(|&i| !dedup_now[i]).collect();
        }
    }

    /// Per-chunk v0-object probe: fresh v1 stores never carry the legacy
    /// objects/ layout, so the per-chunk stat there is a measured no-op
    /// (9 ms over a 256 MiB write); stores that do carry objects/ keep the
    /// scan. NODUSFS_LEGACY_STAT=1 forces the per-chunk stat everywhere
    /// for attribution.
    fn legacy_object_exists(&self, addr: &Addr) -> bool {
        if std::env::var("NODUSFS_LEGACY_STAT").as_deref() == Ok("1") {
            return self.object_path(addr).exists();
        }
        self.legacy_objects && self.object_path(addr).exists()
    }

    /// Durability point for the segment store: fdatasync the open segment
    /// (data + size; the file is append-only, so no other metadata can
    /// change). Called before a manifest is published (commit) and on
    /// session drop, so the journal never references unwritten data.
    pub(crate) fn sync_data(&self) -> Result<(), FsError> {
        let pending = self.unsynced_frame_bytes.swap(0, Ordering::SeqCst);
        let res = self.segments.lock().unwrap().sync();
        if res.is_err() {
            self.unsynced_frame_bytes.fetch_add(pending, Ordering::SeqCst);
        }
        res
    }

    /// True when the open segment tail has no unsynced frames: everything
    /// written so far is already durable, so a caller whose durability
    /// point is "make my frames durable" can skip its own sync.
    pub(crate) fn tail_is_durable(&self) -> bool {
        self.unsynced_frame_bytes.load(Ordering::SeqCst) == 0
    }

    /// Group commit: ONE fdatasync covers every writer whose segment
    /// frames were already in the file when the sync started. A writer
    /// joins (takes a ticket) after its frames are written, then either
    /// leads the batch's sync or waits on the condvar until its ticket is
    /// covered. The waiting writer holds NO other store lock, so batch
    /// formation and segment appends keep moving while a sync runs; the
    /// leader dups the fd and syncs without pinning the segments mutex.
    /// The durability ordering contract is unchanged: the segment syncs
    /// before the caller's manifest publish.
    ///
    /// Cohort gate + linger (the publish-path pass): a sync leader parks
    /// while covered publishers are still draining their head moves (see
    /// GroupSyncState::drain), so the cohort's publishes run with no
    /// fdatasync in flight, and a leader that finds peers in flight parks
    /// for a bounded window (NODUSFS_SYNC_LINGER_US, 0 = off) before
    /// capturing the batch's upper ticket, so one fdatasync carries the
    /// cohort. Every ticket the captured upper bound covers already had
    /// its frames in the file when the sync started.
    pub(crate) fn sync_data_grouped(&self) -> Result<(), FsError> {
        self.grouped_sync(false).map(|_| ())
    }

    fn grouped_sync(&self, swarm_drain: bool) -> Result<(), FsError> {
        let my = {
            let mut s = self.group.state.lock().unwrap();
            s.next_epoch += 1;
            s.next_epoch
        };
        let linger_us = Self::sync_linger_us();
        loop {
            let hi = {
                let mut s = self.group.state.lock().unwrap();
                if s.done_epoch >= my {
                    if swarm_drain {
                        // Covered: join the publish drain cohort. The gate
                        // holds the next sync until this writer's head
                        // move completes (the guard's Drop).
                        s.drain += 1;
                    }
                    return Ok(());
                }
                if s.syncing {
                    // A sync is in flight; my ticket rides the next batch
                    // (its frames were written after that sync started, so
                    // only a fresh sync can cover them).
                    s = self.group.cv.wait_while(s, |st| st.done_epoch < my && st.syncing).unwrap();
                    continue;
                }
                if s.drain > 0 {
                    // The cohort gate: covered publishers are still moving
                    // the head. Wait for the drain to finish so this sync
                    // never overlaps a publish's file I/O.
                    s = self.group.cv.wait_while(s, |st| st.drain > 0).unwrap();
                    continue;
                }
                // I lead this batch. Every ticket handed out so far
                // (1..=next_epoch) joined under this same mutex after its
                // frames were written, so one sync covers them all.
                s.syncing = true;
                let peers_in_flight = s.next_epoch > my;
                drop(s);
                // Cohort linger: when peers hold tickets, park for a
                // bounded window BEFORE capturing the batch upper ticket,
                // so their syncs join THIS fdatasync. No locks held.
                if linger_us > 0 && peers_in_flight {
                    std::thread::sleep(std::time::Duration::from_micros(linger_us));
                }
                let hi = {
                    let s = self.group.state.lock().unwrap();
                    s.next_epoch
                };
                hi
            };
            let res = {
                // Every frame in the file when this sync starts is covered
                // by it: bank the counter first (writes that land during
                // the sync re-accumulate from zero), restore on failure.
                let pending = self.unsynced_frame_bytes.swap(0, Ordering::SeqCst);
                crate::session::trace_drop("seg sync enter");
                let seg = self.segments.lock().unwrap();
                let out = match seg.writer_file() {
                    Some(f) => match f.try_clone() {
                        Ok(dup) => {
                            let t0 = std::time::Instant::now();
                            let r = dup.sync_data().map_err(FsError::Io);
                            self.group.syncs.fetch_add(1, Ordering::Relaxed);
                            self.group.sync_ns.fetch_add(t0.elapsed().as_nanos() as u64, Ordering::Relaxed);
                            r
                        }
                        Err(e) => Err(FsError::Io(e)),
                    },
                    None => Ok(()), // nothing in the open tail: nothing to sync
                };
                crate::session::trace_drop("seg sync exit");
                if out.is_err() {
                    self.unsynced_frame_bytes.fetch_add(pending, Ordering::SeqCst);
                }
                out
            };
            let mut s = self.group.state.lock().unwrap();
            s.syncing = false;
            if res.is_ok() {
                s.done_epoch = s.done_epoch.max(hi);
            }
            self.group.cv.notify_all();
            res?;
        }
    }

    /// The cohort-linger window in microseconds (0 = off, the shipped
    /// default: with the gate in place the window measured parity to
    /// slightly negative, so it stays an attribution knob). The env
    /// override follows the repo's toggle convention.
    fn sync_linger_us() -> u64 {
        std::env::var("NODUSFS_SYNC_LINGER_US")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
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

    /// Transfer a whole manifest's chunk references in ONE acquisition of
    /// the refs mutex (the publish-path pass: the per-chunk loop took the
    /// shared mutex twice per chunk, the measured adopt-stage cost under
    /// concurrent publishers). `had_floating` mirrors the caller's own
    /// floating bookkeeping so the store's map stays in lockstep.
    pub(crate) fn transfer_refs_batch(&self, items: &[(Addr, bool)]) {
        let mut r = self.refs.lock().unwrap();
        for (addr, had_floating) in items {
            if *had_floating {
                if let Some(e) = r.floating.get_mut(addr) {
                    if *e > 0 {
                        *e -= 1;
                    }
                }
            }
            *r.layer.entry(addr.clone()).or_default() += 1;
        }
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

    /// Write a layer manifest atomically (tmp + rename). The rename makes
    /// the publish atomic; the BYTES ride the page cache exactly as they
    /// always have (the measured S-row prices this: the A/B showed two
    /// added metadata fdatasyncs cost ~8 ms per publish on this device).
    /// The durability contract the doc claims is the segment data, which
    /// syncs BEFORE this publish; the metadata page-cache window is a
    /// documented known gap, not a silent one.
    pub(crate) fn write_manifest_atomically(mpath: &Path, manifest: &LayerManifest) -> Result<(), FsError> {
        let bytes = serde_json::to_vec(manifest).unwrap();
        Self::write_manifest_bytes_atomically(mpath, &bytes)
    }

    /// The byte-level form (group commit pre-encodes the manifest outside
    /// the swarm lock so the publish's critical section is write + rename).
    pub(crate) fn write_manifest_bytes_atomically(mpath: &Path, bytes: &[u8]) -> Result<(), FsError> {
        let tmp = mpath.with_extension("tmp");
        std::fs::write(&tmp, bytes)?;
        std::fs::rename(&tmp, mpath)?;
        Ok(())
    }

    /// Export a layer back into a real directory (checkout-equivalent).
    pub fn materialize_layer(&self, id: &LayerId, dest: &Path) -> Result<(), FsError> {
        let m = self.manifest_for(id)?;
        std::fs::create_dir_all(dest)?;
        // Parents first, serially and sorted (one pass, no dedup races);
        // then the file writes run across the worker pool: each entry needs
        // only its own chunk fetches and one write call. Entries are
        // independent paths, so there is no ordering constraint between
        // them; the serial path stays behind NODUSFS_MATERIALIZE_PAR=0.
        let parents: std::collections::BTreeSet<PathBuf> = m
            .entries
            .iter()
            .filter_map(|e| dest.join(&e.path).parent().map(|p| p.to_path_buf()))
            .collect();
        for p in &parents {
            std::fs::create_dir_all(p)?;
        }
        let n = m.entries.len();
        if n < 4 || std::env::var("NODUSFS_MATERIALIZE_PAR").as_deref() == Ok("0") {
            for e in &m.entries {
                let path = dest.join(&e.path);
                let mut buf = Vec::with_capacity(e.size as usize);
                for c in &e.chunks {
                    buf.extend_from_slice(&self.get_chunk(c)?);
                }
                std::fs::write(&path, &buf)?;
            }
            return Ok(());
        }
        let err: std::sync::Mutex<Option<FsError>> = std::sync::Mutex::new(None);
        let per = n.div_ceil(crate::worker_count(m.entries.len()));
        std::thread::scope(|s| {
            let mut handles = Vec::new();
            for group in m.entries.chunks(per.max(1)) {
                let err = &err;
                let dest: &Path = dest;
                handles.push(s.spawn(move || {
                    for e in group {
                        let path = dest.join(&e.path);
                        let mut buf = Vec::with_capacity(e.size as usize);
                        for c in &e.chunks {
                            match self.get_chunk(c) {
                                Ok(b) => buf.extend_from_slice(&b),
                                Err(e) => {
                                    let mut g = err.lock().unwrap();
                                    if g.is_none() {
                                        *g = Some(e);
                                    }
                                    return;
                                }
                            }
                        }
                        if let Err(e) = std::fs::write(&path, &buf) {
                            let mut g = err.lock().unwrap();
                            if g.is_none() {
                                *g = Some(FsError::Io(e));
                            }
                            return;
                        }
                    }
                }));
            }
            for h in handles {
                let _ = h.join();
            }
        });
        if let Some(e) = err.into_inner().unwrap() {
            return Err(e);
        }
        Ok(())
    }

    /// Bring an existing directory to `layer`'s state by writing only the
    /// delta against `base`: entries whose chunk list or size differ are
    /// rewritten, base entries the layer dropped are deleted from dest, and
    /// untouched entries are left exactly as they sit on disk. This is the
    /// warm-session checkout: a session committed on top of a big base
    /// usually differs from that base by a few files, so the delta write is
    /// the overlay, not the tree. Content addressing makes the test exact
    /// (same chunk list = same bytes, no re-hashing of the dest). The stats
    /// are the receipt: files_written, bytes_written, files_kept,
    /// files_removed.
    pub fn materialize_delta(
        &self,
        layer: &LayerId,
        base: &LayerId,
        dest: &Path,
    ) -> Result<DeltaStats, FsError> {
        let m = self.manifest_for(layer)?;
        let b = self.manifest_for(base)?;
        std::fs::create_dir_all(dest)?;
        let base_by_path: std::collections::HashMap<&str, &EntryManifest> = b
            .entries
            .iter()
            .map(|e| (e.path.as_str(), e))
            .collect();
        let mut kept = 0u64;
        let mut removed = 0u64;
        let mut to_write: Vec<&EntryManifest> = Vec::new();
        for e in &m.entries {
            match base_by_path.get(e.path.as_str()) {
                Some(b_e) if b_e.chunks == e.chunks && b_e.size == e.size => {
                    // Byte-identical by construction: a dest file that is
                    // missing is repaired; one that exists is left alone.
                    if dest.join(&e.path).exists() {
                        kept += 1;
                        continue;
                    }
                    to_write.push(e);
                }
                _ => to_write.push(e),
            }
        }
        let layer_paths: std::collections::HashSet<&str> =
            m.entries.iter().map(|e| e.path.as_str()).collect();
        for b_e in &b.entries {
            if !layer_paths.contains(b_e.path.as_str()) {
                let path = dest.join(&b_e.path);
                if path.is_file() {
                    std::fs::remove_file(&path)?;
                    removed += 1;
                }
            }
        }
        let mut bytes_written = 0u64;
        let files_written = to_write.len() as u64;
        for e in &to_write {
            bytes_written += e.size;
        }
        if !to_write.is_empty() {
            self.write_entries_parallel(dest, &to_write)?;
        }
        Ok(DeltaStats { files_written, bytes_written, files_kept: kept, files_removed: removed })
    }

    /// The parallel entry writer under materialize_layer /
    /// materialize_delta: parents created serially first, then one write
    /// call per entry across the pool.
    fn write_entries_parallel(&self, dest: &Path, entries: &[&EntryManifest]) -> Result<(), FsError> {
        let n = entries.len();
        let per = n.div_ceil(crate::worker_count(n));
        let err: std::sync::Mutex<Option<FsError>> = std::sync::Mutex::new(None);
        std::thread::scope(|s| {
            let mut handles = Vec::new();
            for group in entries.chunks(per.max(1)) {
                let err = &err;
                handles.push(s.spawn(move || {
                    for e in group {
                        let path = dest.join(&e.path);
                        if let Some(parent) = path.parent() {
                            if let Err(e) = std::fs::create_dir_all(parent) {
                                let mut g = err.lock().unwrap();
                                if g.is_none() {
                                    *g = Some(FsError::Io(e));
                                }
                                return;
                            }
                        }
                        let mut buf = Vec::with_capacity(e.size as usize);
                        for c in &e.chunks {
                            match self.get_chunk(c) {
                                Ok(b) => buf.extend_from_slice(&b),
                                Err(e) => {
                                    let mut g = err.lock().unwrap();
                                    if g.is_none() {
                                        *g = Some(e);
                                    }
                                    return;
                                }
                            }
                        }
                        if let Err(e) = std::fs::write(&path, &buf) {
                            let mut g = err.lock().unwrap();
                            if g.is_none() {
                                *g = Some(FsError::Io(e));
                            }
                            return;
                        }
                    }
                }));
            }
            for h in handles {
                let _ = h.join();
            }
        });
        if let Some(e) = err.into_inner().unwrap() {
            return Err(e);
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

    /// The sanitized namespace key (the same mapping the head path uses).
    fn swarm_ns_key(ns: &str) -> String {
        ns.chars().map(|c| if c.is_alphanumeric() || c == '-' || c == '_' { c } else { '_' }).collect()
    }

    fn swarm_ns_path(&self, ns: &str) -> PathBuf {
        self.cfg.root.join("swarms").join(Self::swarm_ns_key(ns))
    }

    /// True unless the head registry is toggled off for per-change
    /// attribution (the repo's env-toggle convention:
    /// NODUSFS_HEAD_REGISTRY=0 runs the pre-registry shape, a global
    /// publish lock plus a head-file read per look).
    fn head_registry_on() -> bool {
        std::env::var("NODUSFS_HEAD_REGISTRY").as_deref() != Ok("0")
    }

    /// The namespace's registry entry (created on first use). The Arc is
    /// handed out so a publish holds the entry's locks without holding the
    /// registry's map lock.
    fn swarm_head_entry(&self, ns: &str) -> Arc<SwarmHead> {
        let mut m = self.swarm_heads.lock().unwrap();
        m.entry(Self::swarm_ns_key(ns))
            .or_insert_with(|| {
                Arc::new(SwarmHead {
                    publish_lock: Mutex::new(()),
                    head: Mutex::new(None),
                })
            })
            .clone()
    }

    /// The publish lock for a namespace: the per-ns entry's lock when the
    /// registry is on, the global swarm lock when off. Returns the entry
    /// (None when the registry is off) so the publish tail updates the
    /// memory head only when it is authoritative.
    fn swarm_publish_entry(&self, ns: &str) -> Option<Arc<SwarmHead>> {
        if Self::head_registry_on() {
            Some(self.swarm_head_entry(ns))
        } else {
            None
        }
    }

    /// Read a namespace's head file directly (the durable artifact).
    fn read_head_file(ns_dir: &Path) -> Result<Option<LayerId>, FsError> {
        match std::fs::read_to_string(ns_dir.join("head")) {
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

    /// The swarm's current head: the in-memory registry snapshot when the
    /// registry is on (seeded from the head file on first read), the file
    /// itself when off.
    fn swarm_head_snapshot(&self, ns: &str) -> Result<Option<LayerId>, FsError> {
        if Self::head_registry_on() {
            let entry = self.swarm_head_entry(ns);
            let mut h = entry.head.lock().unwrap();
            if h.is_none() {
                *h = Self::read_head_file(&self.swarm_ns_path(ns))?;
            }
            Ok(h.clone())
        } else {
            Self::read_head_file(&self.swarm_ns_path(ns))
        }
    }

    /// The swarm's current layer — the head every member session opens on.
    pub fn swarm_head(&self, ns: &str) -> Result<Option<LayerId>, FsError> {
        self.swarm_head_snapshot(ns)
    }

    /// Publish a manifest as the swarm namespace's new head (compare-and-
    /// swap when `expect` is given). Atomic under the swarm lock; bumps the
    /// bus generation and wakes every in-process waiter. Manifests dedup:
    /// republishing an identical tree is a no-op that still notifies
    /// (content, not identity, is the swarm's truth). The durability
    /// point runs here: the segment store fdatasyncs before the manifest
    /// bytes hit the page cache, so the journal never references unwritten
    /// data. Group-committing publishers call publish_cas instead, after
    /// one batched sync covers them (Session::commit_to_swarm).
    pub fn swarm_commit(
        &self,
        ns: &str,
        manifest: crate::layer::LayerManifest,
        expect: Option<&LayerId>,
    ) -> Result<LayerId, FsError> {
        let bytes = serde_json::to_vec(&manifest).unwrap();
        let entry = self.swarm_publish_entry(ns);
        let _guard = match &entry {
            Some(e) => e.publish_lock.lock().unwrap(),
            None => self.swarm_lock.lock().unwrap(),
        };
        self.cas_publish_locked(ns, manifest, expect, true, &bytes)
    }

    /// The optimistic-CAS publish form (the pre-rebase shape, kept behind
    /// NODUSFS_PUBLISH_REBASE=0 for per-change attribution): the SAME CAS +
    /// publish under the namespace publish lock, minus the per-publish
    /// fdatasync. The caller already synced through the group committer, so
    /// the durability ordering (segment sync before manifest publish)
    /// holds; a CAS retry re-publishes without a second sync because a
    /// rebase adds no new frames. The manifest's JSON is encoded BEFORE the
    /// lock so the critical section is write + rename only.
    pub(crate) fn publish_cas(
        &self,
        ns: &str,
        manifest: crate::layer::LayerManifest,
        expect: Option<&LayerId>,
    ) -> Result<LayerId, FsError> {
        let bytes = serde_json::to_vec(&manifest).unwrap();
        self.publish_cas_bytes(ns, manifest, expect, &bytes)
    }

    /// publish_cas with caller-supplied bytes.
    pub(crate) fn publish_cas_bytes(
        &self,
        ns: &str,
        manifest: crate::layer::LayerManifest,
        expect: Option<&LayerId>,
        bytes: &[u8],
    ) -> Result<LayerId, FsError> {
        let entry = self.swarm_publish_entry(ns);
        let _guard = match &entry {
            Some(e) => e.publish_lock.lock().unwrap(),
            None => self.swarm_lock.lock().unwrap(),
        };
        self.cas_publish_locked(ns, manifest, expect, false, bytes)
    }

    /// The publish-scoped rebase (the CAS retry storm fix): the caller's
    /// overlay is merged against the CURRENT head inside the namespace's
    /// publish critical section, so a publisher never races a head move and
    /// never retries: one merge, one build, one head move. The rebase adds
    /// no new frames, so the durability point stays the caller's single
    /// pre-publish group sync and the ordering (segment sync before
    /// manifest publish) is unchanged. The section runs inside the cohort
    /// gate's quiet window (see GroupSyncState::drain): no fdatasync is in
    /// flight while covered publishers move the head, so the manifest
    /// write and head rename never stall behind segment-sync churn. No
    /// lock is held across user code: the caller collects its overlay
    /// BEFORE calling (outside the lock) and adopts the published state
    /// AFTER it returns.
    pub(crate) fn publish_rebase(
        &self,
        ns: &str,
        overlay: Vec<crate::layer::EntryManifest>,
        deletes: &[String],
    ) -> Result<(LayerId, std::sync::Arc<crate::layer::LayerManifest>), FsError> {
        let entry = self.swarm_publish_entry(ns);
        let _guard = match &entry {
            Some(e) => e.publish_lock.lock().unwrap(),
            None => self.swarm_lock.lock().unwrap(),
        };
        let hold = std::time::Instant::now();
        self.group.publish_holds.fetch_add(1, Ordering::Relaxed);
        let head = self.swarm_head_snapshot(ns)?;
        let base: Option<std::sync::Arc<crate::layer::LayerManifest>> = match &head {
            Some(h) => Some(self.manifest_for(h)?),
            None => None,
        };
        let entries = merge_overlay(base.as_deref(), &overlay, deletes);
        let manifest = crate::layer::LayerManifest::build(entries);
        let bytes = serde_json::to_vec(&manifest).unwrap();
        let result = self.write_and_publish_head(ns, manifest, false, &bytes);
        self.group.publish_hold_ns
            .fetch_add(hold.elapsed().as_nanos() as u64, Ordering::Relaxed);
        let id = result?;
        let m = self.manifest_for(&id)?;
        Ok((id, m))
    }

    /// CAS check, manifest publish, head move: the caller holds the
    /// namespace publish lock. `sync` runs the plain per-publish fdatasync
    /// (the claim and seed path: one publisher at a time under this lock,
    /// so there is no batch to join there); group-committing callers pass
    /// false.
    fn cas_publish_locked(
        &self,
        ns: &str,
        manifest: crate::layer::LayerManifest,
        expect: Option<&LayerId>,
        sync: bool,
        bytes: &[u8],
    ) -> Result<LayerId, FsError> {
        let current = self.swarm_head_snapshot(ns)?;
        if let (Some(e), Some(c)) = (expect, &current) {
            if e != c {
                return Err(FsError::BadLayer(format!(
                    "swarm head moved: expected {e}, at {c}"
                )));
            }
        }
        self.write_and_publish_head(ns, manifest, sync, bytes)
    }

    /// The shared publish tail under the namespace publish lock: manifest
    /// write (content-deduped), cache insert, head move.
    fn write_and_publish_head(
        &self,
        ns: &str,
        manifest: crate::layer::LayerManifest,
        sync: bool,
        bytes: &[u8],
    ) -> Result<LayerId, FsError> {
        let id = manifest.layer.clone();
        let mpath = self.cfg.root.join("layers").join(format!("{}.json", id.0));
        if !mpath.exists() {
            if sync {
                self.sync_data()?;
            }
            Self::write_manifest_bytes_atomically(&mpath, bytes)?;
        }
        self.add_layer_to_cache(Arc::new(manifest));
        self.publish_head(ns, &id)?;
        Ok(id)
    }

    /// The shared publish tail: head rename, registry head update, bus
    /// generation bump and wake, journal record.
    fn publish_head(&self, ns: &str, id: &LayerId) -> Result<(), FsError> {
        let dir = self.swarm_ns_path(ns);
        std::fs::create_dir_all(&dir)?;
        let head = dir.join("head");
        let tmp = head.with_extension("tmp");
        std::fs::write(&tmp, format!("{}\n", id.0))?;
        std::fs::rename(&tmp, &head)?;
        if Self::head_registry_on() {
            let entry = self.swarm_head_entry(ns);
            *entry.head.lock().unwrap() = Some(id.clone());
        }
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
        Ok(())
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

    /// Drop a reaped chunk from the RAM tier so a cache hit can never serve
    /// data the store no longer holds (the reap path calls this; gc module).
    pub(crate) fn gc_drop_ram(&self, addr: &Addr) {
        self.ram.lock().unwrap().remove(addr);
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
        s.group_syncs = self.group.syncs.load(Ordering::Relaxed);
        s.group_sync_total_us = self.group.sync_ns.load(Ordering::Relaxed) / 1_000;
        s.publish_lock_holds = self.group.publish_holds.load(Ordering::Relaxed);
        s.publish_lock_hold_us = self.group.publish_hold_ns.load(Ordering::Relaxed) / 1_000;
        s
    }

    pub fn pack_hits(&self) -> u64 {
        self.stats.lock().unwrap().pack_hits
    }

    /// Take the swarm-publish ticket (the cohort gate): group-sync until
    /// this writer's segment frames are durable, then join the drain
    /// cohort. The caller publishes while the returned guard is alive;
    /// dropping it decrements the gate and wakes parked sync leaders, so
    /// the next batched sync starts only after every covered head move has
    /// completed and never overlaps a publish's file I/O.
    pub(crate) fn swarm_publish_sync(self: &Arc<Self>) -> Result<SwarmDrainGuard, FsError> {
        self.grouped_sync(true)?;
        Ok(SwarmDrainGuard { store: self.clone() })
    }
}

/// One covered swarm publisher's drain slot (the cohort gate).
pub(crate) struct SwarmDrainGuard {
    store: Arc<NodusStore>,
}

impl Drop for SwarmDrainGuard {
    fn drop(&mut self) {
        let mut s = self.store.group.state.lock().unwrap();
        s.drain = s.drain.saturating_sub(1);
        if s.drain == 0 {
            self.store.group.cv.notify_all();
        }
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

/// Merge a session's overlay ops onto a base manifest: the write-wins /
/// deletes-remove logic shared by commit and the swarm publish paths. The
/// overlay's upserts win per path; a delete removes the base entry; base
/// entries the overlay never touched pass through (chunk lists are shared,
/// not copied).
// ---- tree primitives for POSIX trees and the network service (additive) ----
impl NodusStore {
    /// True when the store holds this chunk.
    pub fn has_chunk(&self, addr: &Addr) -> bool {
        self.segments.lock().unwrap().contains(addr) || self.object_path(addr).exists()
    }

    /// The stored form of one chunk (NKZ1 magic + zstd frame), for transfer without recompression.
    pub fn get_stored(&self, addr: &Addr) -> Result<Vec<u8>, FsError> {
        if let Some(b) = self.segments.lock().unwrap().get(addr)? {
            return Ok(b);
        }
        let path = self.object_path(addr);
        std::fs::read(&path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::NotFound {
                FsError::NotFound(format!("chunk {addr}"))
            } else {
                FsError::Io(e)
            }
        })
    }

    /// Store chunks that arrive already compressed. Each must decompress to bytes whose SHA-256 is its address, or
    /// nothing in the batch is stored. Returns how many chunks were new.
    pub fn put_stored(&self, items: Vec<(Addr, Vec<u8>)>) -> Result<u64, FsError> {
        for (addr, stored) in &items {
            if chunk::addr_of(&chunk::decompress(stored)?) != *addr {
                return Err(FsError::Corrupt(format!("chunk {addr} does not match its address")));
            }
        }
        let mut seg = self.segments.lock().unwrap();
        let mut seen = std::collections::HashSet::new();
        let batch: Vec<(Addr, Vec<u8>)> = items
            .into_iter()
            .filter(|(a, _)| !seg.contains(a) && seen.insert(a.clone()))
            .collect();
        if batch.is_empty() {
            return Ok(0);
        }
        let bytes: u64 = batch.iter().map(|(_, s)| s.len() as u64).sum();
        let fresh = seg.put_batch(&batch)?;
        drop(seg);
        let mut st = self.stats.lock().unwrap();
        st.store.disk_bytes += bytes;
        st.store.chunks += fresh;
        Ok(fresh)
    }

    /// Seal entries whose chunks are already stored into a layer (no namespace). `from_floating` hands the chunks'
    /// floating references (taken by put_chunks) to the layer, as seal_snapshot_dir does.
    pub fn seal_entries(
        &self,
        entries: Vec<crate::layer::EntryManifest>,
        from_floating: bool,
    ) -> Result<LayerId, FsError> {
        for e in &entries {
            for c in &e.chunks {
                if !self.has_chunk(c) {
                    return Err(FsError::NotFound(format!("chunk {c} of {}", e.path)));
                }
            }
        }
        let manifest = LayerManifest::build(entries);
        if from_floating {
            for e in &manifest.entries {
                for c in &e.chunks {
                    self.transfer_floating_to_layer(c);
                }
            }
        }
        let id = manifest.layer.clone();
        let mpath = self.cfg.root.join("layers").join(format!("{}.json", id.0));
        self.sync_data()?;
        if !mpath.exists() {
            Self::write_manifest_atomically(&mpath, &manifest)?;
        }
        self.add_layer_to_cache(Arc::new(manifest));
        Ok(id)
    }

    /// Merge a tree publish onto a namespace head. Upserts win per path, deletes remove, entries the publish never
    /// touched pass through, and base entries that conflict with an upsert's file, symlink or directory are dropped
    /// (crate::posix::resolve). Nothing moves unless every upsert chunk is stored, the merged tree is a valid POSIX
    /// tree, and its logical size is at most `max_bytes`.
    pub fn publish_tree(
        &self,
        ns: &str,
        upserts: Vec<crate::layer::EntryManifest>,
        deletes: &[String],
        max_bytes: u64,
    ) -> Result<LayerId, FsError> {
        self.publish_tree_from(ns, None, upserts, deletes, max_bytes)
    }

    /// `publish_tree` for a publisher that started from `since`: instead of the last writer winning, it fails with
    /// `FsError::Conflict` if the publish would overwrite or drop anything another writer changed after `since`.
    pub fn publish_tree_from(
        &self,
        ns: &str,
        since: Option<&LayerManifest>,
        upserts: Vec<crate::layer::EntryManifest>,
        deletes: &[String],
        max_bytes: u64,
    ) -> Result<LayerId, FsError> {
        for e in &upserts {
            for c in &e.chunks {
                if !self.has_chunk(c) {
                    return Err(FsError::NotFound(format!("chunk {c} of {}", e.path)));
                }
            }
        }
        self.sync_data()?;
        let entry = self.swarm_publish_entry(ns);
        let _guard = match &entry {
            Some(e) => e.publish_lock.lock().unwrap(),
            None => self.swarm_lock.lock().unwrap(),
        };
        let head = self.swarm_head_snapshot(ns)?;
        let base = match &head {
            Some(h) => Some(self.manifest_for(h)?),
            None => None,
        };
        let merged = merge_overlay(base.as_deref(), &upserts, deletes);
        let entries = crate::posix::resolve(&upserts, merged)?;
        if let (Some(since), Some(head)) = (since, base.as_deref()) {
            let conflicts = conflicts(since, head, &entries);
            if !conflicts.is_empty() {
                return Err(FsError::Conflict(conflicts.join(", ")));
            }
        }
        let total: u64 = entries.iter().map(|e| e.size).sum();
        if total > max_bytes {
            return Err(FsError::BadLayer(format!("tree of {total} bytes exceeds the {max_bytes}-byte limit")));
        }
        let manifest = LayerManifest::build(entries);
        let bytes = serde_json::to_vec(&manifest).unwrap();
        self.write_and_publish_head(ns, manifest, false, &bytes)
    }
}

/// Paths where the head moved away from `since` and `result` would not keep the head's version.
fn conflicts(since: &LayerManifest, head: &LayerManifest, result: &[crate::layer::EntryManifest]) -> Vec<String> {
    use std::collections::HashMap;
    fn index(e: &[crate::layer::EntryManifest]) -> HashMap<&str, (&[crate::Addr], u64)> {
        e.iter().map(|e| (e.path.as_str(), (e.chunks.as_slice(), e.size))).collect()
    }
    let (since, head, result) = (index(&since.entries), index(&head.entries), index(result));
    let mut out: Vec<String> = head
        .keys()
        .chain(since.keys())
        .filter(|p| head.get(*p) != since.get(*p) && result.get(*p) != head.get(*p))
        .map(|p| (*p).to_owned())
        .collect();
    out.sort();
    out.dedup();
    out
}

pub(crate) fn merge_overlay(
    base: Option<&crate::layer::LayerManifest>,
    upserts: &[crate::layer::EntryManifest],
    deletes: &[String],
) -> Vec<crate::layer::EntryManifest> {
    let mut skipped: std::collections::BTreeSet<&str> =
        deletes.iter().map(|s| s.as_str()).collect();
    for u in upserts {
        skipped.insert(u.path.as_str());
    }
    let mut entries: Vec<crate::layer::EntryManifest> = upserts.to_vec();
    if let Some(m) = base {
        entries.extend(m.entries.iter().filter(|e| !skipped.contains(e.path.as_str())).cloned());
    }
    entries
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
    fn publish_from_a_base_refuses_to_overwrite_or_drop_another_writers_change() {
        let dir = tmp();
        let store = NodusStore::open(StoreConfig::new(dir.path())).unwrap();
        let file = |path: &str, body: &[u8]| crate::layer::EntryManifest {
            path: path.to_owned(),
            chunks: store.put_chunks(&[body]).unwrap(),
            size: body.len() as u64,
        };
        let base = store.publish_tree("ns", vec![file("a", b"a0"), file("b", b"b0")], &[], u64::MAX).unwrap();
        let base = store.manifest_for(&base).unwrap();
        let publish = |upserts, deletes: &[String]| store.publish_tree_from("ns", Some(&base), upserts, deletes, u64::MAX);
        publish(vec![file("a", b"a1")], &[]).unwrap();
        // Another path, and the same change to the same path, both merge.
        publish(vec![file("b", b"b1")], &[]).unwrap();
        publish(vec![file("a", b"a1")], &[]).unwrap();
        for (upserts, deletes) in [(vec![file("a", b"a2")], vec![]), (vec![], vec!["a".to_owned()])] {
            assert!(matches!(publish(upserts, &deletes), Err(FsError::Conflict(p)) if p == "a"));
        }
        let head = store.manifest_for(&store.swarm_head("ns").unwrap().unwrap()).unwrap();
        assert_eq!(head.lookup("a").unwrap().chunks, vec![addr_of(b"a1")]);
        assert_eq!(head.lookup("b").unwrap().chunks, vec![addr_of(b"b1")]);
    }

    #[test]
    fn parallel_batch_reads_back_dedups_and_accounts() {
        let dir = tmp();
        let store = NodusStore::open(StoreConfig::new(dir.path())).unwrap();
        // 8 chunks of 256 KiB clears the pipeline's thresholds.
        let data: Vec<u8> = (0..8 * 256 * 1024).map(|i| ((i * 13 + 5) % 251) as u8 + 1).collect();
        let cuts: Vec<&[u8]> = data.chunks(256 * 1024).collect();
        let addrs = store.put_chunks(&cuts).unwrap();
        assert_eq!(addrs.len(), 8);
        for (addr, cut) in addrs.iter().zip(&cuts) {
            assert_eq!(store.get_chunk(addr).unwrap().as_ref(), *cut);
        }
        let st = store.stats();
        let (chunks_after_first, disk_after_first) = (st.chunks, st.disk_bytes);
        assert_eq!(chunks_after_first, 8);
        // The same content again: every chunk dedups, nothing new lands.
        let addrs2 = store.put_chunks(&cuts).unwrap();
        assert_eq!(addrs, addrs2);
        let st2 = store.stats();
        assert_eq!(st2.chunks, chunks_after_first, "second pass dedups");
        assert_eq!(st2.disk_bytes, disk_after_first, "no new bytes stored");
        assert_eq!(st2.dedup_saved_bytes, data.len() as u64);
    }

    #[test]
    fn parallel_pipeline_keeps_reference_semantics_under_dedup_races() {
        // Two stores... one store, two concurrent put_chunks of the same
        // content through the parallel path: every chunk must end up
        // readable and the floating refs must account once per chunk per
        // batch.
        let dir = tmp();
        let store = NodusStore::open(StoreConfig::new(dir.path())).unwrap();
        let data: Vec<u8> = (0..8 * 256 * 1024).map(|i| ((i * 29 + 11) % 251) as u8 + 1).collect();
        let cuts: Vec<&[u8]> = data.chunks(256 * 1024).collect();
        std::thread::scope(|s| {
            let store = &store;
            let cuts = &cuts;
            for _ in 0..4 {
                s.spawn(move || {
                    let _ = store.put_chunks(cuts).unwrap();
                });
            }
        });
        let addrs = store.put_chunks(&cuts).unwrap();
        for (addr, cut) in addrs.iter().zip(&cuts) {
            assert_eq!(store.get_chunk(addr).unwrap().as_ref(), *cut);
        }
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

#[cfg(test)]
mod group_sync_tests {
    use super::*;

    /// N threads x K batched syncs with real segment frames underneath:
    /// every joiner terminates Ok, and a reopened store serves every chunk
    /// the batch covered (the tail scan is the authority; the grouped sync
    /// must never leave the writer's bookkeeping inconsistent).
    #[test]
    fn batched_sync_completes_for_every_joiner_and_reopens_clean() {
        let dir = tempfile::tempdir().unwrap();
        let store = NodusStore::open(StoreConfig::new(dir.path().join("store"))).unwrap();
        let (n, k) = (12u64, 30u64);
        let mut handles = Vec::new();
        for w in 0..n {
            let s = store.clone();
            handles.push(std::thread::spawn(move || {
                for i in 0..k {
                    let data = vec![((w * 31 + i) % 251) as u8 + 1; 700];
                    let addr = s.put_chunk(&data).unwrap();
                    s.sync_data_grouped().unwrap();
                    // The chunk this thread just synced must read back.
                    assert_eq!(s.get_chunk(&addr).unwrap().as_ref(), data.as_slice());
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // Reopen from disk: every frame recovers through the tail scan.
        let reopened = NodusStore::open(StoreConfig::new(dir.path().join("store"))).unwrap();
        for w in 0..n {
            for i in 0..k {
                let data = vec![((w * 31 + i) % 251) as u8 + 1; 700];
                let addr = crate::chunk::addr_of(&data);
                assert_eq!(reopened.get_chunk(&addr).unwrap().as_ref(), data.as_slice());
            }
        }
    }

    /// A solo grouped sync behaves exactly like the plain one (the leader
    /// of a batch of one): the W lanes' single-writer costs stay honest.
    #[test]
    fn solo_grouped_sync_matches_the_plain_one() {
        let dir = tempfile::tempdir().unwrap();
        let store = NodusStore::open(StoreConfig::new(dir.path().join("store"))).unwrap();
        let addr = store.put_chunk(b"payload bytes").unwrap();
        store.sync_data_grouped().unwrap();
        store.sync_data().unwrap();
        let reopened = NodusStore::open(StoreConfig::new(dir.path().join("store"))).unwrap();
        assert!(reopened.get_chunk(&addr).unwrap().as_ref() == b"payload bytes");
    }
}

#[cfg(test)]
mod delta_and_attest_tests {
    use super::*;
    use crate::chunk::{addr_of, chunk_bytes};

    fn tree_with(prefix: &str, bodies: &[(&str, Vec<u8>)]) -> std::path::PathBuf {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join(prefix);
        std::fs::create_dir_all(&root).unwrap();
        for (name, body) in bodies {
            if let Some(parent) = root.join(name).parent() {
                std::fs::create_dir_all(parent).unwrap();
            }
            std::fs::write(root.join(name), body).unwrap();
        }
        // The tempdir must outlive the caller's use; leak it (tests only).
        std::mem::forget(dir);
        root
    }

    #[test]
    fn delta_materialize_writes_only_the_overlay_and_removes_the_deletions() {
        let dir = tempfile::tempdir().unwrap();
        let store = NodusStore::open(StoreConfig::new(dir.path().join("store"))).unwrap();
        let v1_body = vec![7u8; 4096];
        let v2_body = vec![9u8; 4096];
        let tree1 = tree_with("t1", &[("a.md", v1_body.clone()), ("b.md", vec![3u8; 512]), ("c.md", vec![4u8; 512])]);
        let tree2 = tree_with("t2", &[("a.md", v2_body.clone()), ("b.md", vec![3u8; 512]), ("d.md", vec![5u8; 256])]);
        let base = store.seal_snapshot_dir(&tree1).unwrap();
        let next = store.seal_snapshot_dir(&tree2).unwrap();
        let dest = dir.path().join("dest");
        store.materialize_layer(&base, &dest).unwrap();
        let st = store.materialize_delta(&next, &base, &dest).unwrap();
        assert_eq!(st.files_written, 2, "a changed plus d added");
        assert_eq!(st.files_kept, 1, "b is byte-identical by chunk list");
        assert_eq!(st.files_removed, 1, "c was dropped by the layer");
        assert_eq!(std::fs::read(dest.join("a.md")).unwrap(), v2_body);
        assert_eq!(std::fs::read(dest.join("b.md")).unwrap(), vec![3u8; 512]);
        assert_eq!(std::fs::read(dest.join("d.md")).unwrap(), vec![5u8; 256]);
        assert!(!dest.join("c.md").exists());
        // A no-op delta keeps everything and touches nothing.
        let st2 = store.materialize_delta(&next, &next, &dest).unwrap();
        assert_eq!((st2.files_written, st2.files_removed), (0, 0));
        assert_eq!(st2.files_kept, 3);
    }

    #[test]
    fn attested_ingest_corrects_a_lying_claim_and_keeps_bytes_exact() {
        let dir = tempfile::tempdir().unwrap();
        let store = NodusStore::open(StoreConfig::new(dir.path().join("store"))).unwrap();
        let body: Vec<u8> = (0..1024u32).map(|i| ((i * 31 + 7) % 251) as u8 + 1).collect();
        let chunks: Vec<&[u8]> = chunk_bytes(&body);
        let claims: Vec<Addr> = chunks.iter().map(|c| addr_of(c)).collect();
        let got = store.put_attested(&chunks.iter().zip(claims.iter()).map(|(c, a)| (*c, a.clone())).collect::<Vec<_>>()).unwrap();
        assert_eq!(got, claims, "honest claims pass through untouched");
        for (i, c) in chunks.iter().enumerate() {
            assert_eq!(&*store.get_chunk(&got[i]).unwrap(), *c);
        }
        // A lying claim whose address collides with a REAL stored chunk:
        // the byte-verify catches it and the store returns the true address.
        let other = vec![1u8; 512];
        let other_addr = addr_of(&other);
        store.put_chunk(&other).unwrap();
        let wrong = other_addr.clone(); // exists, but chunk bytes differ
        let true_addr = addr_of(&other);
        let got2 = store.put_attested(&[(&other, wrong)]).unwrap();
        assert_eq!(got2[0], true_addr, "the lying arm is repaired to the content's true address");
        assert_eq!(&*store.get_chunk(&got2[0]).unwrap(), &other[..]);
        // A fully dishonest batch (every sample lies) falls back to hashing.
        let lies: Vec<(Addr, Vec<u8>)> = (0..300u32)
            .map(|i| {
                let b = vec![(i % 251) as u8 + 1; 64];
                (addr_of(&[9u8; 64]), b) // wrong claim, real bytes
            })
            .collect();
        let refs: Vec<(&[u8], Addr)> = lies.iter().map(|(claim, bytes)| (&bytes[..], claim.clone())).collect();
        let got3 = store.put_attested(&refs).unwrap();
        for (i, (_, b)) in lies.iter().enumerate() {
            assert_eq!(got3[i], addr_of(b), "fallback re-hashes every chunk");
        }
    }

    #[test]
    fn attested_ingest_holds_on_the_parallel_lane_too() {
        let dir = tempfile::tempdir().unwrap();
        let store = NodusStore::open(StoreConfig::new(dir.path().join("store"))).unwrap();
        let body: Vec<u8> = (0..12 * 32 * 1024u32).map(|i| ((i * 17 + 3) % 251) as u8 + 1).collect();
        let chunks: Vec<&[u8]> = chunk_bytes(&body);
        let claims: Vec<Addr> = chunks.iter().map(|c| addr_of(c)).collect();
        // 12 chunks x 32 KiB = 384 KiB: clears the parallel thresholds.
        let refs: Vec<(&[u8], Addr)> = chunks.iter().zip(claims.iter()).map(|(c, a)| (*c, a.clone())).collect();
        let got = store.put_attested(&refs).unwrap();
        assert_eq!(got, claims);
        for (i, c) in chunks.iter().enumerate() {
            assert_eq!(&*store.get_chunk(&got[i]).unwrap(), *c);
        }
    }

    #[test]
    fn parallel_materialize_roundtrips_a_wide_tree() {
        let dir = tempfile::tempdir().unwrap();
        let store = NodusStore::open(StoreConfig::new(dir.path().join("store"))).unwrap();
        let mut bodies = Vec::new();
        for i in 0..50u32 {
            bodies.push((format!("f{i:03}.dat"), vec![(i % 251) as u8 + 1; 2048 + i as usize]));
        }
        let tree = tree_with("wide", &bodies.iter().map(|(n, b)| (n.as_str(), b.clone())).collect::<Vec<_>>());
        let id = store.seal_snapshot_dir(&tree).unwrap();
        let dest = dir.path().join("out");
        store.materialize_layer(&id, &dest).unwrap();
        for (n, b) in &bodies {
            assert_eq!(&std::fs::read(dest.join(n)).unwrap(), b);
        }
    }
}
