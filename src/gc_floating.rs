// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// Apache-2.0
//
// Content-addressed garbage collection of uncommitted floating chunks
// (the `nodusfs-gc` roadmap item). Full design: docs/nodusfs.md, the gc
// section.
//
// Liveness contract: a chunk is live at marking time iff any of
//   1. a committed layer's manifest references it (the durable truth: every
//      manifest file under layers/, swarm heads included, is read fresh
//      every run; in-memory state is never trusted for layers),
//   2. a live session's overlay holds a floating reference (in-process),
//   3. the provenance journal carries a record of a session that has not
//      yet recorded `drop`: replay-needed records, so a crashed session
//      stays reconstructable and its chunks stay put,
//   4. it belongs to an in-flight publish (covered by 2 and 3: publish
//      chunks are the committing session's floating refs until the refs
//      transfer to the layer).
// Only chunks unreferenced by all of those are candidates.
//
// Crash consistency: marks are recomputed from durable state every run; no
// mutable marking state is persisted anywhere. The single persisted artifact
// is the checkpoint marker (gc/checkpoint.json), written between mark pass 1
// and pass 2, embedding the journal's prefix (byte length, line count,
// SHA-256) at the boundary. Journal replay confirms a marker: the journal is
// append-only, so a marker whose prefix no longer hashes true is stale or
// tampered; the run reports the detection and marking is recomputed from
// durable state. A confirmation failure on the run's own marker aborts the
// run before any byte is touched.
//
// The grace rule, stated plainly: a candidate is reaped only after it has
// been unreferenced across the checkpoint boundary. Mark pass 1 finds it
// unreferenced, the marker is written, and mark pass 2 re-verifies with the
// zero-reference check nested inside the segments lock that removes frames.
// A concurrent commit that references a candidate cancels it under the
// reference lock, and the store's write path re-verifies presence under that
// same lock before taking references, so a committing session can never
// reference data a reap removed.
//
// Reclaim is whole-segment compaction: survivors are rewritten into a fresh
// segment file (fdatasynced, published by rename), then the old segment is
// retired. The open tail segment is rolled first, so every segment is
// compactable. v0-layout per-chunk object files are deleted directly.
// Reclaimed bytes and counts go back into the accounting, and the run is
// receipted into the provenance journal as an auditable gc record.

use std::collections::{HashMap, HashSet};
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::time::Instant;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::chunk;
use crate::journal::Journal;
use crate::layer::LayerManifest;
use crate::store::NodusStore;
use crate::{Addr, FsError};

/// Run mode. `Report` is pure: it inventories zero-reference chunks and
/// touches nothing (no marker, no journal record, no byte moved). `Reap`
/// runs the checkpointed destructive pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GcMode {
    Report,
    Reap,
}

impl GcMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            GcMode::Report => "report",
            GcMode::Reap => "reap",
        }
    }
}

/// One candidate (or reaped) chunk in the inventory.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcCandidate {
    pub addr: Addr,
    pub stored_bytes: u64,
    pub logical_bytes: u64,
}

/// The result of one gc pass. Report mode fills everything except `reaped`
/// (always empty there); reap mode fills all.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcReport {
    pub mode: String,
    /// Reap mode: the checkpoint epoch this run marked across. Report mode:
    /// the epoch of the current marker (0 if none exists).
    pub epoch: u64,
    pub scanned_chunks: usize,
    /// Chunks held by some liveness source at mark time.
    pub live_chunks: usize,
    /// The zero-reference inventory (counts and bytes), sorted by address.
    pub candidates: Vec<GcCandidate>,
    pub candidate_stored_bytes: u64,
    pub candidate_logical_bytes: u64,
    /// Reap mode: what was physically reclaimed.
    pub reaped: Vec<GcCandidate>,
    /// Candidates a concurrent reference canceled before the boundary check.
    pub canceled: usize,
    /// Reap mode: true when the run aborted before touching a byte (its own
    /// marker failed journal replay confirmation).
    pub aborted: bool,
    /// True when a marker was found stale or unreadable (detected, never
    /// trusted; marking was recomputed from durable state).
    pub marker_stale_detected: bool,
    /// True when the run's reap was receipted into the provenance journal.
    pub journal_audited: bool,
    pub elapsed_ms: u64,
}

/// The checkpoint marker (gc/checkpoint.json): the store's only persisted gc
/// artifact. Confirmed by journal replay: the journal is append-only, so the
/// recorded prefix (length + line count + SHA-256) must still hash true.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GcMarker {
    pub epoch: u64,
    pub run: String,
    pub ts_ms: u64,
    pub journal_prefix_len: Option<u64>,
    pub journal_prefix_lines: Option<u64>,
    pub journal_prefix_sha256: Option<String>,
    pub candidate_count: usize,
    pub candidate_stored_bytes: u64,
    pub candidate_logical_bytes: u64,
}

const GC_REASON: &str =
    "unreferenced at mark pass 1 and pass 2 across checkpoint epoch; journal prefix sha confirmed";

struct Mark {
    scanned: usize,
    live: usize,
    candidate_addrs: Vec<Addr>,
    candidates: Vec<GcCandidate>,
    candidate_stored: u64,
    candidate_logical: u64,
    /// addr -> (stored bytes, logical bytes) for candidates
    sizes: HashMap<Addr, (u64, u64)>,
}

fn gc_marker_path(root: &Path) -> PathBuf {
    root.join("gc").join("marker.json")
}

impl NodusStore {
    /// Run one gc pass. See the module docs for the liveness and
    /// crash-consistency contract.
    pub fn gc(&self, mode: GcMode) -> Result<GcReport, FsError> {
        let _runner = self.gc.runner.lock().unwrap();
        let started = Instant::now();
        let mark = self.gc_mark()?;

        let mut report = GcReport {
            mode: mode.as_str().to_string(),
            epoch: 0,
            scanned_chunks: mark.scanned,
            live_chunks: mark.live,
            candidates: mark.candidates.clone(),
            candidate_stored_bytes: mark.candidate_stored,
            candidate_logical_bytes: mark.candidate_logical,
            reaped: Vec::new(),
            canceled: 0,
            aborted: false,
            marker_stale_detected: false,
            journal_audited: false,
            elapsed_ms: 0,
        };

        if matches!(mode, GcMode::Report) {
            // Report mode is pure: no marker, no journal record, no byte
            // moved, no candidate-set churn.
            report.epoch = self.gc_read_marker()?.map(|m| m.epoch).unwrap_or(0);
            report.elapsed_ms = started.elapsed().as_millis() as u64;
            return Ok(report);
        }

        // Previous marker: detected, never trusted. A marker that no longer
        // replays true (the journal moved backward, or the marker is
        // unreadable) is reported; this run's safety comes from its own
        // fresh boundary below, not from the old marker.
        let prev = match self.gc_read_marker() {
            Ok(m) => m,
            Err(_) => {
                report.marker_stale_detected = true;
                None
            }
        };
        if let Some(prev) = &prev {
            if !self.gc_marker_confirmed(prev)? {
                report.marker_stale_detected = true;
            }
        }
        let epoch = prev.as_ref().map(|m| m.epoch + 1).unwrap_or(1);
        // Install the candidate set: every commit that references a candidate
        // from here on cancels it under the reference lock (the grace rule).
        for addr in &mark.candidate_addrs {
            self.gc.pending.lock().unwrap().insert(addr.clone());
        }

        // The checkpoint boundary: write the marker (journal prefix anchored,
        // fsynced), then confirm it by replaying that prefix. A confirmation
        // failure means the journal moved underneath the mark: abort before
        // touching a byte and release the candidate set.
        let (prefix_len, prefix_lines, prefix_sha) = journal_prefix(
            &self.cfg.root.join("journal").join("ops.jsonl"),
        )?;
        let marker = GcMarker {
            epoch,
            run: format!("gc-{}-{epoch}", crate::store::now_ms()),
            ts_ms: crate::store::now_ms(),
            journal_prefix_len: prefix_len,
            journal_prefix_lines: prefix_lines,
            journal_prefix_sha256: prefix_sha,
            candidate_count: mark.candidates.len(),
            candidate_stored_bytes: mark.candidate_stored,
            candidate_logical_bytes: mark.candidate_logical,
        };
        self.gc_write_marker(&marker)?;
        if !self.gc_marker_confirmed(&marker)? {
            self.gc.pending.lock().unwrap().clear();
            report.aborted = true;
            report.epoch = epoch;
            report.elapsed_ms = started.elapsed().as_millis() as u64;
            return Ok(report);
        }

        // Mark pass 2 + physical reclaim, one segments section.
        let (reaped, canceled) = self.gc_reap(&mark.candidate_addrs, &mark.sizes)?;

        // RAM tier: a reaped chunk must not linger as a cache hit for data
        // the store no longer holds.
        for c in &reaped {
            self.gc_drop_ram(&c.addr);
        }
        let reaped_stored: u64 = reaped.iter().map(|c| c.stored_bytes).sum();
        let reaped_logical: u64 = reaped.iter().map(|c| c.logical_bytes).sum();
        {
            let mut s = self.stats.lock().unwrap();
            let st = &mut s.store;
            st.disk_bytes = st.disk_bytes.saturating_sub(reaped_stored);
            st.chunks = st.chunks.saturating_sub(reaped.len() as u64);
            st.logical_bytes = st.logical_bytes.saturating_sub(reaped_logical);
            st.gc_runs += 1;
            st.gc_reaped_chunks += reaped.len() as u64;
            st.gc_reaped_stored_bytes += reaped_stored;
            st.gc_reaped_logical_bytes += reaped_logical;
            st.gc_last_epoch = epoch;
        }
        if !reaped.is_empty() {
            if let Some(j) = &self.journal {
                j.record(serde_json::json!({
                    "ts": crate::store::now_ms(), "session": "gc", "seq": 0, "op": "gc",
                    "epoch": epoch, "run": marker.run,
                    "reason": GC_REASON,
                    "reaped": reaped.iter()
                        .map(|c| serde_json::json!({
                            "addr": c.addr, "stored": c.stored_bytes, "logical": c.logical_bytes,
                        }))
                        .collect::<Vec<_>>(),
                    "count": reaped.len(),
                    "stored_bytes": reaped_stored,
                    "logical_bytes": reaped_logical,
                }));
                j.sync();
                report.journal_audited = true;
            }
        }
        // The run's candidate set is done; the next run recomputes fresh.
        self.gc.pending.lock().unwrap().clear();
        report.reaped = reaped;
        report.canceled = canceled;
        report.epoch = epoch;
        report.elapsed_ms = started.elapsed().as_millis() as u64;
        Ok(report)
    }

    /// Read the checkpoint marker. Err means the marker exists but is
    /// unreadable (detection, never trust).
    pub fn gc_read_marker(&self) -> Result<Option<GcMarker>, FsError> {
        let path = gc_marker_path(&self.cfg.root);
        if !path.exists() {
            return Ok(None);
        }
        let raw = std::fs::read(&path)?;
        serde_json::from_slice(&raw)
            .map(Some)
            .map_err(|e| FsError::Corrupt(format!("gc checkpoint marker: {e}")))
    }

    /// Journal replay confirmation: the marker's recorded journal prefix must
    /// still hash true. Append-only journal, so a mismatch is staleness or
    /// tampering, never normal growth.
    pub fn gc_marker_confirmed(&self, marker: &GcMarker) -> Result<bool, FsError> {
        let (len, sha) = match (marker.journal_prefix_len, marker.journal_prefix_sha256.clone()) {
            (Some(l), Some(s)) => (l, s),
            _ => return Ok(true),
        };
        let path = self.cfg.root.join("journal").join("ops.jsonl");
        let mut f = match std::fs::File::open(&path) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        if f.metadata()?.len() < len {
            return Ok(false);
        }
        let mut buf = vec![0u8; len as usize];
        f.read_exact(&mut buf)?;
        Ok(chunk::hex(&Sha256::digest(&buf)) == sha)
    }

    /// Mark: enumerate the store, apply every liveness source, size the
    /// candidates. No mutation.
    fn gc_mark(&self) -> Result<Mark, FsError> {
        let journal_path = self.cfg.root.join("journal").join("ops.jsonl");
        let (seg_frames, legacy) = {
            let seg = self.segments.lock().unwrap();
            (seg.addrs_with_lens(), legacy_objects(&self.cfg.root))
        };
        let seg_set: HashSet<Addr> = seg_frames.iter().map(|(a, _)| a.clone()).collect();
        let mut stored_bytes: HashMap<Addr, u64> =
            seg_frames.iter().map(|(a, l)| (a.clone(), *l)).collect();
        let mut stored: Vec<Addr> = Vec::with_capacity(seg_frames.len() + legacy.len());
        for (a, _) in &seg_frames {
            stored.push(a.clone());
        }
        for (a, l) in &legacy {
            *stored_bytes.entry(a.clone()).or_default() += *l;
            if !seg_set.contains(a) {
                stored.push(a.clone());
            }
        }

        let manifest_refs = scan_manifest_refs(&self.cfg.root)?;
        let journal_live = scan_journal_live(&journal_path);

        let mut live = 0usize;
        let mut cand: Vec<Addr> = Vec::new();
        {
            let refs = self.refs.lock().unwrap();
            for a in &stored {
                let held = refs.floating.get(a).copied().unwrap_or(0) > 0
                    || manifest_refs.contains(a)
                    || journal_live.contains(a);
                if held {
                    live += 1;
                } else {
                    cand.push(a.clone());
                }
            }
        }
        cand.sort();

        // Sizes: stored bytes from the maps, logical bytes by decompressing
        // each candidate exactly once.
        let mut sizes: HashMap<Addr, (u64, u64)> = HashMap::new();
        {
            let mut seg = self.segments.lock().unwrap();
            for a in &cand {
                let payload = match seg.get(a)? {
                    Some(p) => p,
                    None => match std::fs::read(self.object_path(a)) {
                        Ok(b) => b,
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(e) => return Err(e.into()),
                    },
                };
                let logical = chunk::decompress(&payload)?.len() as u64;
                let stored = stored_bytes.get(a).copied().unwrap_or(0);
                sizes.insert(a.clone(), (stored, logical));
            }
        }
        cand.retain(|a| sizes.contains_key(a));
        let candidates: Vec<GcCandidate> = cand
            .iter()
            .map(|a| {
                let (stored, logical) = sizes[a];
                GcCandidate { addr: a.clone(), stored_bytes: stored, logical_bytes: logical }
            })
            .collect();
        let candidate_stored = candidates.iter().map(|c| c.stored_bytes).sum();
        let candidate_logical = candidates.iter().map(|c| c.logical_bytes).sum();
        Ok(Mark {
            scanned: stored.len(),
            live,
            candidate_addrs: cand,
            candidates,
            candidate_stored,
            candidate_logical,
            sizes,
        })
    }

    /// Mark pass 2 + physical reclaim, inside ONE segments section: the
    /// zero-reference verify is nested under the same lock that removes
    /// frames, so a committing writer's verify + reference (also under that
    /// lock) can never interleave with a reap that would strand it.
    fn gc_reap(
        &self,
        candidates: &[Addr],
        sizes: &HashMap<Addr, (u64, u64)>,
    ) -> Result<(Vec<GcCandidate>, usize), FsError> {
        if candidates.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let canceled;
        let mut reaped: Vec<GcCandidate>;
        {
            let mut seg = self.segments.lock().unwrap();
            // Roll the open tail segment first so every segment is
            // compactable (a legitimate segment roll: fdatasync + index).
            seg.finalize_writer()?;
            let present: Vec<Addr> = candidates
                .iter()
                .filter(|a| seg.contains(a) || self.object_path(a).exists())
                .cloned()
                .collect();
            let committed: Vec<Addr> = {
                let refs = self.refs.lock().unwrap();
                let pend = self.gc.pending.lock().unwrap();
                present
                    .iter()
                    .filter(|a| {
                        refs.floating.get(*a).copied().unwrap_or(0) == 0
                            && refs.layer.get(*a).copied().unwrap_or(0) == 0
                            && pend.contains(*a)
                    })
                    .cloned()
                    .collect()
            };
            canceled = present.len() - committed.len();
            let seg_set: HashSet<Addr> = committed
                .iter()
                .filter(|a| seg.contains(a))
                .cloned()
                .collect();
            let mut stored_by_addr: HashMap<Addr, u64> = HashMap::new();
            for (addr, len) in seg.compact(&seg_set)? {
                *stored_by_addr.entry(addr).or_default() += len;
            }
            // v0-layout object files reap directly.
            for addr in &committed {
                let path = self.object_path(addr);
                if path.exists() {
                    let len = std::fs::metadata(&path)?.len();
                    std::fs::remove_file(&path)?;
                    *stored_by_addr.entry(addr.clone()).or_default() += len;
                }
            }
            reaped = stored_by_addr
                .into_iter()
                .map(|(addr, stored)| {
                    let logical = sizes.get(&addr).map(|s| s.1).unwrap_or(0);
                    GcCandidate { addr, stored_bytes: stored, logical_bytes: logical }
                })
                .collect();
        }
        reaped.sort_by(|a, b| a.addr.cmp(&b.addr));
        Ok((reaped, canceled))
    }
}


impl NodusStore {
    /// Write the checkpoint marker atomically (tmp + rename). The marker is
    /// fsynced before the rename, deliberately stronger than the manifest
    /// publish path: the marker anchors the audit claims the journal carries.
    fn gc_write_marker(&self, marker: &GcMarker) -> Result<(), FsError> {
        let dir = self.cfg.root.join("gc");
        std::fs::create_dir_all(&dir)?;
        let bytes = serde_json::to_vec_pretty(marker)
            .map_err(|e| FsError::Corrupt(e.to_string()))?;
        let tmp = dir.join("marker.json.tmp");
        {
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, gc_marker_path(&self.cfg.root))?;
        Ok(())
    }
}

/// The journal's current prefix: (byte length, line count, sha256 hex).
type GcJournalPrefix = (Option<u64>, Option<u64>, Option<String>);
fn journal_prefix(path: &Path) -> Result<GcJournalPrefix, FsError> {
    let mut f = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok((None, None, None)),
        Err(e) => return Err(e.into()),
    };
    let len = f.metadata()?.len();
    let mut buf = Vec::with_capacity(len as usize);
    std::io::Read::take(&mut f, len).read_to_end(&mut buf)?;
    let lines = buf.iter().filter(|&&b| b == b'\n').count() as u64;
    Ok((Some(len), Some(lines), Some(chunk::hex(&Sha256::digest(&buf)))))
}

/// Every chunk address referenced by any layer manifest on disk (the durable
/// truth for committed content, swarm heads included). Unparsable or
/// transient (.tmp) files are skipped.
fn scan_manifest_refs(root: &Path) -> Result<HashSet<String>, FsError> {
    let mut out = HashSet::new();
    let dir = root.join("layers");
    for entry in std::fs::read_dir(&dir)?.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if !name.ends_with(".json") || name.ends_with(".tmp") {
            continue;
        }
        if let Ok(raw) = std::fs::read(entry.path()) {
            if let Ok(m) = serde_json::from_slice::<LayerManifest>(&raw) {
                for entry in &m.entries {
                    out.extend(entry.chunks.iter().cloned());
                }
            }
        }
    }
    Ok(out)
}

/// Every chunk address the journal's replay-needed records reference: chunks
/// named by a session that has not yet recorded `drop`. A crashed session
/// keeps its overlay reconstructable, so its chunks are live.
fn scan_journal_live(path: &Path) -> HashSet<Addr> {
    let rows = match Journal::replay(path) {
        Ok(rows) => rows,
        Err(_) => return HashSet::new(),
    };
    let mut chunks_by_session: HashMap<String, HashSet<Addr>> = HashMap::new();
    let mut dropped: HashSet<String> = HashSet::new();
    for row in &rows {
        let sid = row.get("session").and_then(|v| v.as_str()).unwrap_or("").to_string();
        match row.get("op").and_then(|v| v.as_str()).unwrap_or("") {
            "drop" => {
                dropped.insert(sid);
            }
            "write" | "append" => {
                if let Some(arr) = row.get("chunks").and_then(|v| v.as_array()) {
                    for c in arr {
                        if let Some(s) = c.as_str() {
                            chunks_by_session.entry(sid.clone()).or_default().insert(s.to_string());
                        }
                    }
                }
            }
            _ => {}
        }
    }
    let mut live = HashSet::new();
    for (sid, chunks) in chunks_by_session {
        if !dropped.contains(&sid) {
            live.extend(chunks);
        }
    }
    live
}

/// Legacy v0-layout objects: files under objects/<2 hex>/<addr>, where the
/// full address is the shard directory name plus the file name.
fn legacy_objects(root: &Path) -> Vec<(Addr, u64)> {
    let mut out = Vec::new();
    let Ok(top) = std::fs::read_dir(root.join("objects")) else {
        return out;
    };
    for shard in top.flatten() {
        if !shard.path().is_dir() {
            continue;
        }
        let shard_name = shard.file_name().to_string_lossy().into_owned();
        let Ok(rd) = std::fs::read_dir(shard.path()) else { continue };
        for f in rd.flatten() {
            let name = f.file_name().to_string_lossy().into_owned();
            let len = f.metadata().map(|m| m.len()).unwrap_or(0);
            out.push((format!("{shard_name}{name}"), len));
        }
    }
    out
}

// ============================================================================
// gc eval battery: the dedicated eval section nodusfs-eval gates on
// (`cargo test gc_eval`, or `make gc-eval`). Every safety property the
// design states is tested here, not assumed.
// ============================================================================

#[cfg(test)]
mod gc_eval {
    use super::*;
    use crate::chunk::{addr_of, chunk_bytes};
    use crate::session::replay_session;
    use crate::store::open_session_on;
    use crate::{AgentFs, AgentView, LayerId, StoreConfig};
    use std::collections::BTreeMap;
    use std::sync::mpsc;
    use std::sync::Arc;

    fn store_at(root: &std::path::Path) -> Arc<NodusStore> {
        let mut cfg = StoreConfig::new(root);
        cfg.use_pack = false;
        NodusStore::open(cfg).unwrap()
    }

    fn store_in(dir: &std::path::Path) -> (std::path::PathBuf, Arc<NodusStore>) {
        let sroot = dir.join("store");
        (sroot.clone(), store_at(&sroot))
    }

    /// Deterministic pseudo-random bytes (distinct per key; never a
    /// constant-fill body, which would collapse to one chunk).
    fn uniq(key: u64, len: usize) -> Vec<u8> {
        let mut x = 0x9e3779b97f4a7c15u64 ^ key.wrapping_mul(0xff51afd7ed558ccd);
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x % 251) as u8
            })
            .collect()
    }

    fn addrs_of(data: &[u8]) -> Vec<Addr> {
        chunk_bytes(data).iter().map(|c| addr_of(c)).collect()
    }

    fn journal_of(sroot: &std::path::Path) -> std::path::PathBuf {
        sroot.join("journal").join("ops.jsonl")
    }

    /// Byte-level fingerprint of every file under the store root.
    fn file_digests(root: &std::path::Path) -> BTreeMap<String, (u64, u64)> {
        fn walk(dir: &std::path::Path, root: &std::path::Path, out: &mut BTreeMap<String, (u64, u64)>) {
            for e in std::fs::read_dir(dir).unwrap().flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, root, out);
                } else {
                    let data = std::fs::read(&p).unwrap();
                    let h = Sha256::digest(&data);
                    let head = u64::from_be_bytes(h[..8].to_vec().try_into().unwrap());
                    let rel = p.strip_prefix(root).unwrap().to_string_lossy().into_owned();
                    out.insert(rel, (data.len() as u64, head));
                }
            }
        }
        let mut out = BTreeMap::new();
        walk(root, root, &mut out);
        out
    }

    /// (a) A gc run over a store with discarded sessions reaps only true
    /// zero-reference chunks: the committed layer's chunks, the base layer's
    /// chunks, and a dedup'd shared chunk all survive; the discarded
    /// sessions' floating chunks do not. Report-only mode reaps nothing.
    #[test]
    fn a_reaps_only_true_zero_reference_chunks() {
        let dir = tempfile::tempdir().unwrap();
        let (sroot, s) = store_in(dir.path());
        let tree = dir.path().join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        std::fs::write(tree.join("ctx.md"), b"shared system prompt body").unwrap();
        let base = s.seal_snapshot(&tree).unwrap();

        let owned = uniq(1, 600);
        let garbage_b = uniq(2, 700);
        let garbage_tail = uniq(3, 300);
        let garbage_c = uniq(4, 500);
        {
            let mut w = open_session_on(&s, Some(base.clone())).unwrap();
            w.write("work/one.md", &owned).unwrap();
            w.commit().unwrap();
        }
        {
            // discarded session one: unique overlay content, never committed
            let mut d = open_session_on(&s, None).unwrap();
            d.write("scratch/b.md", &garbage_b).unwrap();
            d.append("scratch/b.md", &garbage_tail).unwrap();
            drop(d);
        }
        {
            // discarded session two: duplicates committed content (the shared
            // chunk must survive) plus one unique floating chunk
            let mut d = open_session_on(&s, None).unwrap();
            d.write("copy/of-one.md", &owned).unwrap();
            d.write("scratch/c.md", &garbage_c).unwrap();
            drop(d);
        }

        let mut garbage: HashSet<Addr> = HashSet::new();
        for d in [&garbage_b, &garbage_tail, &garbage_c] {
            garbage.extend(addrs_of(d));
        }
        let owned_addrs: HashSet<Addr> = addrs_of(&owned).into_iter().collect();

        // Report mode: the inventory is exactly the garbage, nothing reaped.
        let rep = s.gc(GcMode::Report).unwrap();
        assert_eq!(rep.mode, "report");
        assert_eq!(rep.reaped.len(), 0);
        let rep_addrs: HashSet<Addr> = rep.candidates.iter().map(|c| c.addr.clone()).collect();
        assert_eq!(
            rep_addrs, garbage,
            "the inventory must be exactly the discarded sessions' floating chunks"
        );

        // Reap mode: the same set, physically reclaimed.
        let rep2 = s.gc(GcMode::Reap).unwrap();
        assert_eq!(rep2.mode, "reap");
        let reaped_addrs: HashSet<Addr> = rep2.reaped.iter().map(|c| c.addr.clone()).collect();
        assert_eq!(reaped_addrs, garbage);
        assert_eq!(rep2.canceled, 0);
        assert_eq!(rep2.epoch, 1);
        assert!(rep2.journal_audited);

        // Survivors read back; reaped addrs are gone.
        let bm = s.manifest_for(&base).unwrap();
        for e in &bm.entries {
            for c in &e.chunks {
                s.get_chunk(c).unwrap();
            }
        }
        for c in &owned_addrs {
            s.get_chunk(c).unwrap();
        }
        for a in &garbage {
            assert!(s.get_chunk(a).is_err(), "reaped chunk {a} must be gone");
        }

        // A fresh session can rewrite reaped content end to end.
        let mut w2 = open_session_on(&s, None).unwrap();
        w2.write("again/b.md", &garbage_b).unwrap();
        assert_eq!(w2.read("again/b.md").unwrap(), garbage_b);

        // Accounting went back into the store stats, exactly.
        let st = s.stats();
        assert_eq!(st.gc_reaped_chunks, garbage.len() as u64);
        assert_eq!(st.gc_reaped_stored_bytes, rep2.reaped.iter().map(|c| c.stored_bytes).sum::<u64>());
        assert_eq!(st.gc_reaped_logical_bytes, rep2.reaped.iter().map(|c| c.logical_bytes).sum::<u64>());
        assert!(st.gc_last_epoch >= 1);

        // The audit trail replays: what was reaped, when, and why.
        let rows = Journal::replay(&journal_of(&sroot)).unwrap();
        let gc_rows: Vec<&serde_json::Value> = rows
            .iter()
            .filter(|r| r.get("op").and_then(|v| v.as_str()) == Some("gc"))
            .collect();
        assert_eq!(gc_rows.len(), 1);
        let row = gc_rows[0];
        assert_eq!(row.get("epoch").and_then(|v| v.as_u64()), Some(1));
        assert!(row
            .get("reason")
            .and_then(|v| v.as_str())
            .unwrap_or_default()
            .contains("checkpoint"));
        assert_eq!(row.get("count").and_then(|v| v.as_u64()), Some(garbage.len() as u64));
    }

    /// (b) No gc run can ever reap a chunk a replay would need. A session
    /// that never recorded `drop` (the crash case) keeps its chunks across a
    /// store reopen and a reap, and replay reconstructs it byte for byte. A
    /// session that DID drop is fair game (the negative control).
    #[test]
    fn b_replay_needed_chunks_survive_every_gc_run() {
        let dir = tempfile::tempdir().unwrap();
        let (sroot, s1) = store_in(dir.path());
        let tree = dir.path().join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        std::fs::write(tree.join("ctx.md"), b"system prompt").unwrap();
        let base = s1.seal_snapshot(&tree).unwrap();
        let crash_state = uniq(11, 900);
        let xid;
        {
            let mut x = open_session_on(&s1, Some(base.clone())).unwrap();
            xid = x.session_id().to_string();
            x.write("state/pending.md", &crash_state).unwrap();
            // The crash: no drop record, no reference release.
            std::mem::forget(x);
        }
        // A fresh store handle on the same root: in-memory references are
        // gone; only the durable journal and manifests remain.
        let s2 = store_at(&sroot);
        let crash_addrs: HashSet<Addr> = addrs_of(&crash_state).into_iter().collect();

        let rep = s2.gc(GcMode::Reap).unwrap();
        for a in &crash_addrs {
            assert!(
                !rep.reaped.iter().any(|c| &c.addr == a),
                "a replay-needed chunk must never be a reap candidate"
            );
        }
        // Replay reconstructs the crashed session on the reaped store.
        let r = replay_session(&s2, &Some(base.clone()), &xid).unwrap();
        assert_eq!(r.read("state/pending.md").unwrap(), crash_state);

        // Negative control: a session that dropped IS reapable.
        let dead = uniq(12, 400);
        {
            let mut y = open_session_on(&s2, Some(base.clone())).unwrap();
            y.write("scratch/dead.md", &dead).unwrap();
            drop(y);
        }
        let dead_addrs: HashSet<Addr> = addrs_of(&dead).into_iter().collect();
        let rep2 = s2.gc(GcMode::Reap).unwrap();
        for a in &dead_addrs {
            assert!(rep2.reaped.iter().any(|c| &c.addr == a));
        }
        for a in &crash_addrs {
            s2.get_chunk(a).unwrap();
        }
        let r2 = replay_session(&s2, &Some(base), &xid).unwrap();
        assert_eq!(r2.read("state/pending.md").unwrap(), crash_state);
    }

    /// (c) Concurrent commit-during-gc cannot lose a referenced chunk:
    /// writers keep committing over a base layer while the reaper runs in a
    /// loop, some of them deliberately re-writing exactly the garbage bytes
    /// (the dedup resurrection arm of the race). Every committed layer's
    /// chunks must exist and read back when the dust settles.
    #[test]
    fn c_commit_during_gc_loses_no_referenced_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let (sroot, s) = store_in(dir.path());
        let _ = sroot;
        let tree = dir.path().join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        let shared = uniq(21, 800);
        std::fs::write(tree.join("prompt.md"), &shared).unwrap();
        let base = s.seal_snapshot(&tree).unwrap();
        // Pre-seeded garbage: writers re-write exactly these bytes, so
        // commits race the reaper on candidate addresses.
        let garbage: Vec<Vec<u8>> = (0..4u64).map(|k| uniq(30 + k, 700)).collect();
        for (k, g) in garbage.iter().enumerate() {
            let mut d = open_session_on(&s, None).unwrap();
            d.write(&format!("seed/{k}.md"), g).unwrap();
            drop(d);
        }

        let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let runs = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let (layers_tx, layers_rx) = mpsc::channel::<(LayerId, Vec<u8>)>();
        let (err_tx, err_rx) = mpsc::channel::<String>();
        let mut handles = Vec::new();
        for w in 0..4u64 {
            let s = s.clone();
            let done = done.clone();
            let tx = layers_tx.clone();
            let errs = err_tx.clone();
            let base = base.clone();
            let garbage = garbage.clone();
            handles.push(std::thread::spawn(move || {
                let mut x = 0x9e3779b97f4a7c15u64 ^ (w + 1).wrapping_mul(0xff51afd7ed558ccd);
                let mut next = move || {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    x
                };
                for i in 0..30usize {
                    if done.load(std::sync::atomic::Ordering::Relaxed) {
                        return;
                    }
                    let mut sess = match open_session_on(&s, Some(base.clone())) {
                        Ok(v) => v,
                        Err(e) => {
                            let _ = errs.send(format!("open: {e}"));
                            return;
                        }
                    };
                    let path = format!("w{w}/f{i}.md");
                    let expect: Vec<u8> = match i % 3 {
                        0 => {
                            // Re-write exactly a garbage body: the dedup arm
                            // of the commit-vs-reap race.
                            let g = garbage[(next() % 4) as usize].clone();
                            if sess.write(&path, &g).is_err() {
                                let _ = errs.send("write".into());
                                return;
                            }
                            g
                        }
                        1 => {
                            let fresh = uniq(1000 + w * 100 + i as u64, 600);
                            if sess.write(&path, &fresh).is_err() {
                                let _ = errs.send("write".into());
                                return;
                            }
                            fresh
                        }
                        _ => {
                            let fresh = uniq(2000 + w * 100 + i as u64, 400);
                            let tail = uniq(3000 + w * 100 + i as u64, 200);
                            if sess.write(&path, &fresh).is_err() || sess.append(&path, &tail).is_err()
                            {
                                let _ = errs.send("append".into());
                                return;
                            }
                            let mut all = fresh;
                            all.extend_from_slice(&tail);
                            all
                        }
                    };
                    if next() % 2 == 0 {
                        match sess.commit() {
                            Ok(id) => {
                                let _ = tx.send((id, expect));
                            }
                            Err(e) => {
                                let _ = errs.send(format!("commit: {e}"));
                                return;
                            }
                        }
                    }
                    // else: the session drops uncommitted, a discard under
                    // the reaper's feet.
                }
            }));
        }
        // The reaper runs until the writers are done.
        let s_gc = s.clone();
        let done_gc = done.clone();
        let runs_gc = runs.clone();
        let errs_gc = err_tx.clone();
        let gc_thread = std::thread::spawn(move || {
            while !done_gc.load(std::sync::atomic::Ordering::Relaxed) {
                match s_gc.gc(GcMode::Reap) {
                    Ok(_) => {
                        runs_gc.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    Err(e) => {
                        let _ = errs_gc.send(format!("gc: {e}"));
                        return;
                    }
                }
            }
        });
        for h in handles {
            h.join().unwrap();
        }
        done.store(true, std::sync::atomic::Ordering::Relaxed);
        gc_thread.join().unwrap();
        drop(layers_tx);
        drop(err_tx);
        let mut layers = Vec::new();
        while let Ok(v) = layers_rx.try_recv() {
            layers.push(v);
        }
        let errs: Vec<String> = err_rx.try_iter().collect();
        assert!(errs.is_empty(), "concurrent gc + commit surfaced errors: {errs:?}");
        assert!(runs.load(std::sync::atomic::Ordering::Relaxed) >= 1, "the reaper must have run");
        assert!(layers.len() >= 4, "expected commits to have landed");

        // Every committed layer's chunks exist and read back, byte for byte.
        for (id, expect) in &layers {
            let m = s.manifest_for(id).unwrap();
            for e in &m.entries {
                for c in &e.chunks {
                    s.get_chunk(c)
                        .unwrap_or_else(|err| panic!("chunk {c} of committed layer {id} missing: {err}"));
                }
            }
            // The entry this writer contributed is somewhere in the layer.
            let found = m.entries.iter().any(|e| {
                let mut buf = Vec::new();
                let mut ok = true;
                for c in &e.chunks {
                    match s.get_chunk(c) {
                        Ok(b) => buf.extend_from_slice(&b),
                        Err(_) => ok = false,
                    }
                }
                ok && buf == *expect
            });
            assert!(found, "committed content of {id} lost under gc");
        }

        // A final report must show no committed-layer chunk as a candidate.
        let final_rep = s.gc(GcMode::Report).unwrap();
        for (id, _) in &layers {
            let m = s.manifest_for(id).unwrap();
            for e in &m.entries {
                for c in &e.chunks {
                    assert!(
                        !final_rep.candidates.iter().any(|cand| &cand.addr == c),
                        "committed chunk {c} reported as garbage"
                    );
                }
            }
        }
    }

    /// (d) Report-only mode reaps nothing: byte-identical store files,
    /// identical accounting, no marker, no journal record.
    #[test]
    fn d_report_only_reaps_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let (sroot, s) = store_in(dir.path());
        let tree = dir.path().join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        std::fs::write(tree.join("ctx.md"), b"system prompt").unwrap();
        let base = s.seal_snapshot(&tree).unwrap();
        let garbage = uniq(51, 700);
        {
            let mut d = open_session_on(&s, Some(base.clone())).unwrap();
            d.write("scratch/g.md", &garbage).unwrap();
            drop(d);
        }

        let before = file_digests(&sroot);
        let st0 = s.stats();
        let rep = s.gc(GcMode::Report).unwrap();
        assert_eq!(rep.candidates.len(), addrs_of(&garbage).len());
        assert_eq!(rep.reaped.len(), 0);
        let st1 = s.stats();
        assert_eq!(st0.chunks, st1.chunks);
        assert_eq!(st0.logical_bytes, st1.logical_bytes);
        assert_eq!(st0.disk_bytes, st1.disk_bytes);
        assert_eq!(st1.gc_runs, 0);
        let after = file_digests(&sroot);
        assert_eq!(before, after, "report mode must not touch a byte of the store");
        assert!(!sroot.join("gc").join("marker.json").exists(), "report mode writes no marker");

        // And the same inventory reaps afterwards (state was untouched).
        let rep2 = s.gc(GcMode::Reap).unwrap();
        assert_eq!(rep2.reaped.len(), rep.candidates.len());
    }

    /// (e) Marker staleness and tampering are detected, never trusted: a
    /// truncated journal fails prefix confirmation, a corrupt marker is
    /// detected and replaced, and the audit trail replays.
    #[test]
    fn e_marker_staleness_is_detected_and_audit_replays() {
        let dir = tempfile::tempdir().unwrap();
        let (sroot, s) = store_in(dir.path());
        let garbage = uniq(61, 500);
        {
            let mut d = open_session_on(&s, None).unwrap();
            d.write("junk", &garbage).unwrap();
            drop(d);
        }
        let run1 = s.gc(GcMode::Reap).unwrap();
        assert_eq!(run1.epoch, 1);
        let mpath = sroot.join("gc").join("marker.json");
        let m = s.gc_read_marker().unwrap().unwrap();
        assert_eq!(m.epoch, 1);
        assert!(s.gc_marker_confirmed(&m).unwrap());

        // Journal truncation: the marker's prefix no longer replays true.
        let jpath = journal_of(&sroot);
        let raw = std::fs::read(&jpath).unwrap();
        std::fs::write(&jpath, &raw[..raw.len() / 2]).unwrap();
        // Fresh garbage so the post-truncation runs still have something to
        // reap (and therefore audit).
        for k in 0..2u64 {
            let mut d = open_session_on(&s, None).unwrap();
            d.write(&format!("junk/{k}"), &uniq(70 + k, 400)).unwrap();
            drop(d);
        }
        assert!(
            !s.gc_marker_confirmed(&m).unwrap(),
            "a marker whose journal prefix moved must be detected as stale"
        );
        let run2 = s.gc(GcMode::Reap).unwrap();
        assert!(run2.marker_stale_detected, "staleness must be detected, never trusted");
        assert_eq!(run2.epoch, 2);

        // An unreadable marker is the same: detected and replaced.
        std::fs::write(&mpath, b"{ not json").unwrap();
        assert!(s.gc_read_marker().is_err());
        let run3 = s.gc(GcMode::Reap).unwrap();
        assert!(run3.marker_stale_detected);
        let m3 = s.gc_read_marker().unwrap().unwrap();
        assert!(s.gc_marker_confirmed(&m3).unwrap());

        // The audit trail replays with what / when / why.
        let rows = Journal::replay(&jpath).unwrap();
        let gc_rows: Vec<&serde_json::Value> = rows
            .iter()
            .filter(|r| r.get("op").and_then(|v| v.as_str()) == Some("gc"))
            .collect();
        assert!(!gc_rows.is_empty());
        for r in gc_rows {
            assert!(r.get("epoch").and_then(|v| v.as_u64()).is_some());
            assert!(r.get("ts").and_then(|v| v.as_u64()).is_some());
            assert!(r
                .get("reason")
                .and_then(|v| v.as_str())
                .unwrap_or_default()
                .contains("checkpoint"));
        }
    }

    /// (f) v0-layout object files reap too, and only when truly
    /// zero-reference; manifest-referenced object data survives.
    #[test]
    fn f_legacy_object_files_reap_and_live_ones_survive() {
        let dir = tempfile::tempdir().unwrap();
        let (sroot, s) = store_in(dir.path());
        let tree = dir.path().join("tree");
        std::fs::create_dir_all(&tree).unwrap();
        std::fs::write(tree.join("live.md"), b"manifest-referenced body").unwrap();
        let base = s.seal_snapshot(&tree).unwrap();
        let live = s.manifest_for(&base).unwrap().entries[0].chunks[0].clone();

        // A legacy object file holding unreferenced bytes.
        let dead = uniq(71, 300);
        let dead_addr = addr_of(&dead);
        let stored = chunk::compress(&dead).unwrap();
        let dead_path = sroot.join("objects").join(&dead_addr[..2]).join(&dead_addr[2..]);
        std::fs::create_dir_all(dead_path.parent().unwrap()).unwrap();
        std::fs::write(&dead_path, &stored).unwrap();
        // And a redundant legacy copy of a live chunk (its addr is referenced).
        let live_path = sroot.join("objects").join(&live[..2]).join(&live[2..]);
        std::fs::create_dir_all(live_path.parent().unwrap()).unwrap();
        std::fs::write(&live_path, chunk::compress(b"manifest-referenced body").unwrap()).unwrap();

        let rep = s.gc(GcMode::Reap).unwrap();
        assert!(rep.reaped.iter().any(|c| c.addr == dead_addr));
        assert!(!dead_path.exists(), "the zero-reference object file must be reaped");
        assert!(live_path.exists(), "manifest-referenced object data must survive");
        s.get_chunk(&live).unwrap();
    }
}
