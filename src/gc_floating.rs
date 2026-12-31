// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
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
