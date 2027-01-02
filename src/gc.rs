// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
// SPDX-License-Identifier: Apache-2.0

//! Offline garbage collection: keep the layers that are still reachable and every chunk they use, reclaim the rest.
//!
//! The roots are every namespace head, the last `keep_heads` heads in each namespace's network history (the window
//! the network service still serves reads from), every pinned layer (`<root>/pins/<id>`, for example snapshots a
//! product still lists) and any layers named by the caller. Everything else is garbage: unreferenced layer manifests and their packs, loose objects and segment
//! frames no root uses.
//!
//! The store must not be open anywhere else while this runs: `lock_store` takes the store's exclusive lock, which
//! `nodusfs serve` and `nodusfs mount` hold for their lifetime.
//!
//! Crash safety: live frames from partly dead segments are copied into new, higher-numbered segments, which are
//! synced (data, index and directory) before anything is deleted; then dead layer manifests are deleted, then dead
//! segments and objects. A crash at any point leaves every root readable: at worst a chunk is stored twice, or a dead
//! manifest or segment survives until the next run. Every copied frame is verified against its address first.

use crate::layer::LayerManifest;
use crate::segments::{scan_frames, write_index_map, HEADER_LEN, SEGMENT_MAX_BYTES};
use crate::{chunk, Addr, FsError, LayerId};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::File;
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::Path;

pub struct GcOptions {
    /// Heads to keep from each namespace's network history, newest first (the service serves reads from 16).
    pub keep_heads: usize,
    /// Further layers to keep.
    pub keep_layers: Vec<LayerId>,
    /// Report what would be reclaimed and change nothing.
    pub dry_run: bool,
}

#[derive(Debug, Default)]
pub struct GcReport {
    pub roots: usize,
    pub layers_kept: usize,
    pub layers_deleted: usize,
    pub live_chunks: usize,
    pub segments_kept: usize,
    pub segments_rewritten: usize,
    pub segments_deleted: usize,
    pub frames_dropped: usize,
    pub objects_deleted: usize,
    pub segment_bytes_before: u64,
    pub segment_bytes_after: u64,
}

/// Take the store's exclusive lock (`<root>/LOCK`) without waiting; fails if another process holds it.
pub fn lock_store(root: &Path) -> Result<File, FsError> {
    std::fs::create_dir_all(root)?;
    let f = std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(root.join("LOCK"))?;
    match f.try_lock() {
        Ok(()) => Ok(f),
        Err(std::fs::TryLockError::WouldBlock) => {
            Err(FsError::BadLayer(format!("store {} is in use by another process", root.display())))
        }
        Err(std::fs::TryLockError::Error(e)) => Err(e.into()),
    }
}

/// Take the store's exclusive lock, waiting for whoever holds it. For short commands many agents run at once.
pub fn lock_store_wait(root: &Path) -> Result<File, FsError> {
    std::fs::create_dir_all(root)?;
    let f = std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(root.join("LOCK"))?;
    f.lock()?;
    Ok(f)
}

/// A queue that runs wait in: `RETRY` for those trying again, `CHECK` for those testing what they would merge. Taken in
/// that order, and before the store's lock, never while holding it.
pub fn lock_queue(root: &Path, name: &str) -> Result<File, FsError> {
    let f = std::fs::OpenOptions::new().create(true).truncate(false).read(true).write(true).open(root.join(name))?;
    f.lock()?;
    Ok(f)
}

/// Keep `layer` (and every chunk it uses) through gc until it is unpinned. The layer must be in the store.
pub fn pin(root: &Path, layer: &LayerId) -> Result<(), FsError> {
    if !valid_id(&layer.0) || !root.join("layers").join(format!("{}.json", layer.0)).exists() {
        return Err(FsError::NotFound(format!("layer {} is not in {}", layer.0, root.display())));
    }
    std::fs::create_dir_all(root.join("pins"))?;
    let path = root.join("pins").join(&layer.0);
    std::fs::write(&path, b"")?;
    File::open(root.join("pins"))?.sync_all()?;
    Ok(())
}

/// Stop keeping `layer` through gc. Unpinning a layer that is not pinned does nothing.
pub fn unpin(root: &Path, layer: &LayerId) -> Result<(), FsError> {
    match std::fs::remove_file(root.join("pins").join(&layer.0)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e.into()),
        _ => Ok(()),
    }
}

fn valid_id(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

/// Every namespace head, every pinned layer (`<root>/pins/<id>`) and the last `keep_heads` heads of each namespace's
/// network history.
pub fn roots(root: &Path, keep_heads: usize) -> Result<BTreeSet<String>, FsError> {
    let mut out = BTreeSet::new();
    let read_dir = |p: &Path| -> Result<Vec<std::fs::DirEntry>, FsError> {
        match std::fs::read_dir(p) {
            Ok(it) => Ok(it.collect::<Result<_, _>>()?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
            Err(e) => Err(e.into()),
        }
    };
    for e in read_dir(&root.join("swarms"))? {
        if let Ok(s) = std::fs::read_to_string(e.path().join("head")) {
            let id = s.trim();
            if !id.is_empty() {
                out.insert(id.to_owned());
            }
        }
    }
    for e in read_dir(&root.join("pins"))? {
        let name = e.file_name().to_string_lossy().into_owned();
        if valid_id(&name) {
            out.insert(name);
        }
    }
    for e in read_dir(&root.join("net"))? {
        if e.path().extension().is_some_and(|x| x == "history") {
            let text = std::fs::read_to_string(e.path())?;
            let ids: Vec<&str> = text.lines().map(str::trim).filter(|l| !l.is_empty()).collect();
            out.extend(ids.iter().rev().take(keep_heads).map(|s| (*s).to_owned()));
        }
    }
    // The published head and the written-out tree of every swarm chain.
    for e in read_dir(&root.join("chains"))? {
        let chain: serde_json::Value = serde_json::from_slice(&std::fs::read(e.path())?).unwrap_or_default();
        out.extend(["head", "base"].iter().filter_map(|k| chain[*k].as_str().map(str::to_owned)));
    }
    // The base of every fork that still exists (`forks/` records layer and directory).
    for e in read_dir(&root.join("forks"))? {
        let record = std::fs::read_to_string(e.path())?;
        let mut lines = record.lines();
        if let (Some(layer), Some(dir)) = (lines.next(), lines.next()) {
            if Path::new(dir).join("fork.json").exists() {
                out.insert(layer.to_owned());
            }
        }
    }
    Ok(out)
}

/// Delete written-out trees (a rebuildable cache) that no kept layer stacks on.
fn prune_trees(root: &Path, keep: &BTreeSet<String>) -> Result<(), FsError> {
    let trees = root.join("trees");
    let Ok(entries) = std::fs::read_dir(&trees) else { return Ok(()) };
    let entries = entries.collect::<Result<Vec<_>, _>>()?;
    let kept = |name: &str| keep.iter().any(|id| name.starts_with(id.as_str()));
    let mut used: BTreeSet<String> = BTreeSet::new();
    for e in &entries {
        let name = e.file_name().to_string_lossy().into_owned();
        if name.ends_with(".lowers") && kept(&name) {
            let list = std::fs::read_to_string(e.path())?;
            used.extend(list.lines().filter_map(|l| Some(Path::new(l).file_name()?.to_string_lossy().into_owned())));
            used.insert(name);
        }
    }
    for e in entries {
        if !used.contains(e.file_name().to_string_lossy().as_ref()) {
            if e.file_type()?.is_dir() {
                std::fs::remove_dir_all(e.path())?;
            } else {
                std::fs::remove_file(e.path())?;
            }
        }
    }
    Ok(())
}

/// A segment to rewrite: its id and the live frames (address, offset, payload length) to copy.
type Rewrite = (u32, Vec<(Addr, u64, u32)>);

struct NewSegment {
    id: u32,
    file: File,
    offset: u64,
    frames: HashMap<Addr, (u64, u32)>,
}

pub fn gc(root: &Path, opts: &GcOptions) -> Result<GcReport, FsError> {
    let mut report = GcReport::default();
    let mut keep = roots(root, opts.keep_heads)?;
    keep.extend(opts.keep_layers.iter().map(|l| l.0.clone()));
    report.roots = keep.len();

    // Live chunks: every chunk of every root. A root that cannot be read stops the run before anything changes.
    let mut live: HashSet<Addr> = HashSet::new();
    for id in &keep {
        if !valid_id(id) {
            return Err(FsError::Corrupt(format!("root {id:?} is not a layer id")));
        }
        let bytes = std::fs::read(root.join("layers").join(format!("{id}.json")))
            .map_err(|e| FsError::Corrupt(format!("root layer {id}: {e}")))?;
        let m: LayerManifest = serde_json::from_slice(&bytes).map_err(|e| FsError::Corrupt(format!("root layer {id}: {e}")))?;
        for en in &m.entries {
            live.extend(en.chunks.iter().cloned());
        }
    }
    report.live_chunks = live.len();
    if !opts.dry_run {
        prune_trees(root, &keep)?;
    }

    // Plan the segments.
    let seg_dir = root.join("segments");
    let mut ids: Vec<u32> = Vec::new();
    if let Ok(it) = std::fs::read_dir(&seg_dir) {
        for e in it {
            let name = e?.file_name().to_string_lossy().into_owned();
            if let Some(id) = name.strip_prefix("seg-").and_then(|r| r.strip_suffix(".seg")).and_then(|r| r.parse().ok()) {
                ids.push(id);
            }
        }
    }
    ids.sort_unstable();
    let mut rewrite: Vec<Rewrite> = Vec::new();
    let mut delete_segs: Vec<u32> = Vec::new();
    let mut seen_live: HashSet<Addr> = HashSet::new();
    for &id in &ids {
        let path = seg_dir.join(format!("seg-{id}.seg"));
        report.segment_bytes_before += std::fs::metadata(&path)?.len();
        let (frames, _) = scan_frames(&path)?;
        let total = frames.len();
        // A chunk stored twice (left by an earlier interrupted run) is kept once.
        let keep_frames: Vec<(Addr, u64, u32)> = frames
            .into_iter()
            .filter(|(a, _)| live.contains(a) && seen_live.insert(a.clone()))
            .map(|(a, (off, len))| (a, off, len))
            .collect();
        report.frames_dropped += total - keep_frames.len();
        if keep_frames.len() == total {
            report.segments_kept += 1;
            report.segment_bytes_after += std::fs::metadata(&path)?.len();
        } else if keep_frames.is_empty() {
            delete_segs.push(id);
        } else {
            rewrite.push((id, keep_frames));
        }
    }
    // Every live chunk must be stored somewhere (a segment or a loose object) before anything is reclaimed.
    let objects_dir = root.join("objects");
    let object_path = |a: &str| objects_dir.join(&a[..2]).join(&a[2..]);
    if let Some(a) = live.iter().find(|a| !seen_live.contains(*a) && !object_path(a).exists()) {
        return Err(FsError::Corrupt(format!("live chunk {a} is not in the store; nothing was changed")));
    }
    report.segments_rewritten = rewrite.len();
    report.segments_deleted = delete_segs.len();

    let layers_dir = root.join("layers");
    let mut dead_layers: Vec<String> = Vec::new();
    if let Ok(it) = std::fs::read_dir(&layers_dir) {
        for e in it {
            let name = e?.file_name().to_string_lossy().into_owned();
            if let Some(id) = name.strip_suffix(".json") {
                if valid_id(id) && !keep.contains(id) {
                    dead_layers.push(id.to_owned());
                }
            }
        }
    }
    report.layers_deleted = dead_layers.len();
    report.layers_kept = keep.len();

    let mut dead_objects = Vec::new();
    if let Ok(shards) = std::fs::read_dir(&objects_dir) {
        for shard in shards {
            let shard = shard?;
            let a = shard.file_name().to_string_lossy().into_owned();
            if !shard.path().is_dir() {
                continue;
            }
            for f in std::fs::read_dir(shard.path())? {
                let f = f?;
                let addr = format!("{a}{}", f.file_name().to_string_lossy());
                if valid_id(&addr) && !live.contains(&addr) {
                    dead_objects.push(f.path());
                }
            }
        }
    }
    report.objects_deleted = dead_objects.len();
    if opts.dry_run {
        for (_, frames) in &rewrite {
            report.segment_bytes_after += frames.iter().map(|f| HEADER_LEN + f.2 as u64).sum::<u64>();
        }
        return Ok(report);
    }

    // 1. Copy live frames of partly dead segments into new segments above every existing id, verified, synced.
    let mut next_id = ids.last().map_or(0, |m| m + 1);
    let mut cur: Option<NewSegment> = None;
    let mut finished: Vec<NewSegment> = Vec::new();
    for (id, frames) in &rewrite {
        let src = File::open(seg_dir.join(format!("seg-{id}.seg")))?;
        for (addr, off, len) in frames {
            let mut raw = vec![0u8; HEADER_LEN as usize + *len as usize];
            src.read_exact_at(&mut raw, *off)?;
            let payload = &raw[HEADER_LEN as usize..];
            if chunk::addr_of(&chunk::decompress(payload)?) != *addr {
                return Err(FsError::Corrupt(format!("chunk {addr} in segment {id} does not match its address")));
            }
            if cur.as_ref().is_some_and(|s| s.offset >= SEGMENT_MAX_BYTES) {
                finished.push(cur.take().unwrap());
            }
            if cur.is_none() {
                let path = seg_dir.join(format!("seg-{next_id}.seg"));
                let file = std::fs::OpenOptions::new().create_new(true).append(true).open(&path)?;
                cur = Some(NewSegment { id: next_id, file, offset: 0, frames: HashMap::new() });
                next_id += 1;
            }
            let s = cur.as_mut().unwrap();
            s.file.write_all(&raw)?;
            s.frames.insert(addr.clone(), (s.offset, *len));
            s.offset += raw.len() as u64;
        }
    }
    finished.extend(cur);
    for s in &finished {
        s.file.sync_all()?;
        write_index_map(&seg_dir.join(format!("seg-{}.idx.json", s.id)), &s.frames)?;
        report.segment_bytes_after += s.offset;
    }
    if !finished.is_empty() {
        File::open(&seg_dir)?.sync_all()?;
    }
    // 2. Dead layers first, so no surviving manifest ever names a reclaimed chunk.
    for id in &dead_layers {
        for p in [format!("{id}.json"), format!("{id}.pack"), format!("{id}.idx.json")] {
            let dir = if p.ends_with(".json") && !p.ends_with(".idx.json") { &layers_dir } else { &root.join("pack") };
            match std::fs::remove_file(dir.join(&p)) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    // 3. Then the segments and loose objects nothing live needs.
    for id in rewrite.iter().map(|r| r.0).chain(delete_segs.iter().copied()) {
        for p in [format!("seg-{id}.seg"), format!("seg-{id}.idx.json")] {
            match std::fs::remove_file(seg_dir.join(p)) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    for p in dead_objects {
        std::fs::remove_file(p)?;
    }
    Ok(report)
}
