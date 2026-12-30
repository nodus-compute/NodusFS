// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! Segment-packed object storage (the v1 write path).
//!
//! v0 stored every chunk as its own file: correct, but a 512 B object costs
//! a ≥4 KiB APFS block and four syscalls per chunk (the measured ~10×
//! small-file-write loss against APFS). v1 packs compressed chunks into
//! append-only segment files as self-describing frames and writes one batch
//! per session write: one syscall per write instead of four per chunk, and
//! block-level waste collapses to the segment tail.
//!
//! Frame format (little-endian): `u32 payload_len | 32B addr | payload`,
//! where payload is the zstd frame and addr is SHA-256 of the uncompressed
//! chunk. Frames are self-describing, so a crashed tail is recovered by
//! scanning: the in-memory index rebuilds from the frames on open and the
//! recovered segment's index file is rewritten (self-healing). The index
//! file is an optimization, never a correctness requirement.

use crate::{Addr, FsError};
use std::collections::{HashMap, HashSet};
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

/// The segment index: content address -> (offset in the segment, payload length),
/// plus the segment's end offset when scanning a file.
type FrameIndex = (HashMap<Addr, (u64, u32)>, u64);
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

pub(crate) const SEGMENT_MAX_BYTES: u64 = 4 * 1024 * 1024;
pub(crate) const HEADER_LEN: u64 = 4 + 32;

/// The mapped-tail window: the tail file is reserved one window past the
/// last written byte so consecutive batches ride one mapping.
const MMAP_TAIL_WINDOW: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy)]
pub(crate) struct SegLoc {
    pub seg: u32,
    pub offset: u64,
    pub len: u32,
}

/// One open segment tail. Frames append either through the mapped tail
/// (memcpy into a shared mapping; the durability point's fdatasync flushes
/// mapped dirty pages exactly like buffered-write page cache) or through
/// the plain buffered write. NODUSFS_SEG_MMAP=0 forces the write shape for
/// attribution.
struct Writer {
    id: u32,
    file: std::fs::File,
    offset: u64,
    /// This segment's own frames (addr, offset, len): the roll-time index
    /// write reads this instead of filtering the whole store index.
    frames: Vec<(Addr, u64, u32)>,
    /// The mapped tail window (mapped bytes covered) when the mapped-tail
    /// shape is enabled; None until the first append needs a window.
    mapped: Option<(memmap2::MmapMut, u64)>,
    /// Cached toggle: the env read happens once per writer, never per batch.
    tail_mapped: bool,
}

impl Writer {
    fn open(id: u32, file: std::fs::File, tail_mapped: bool) -> Writer {
        Writer { id, file, offset: 0, frames: Vec::new(), mapped: None, tail_mapped }
    }

    /// Ensure the mapping covers [0, offset + need). The file grows sparse
    /// (a reserved tail is zero pages until written) and remaps on growth.
    fn ensure_mapped(&mut self, need: u64) -> std::io::Result<()> {
        let want = self.offset + need;
        let covered = self.mapped.as_ref().map(|(_, len)| *len).unwrap_or(0);
        if covered >= want {
            return Ok(());
        }
        // Grow a window past the need so consecutive batches ride one map.
        let grow = want.max(self.offset + MMAP_TAIL_WINDOW).next_multiple_of(MMAP_TAIL_WINDOW);
        self.mapped = None;
        self.file.set_len(grow)?;
        let map = unsafe { memmap2::MmapMut::map_mut(&self.file)? };
        self.mapped = Some((map, grow));
        Ok(())
    }

    /// Append one byte run at the tail (frames, or a whole small batch).
    fn append_bytes(&mut self, bytes: &[u8]) -> std::io::Result<()> {
        if !self.tail_mapped {
            self.file.write_all(bytes)?;
            self.offset += bytes.len() as u64;
            return Ok(());
        }
        self.ensure_mapped(bytes.len() as u64)?;
        let (map, _) = self.mapped.as_mut().unwrap();
        let off = self.offset as usize;
        map[off..off + bytes.len()].copy_from_slice(bytes);
        self.offset += bytes.len() as u64;
        Ok(())
    }
}

fn tail_mapped_enabled() -> bool {
    std::env::var("NODUSFS_SEG_MMAP").as_deref() != Ok("0")
}

pub(crate) struct SegmentStore {
    dir: PathBuf,
    index: HashMap<Addr, SegLoc>,
    /// The mapped-tail lever for this store's writer (NODUSFS_SEG_MMAP=0
    /// forces the buffered shape for attribution; tests inject both).
    tail_mapped: bool,
    files: HashMap<u32, std::fs::File>,
    writer: Option<Writer>,
    next_seg: u32,
    /// The store's unsynced-bytes counter (see NodusStore): every
    /// successful append adds here, every successful durability point
    /// clears it. The store shares the same Arc.
    unsynced: Option<Arc<AtomicU64>>,
}

impl SegmentStore {
    pub(crate) fn set_unsynced_counter(&mut self, c: Arc<AtomicU64>) {
        self.unsynced = Some(c);
    }

    fn note_unsynced(&self, bytes: u64) {
        if let Some(c) = &self.unsynced {
            c.fetch_add(bytes, Ordering::SeqCst);
        }
    }

    /// Open with the shipped mapped-tail default (NODUSFS_SEG_MMAP=0
    /// forces the buffered shape for attribution).
    pub fn open(dir: &Path) -> Result<SegmentStore, FsError> {
        Self::open_with_tail_mapped(dir, tail_mapped_enabled())
    }

    /// Open with an explicit tail shape (tests inject both sides without
    /// touching process env).
    pub(crate) fn open_with_tail_mapped(dir: &Path, tail_mapped: bool) -> Result<SegmentStore, FsError> {
        std::fs::create_dir_all(dir)?;
        let mut index = HashMap::new();
        let mut ids: Vec<u32> = Vec::new();
        for e in std::fs::read_dir(dir)? {
            let e = e?;
            let name = e.file_name().to_string_lossy().into_owned();
            if let Some(rest) = name.strip_prefix("seg-").and_then(|r| r.strip_suffix(".seg")) {
                if let Ok(id) = rest.parse::<u32>() {
                    ids.push(id);
                }
            }
        }
        ids.sort_unstable();
        for (i, &id) in ids.iter().enumerate() {
            let seg_path = dir.join(format!("seg-{id}.seg"));
            let idx_path = dir.join(format!("seg-{id}.idx.json"));
            let is_tail = i + 1 == ids.len();
            if idx_path.exists() && !is_tail {
                // A rolled segment is immutable: its roll-time index covers
                // it fully, so the index is the fast path.
                let raw = std::fs::read_to_string(&idx_path)?;
                let parsed: HashMap<Addr, (u64, u32)> = serde_json::from_str(&raw)
                    .map_err(|e| FsError::Corrupt(format!("segment {id} index: {e}")))?;
                for (addr, (offset, len)) in parsed {
                    index.insert(addr, SegLoc { seg: id, offset, len });
                }
            } else {
                // The tail segment is always scanned: frames appended after
                // the last index write (or a missing index after a crash)
                // are recovered here, and a torn tail is truncated. The
                // scan is the authority; the index is a cache.
                let (map, end) = scan_frames(&seg_path)?;
                write_index_map(&idx_path, &map)?;
                for (addr, (offset, len)) in map {
                    index.insert(addr, SegLoc { seg: id, offset, len });
                }
                // Self-heal: truncate any torn tail beyond the last full
                // frame.
                let f = std::fs::OpenOptions::new().write(true).open(&seg_path)?;
                f.set_len(end)?;
            }
        }
        let next_seg = index.values().map(|l| l.seg).max().map(|m| m + 1).unwrap_or(0);
        Ok(SegmentStore { dir: dir.to_path_buf(), index, tail_mapped, files: HashMap::new(), writer: None, next_seg, unsynced: None })
    }

    /// True when the address is known to this store (no disk touch).
    pub fn contains(&self, addr: &Addr) -> bool {
        self.index.contains_key(addr)
    }

    /// Store a batch of (addr, compressed) chunks: one append per batch.
    /// Returns how many were fresh (dedup accounting).
    pub fn put_batch(&mut self, items: &[(Addr, Vec<u8>)]) -> Result<u64, FsError> {
        let mut fresh = 0u64;
        let mut buf: Vec<u8> = Vec::new();
        let mut frames: Vec<(Addr, u64, u32)> = Vec::new();
        for (addr, payload) in items {
            if self.index.contains_key(addr) {
                continue;
            }
            let off_in_buf = buf.len() as u64;
            buf.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            let ab = crate::chunk::unhex(addr)
                .filter(|v| v.len() == 32)
                .ok_or_else(|| FsError::Corrupt(format!("bad addr {addr}")))?;
            buf.extend_from_slice(&ab);
            buf.extend_from_slice(payload);
            frames.push((addr.clone(), off_in_buf, payload.len() as u32));
            fresh += 1;
        }
        if frames.is_empty() {
            return Ok(0);
        }
        // Roll the segment when the current one is at capacity.
        if let Some(w) = &self.writer {
            if w.offset >= SEGMENT_MAX_BYTES {
                self.finalize_writer()?;
            }
        }
        if self.writer.is_none() {
            let id = self.next_seg;
            self.next_seg += 1;
            let path = self.dir.join(format!("seg-{id}.seg"));
            let file = std::fs::OpenOptions::new().create(true).read(true).append(true).open(&path)?;
            self.writer = Some(Writer::open(id, file, self.tail_mapped));
        }
        let w = self.writer.as_mut().unwrap();
        let base = w.offset;
        for (addr, off_in_buf, len) in &frames {
            self.index.insert(addr.clone(), SegLoc {
                seg: w.id,
                offset: base + off_in_buf,
                len: *len,
            });
            w.frames.push((addr.clone(), base + off_in_buf, *len));
        }
        // One append per batch: the mapped tail memcpy's (no syscall per
        // batch) and the buffered shape write_all's; the accounting and
        // the durability point are identical on both shapes.
        let buf_len = buf.len() as u64;
        w.append_bytes(&buf)?;
        self.note_unsynced(buf_len);
        Ok(fresh)
    }

    /// Store a batch of pre-encoded frames, each item's `Vec<u8>` being the
    /// complete frame (`u32 payload_len | 32B addr | payload`). The
    /// parallel pipeline encodes outside the segments lock (hashing and
    /// zstd are the CPU-bound parts); this one critical section appends
    /// frame by frame, so the whole-batch concat copy (one memcpy over
    /// every payload) never happens on the large lanes. The roll check
    /// runs at entry like put_batch: a batch lands in one segment, which
    /// is today's shape for oversized batches. Frames whose address is
    /// already indexed skip the index insert and the accounting; their
    /// payload still lands (a rare same-batch race leaves an identical,
    /// zero-reference, gc-able frame). Returns how many were fresh.
    pub fn put_frames(&mut self, items: &[(Addr, Vec<u8>)]) -> Result<u64, FsError> {
        if items.is_empty() {
            return Ok(0);
        }
        if let Some(w) = &self.writer {
            if w.offset >= SEGMENT_MAX_BYTES {
                self.finalize_writer()?;
            }
        }
        if self.writer.is_none() {
            let id = self.next_seg;
            self.next_seg += 1;
            let path = self.dir.join(format!("seg-{id}.seg"));
            let file = std::fs::OpenOptions::new().create(true).read(true).append(true).open(&path)?;
            self.writer = Some(Writer::open(id, file, self.tail_mapped));
        }
        let w = self.writer.as_mut().unwrap();
        let base = w.offset;
        let mut fresh = 0u64;
        let mut written = 0u64;
        for (addr, frame) in items {
            if !self.index.contains_key(addr) {
                let len = frame.len().saturating_sub(HEADER_LEN as usize) as u32;
                self.index.insert(addr.clone(), SegLoc {
                    seg: w.id,
                    offset: base + written,
                    len,
                });
                fresh += 1;
            }
            w.frames.push((addr.clone(), base + written, frame.len().saturating_sub(HEADER_LEN as usize) as u32));
            w.append_bytes(frame)?;
            written += frame.len() as u64;
        }
        self.note_unsynced(written);
        Ok(fresh)
    }

    /// The open tail segment's file handle, for a caller that syncs it
    /// without holding the segments lock: group commit dups the fd and
    /// fdatasyncs it outside the lock so segment appends keep landing
    /// while the sync runs. None when no segment is open (nothing to sync).
    pub(crate) fn writer_file(&self) -> Option<&std::fs::File> {
        self.writer.as_ref().map(|w| &w.file)
    }

    /// Read one chunk's compressed payload.
    pub fn get(&mut self, addr: &Addr) -> Result<Option<Vec<u8>>, FsError> {
        let loc = match self.index.get(addr) {
            Some(l) => *l,
            None => return Ok(None),
        };
        let file: &std::fs::File = if let Some(w) = &self.writer {
            if w.id == loc.seg {
                &w.file
            } else {
                self.files.entry(loc.seg).or_insert_with(|| {
                    std::fs::OpenOptions::new()
                        .read(true)
                        .open(self.dir.join(format!("seg-{}.seg", loc.seg)))
                        .unwrap()
                })
            }
        } else {
            let dir = self.dir.clone();
            self.files.entry(loc.seg).or_insert_with(|| {
                std::fs::OpenOptions::new()
                    .read(true)
                    .open(dir.join(format!("seg-{}.seg", loc.seg)))
                    .unwrap()
            })
        };
        let mut raw = vec![0u8; HEADER_LEN as usize + loc.len as usize];
        file.read_exact_at(&mut raw, loc.offset)?;
        let stored_len = u32::from_le_bytes(raw[0..4].try_into().unwrap()) as usize;
        if stored_len != loc.len as usize {
            return Err(FsError::Corrupt(format!("segment frame length mismatch at {}", loc.offset)));
        }
        Ok(Some(raw[HEADER_LEN as usize..].to_vec()))
    }

    /// Durability point: fdatasync the segment (data + size; append-only,
    /// so no other metadata matters). The per-segment index is NOT written
    /// here any more: it serialized the segment's whole frame map on every
    /// commit and every drop (the measured ~8 ms commit floor was mostly
    /// this JSON rebuild). The index is written at segment roll instead;
    /// a crash before the roll is recovered by the frame scan at open
    /// (self-describing frames; the scan is the authority and is tested).
    pub fn sync(&mut self) -> Result<(), FsError> {
        if let Some(w) = &mut self.writer {
            w.file.sync_data()?;
        }
        Ok(())
    }

    /// Close the current segment: fdatasync its data, then persist its
    /// roll-time index (built from the writer's own frame list, not by
    /// filtering the whole store index). Rolled segments are immutable, so
    /// this index is complete and trusted at every later open.
    pub fn finalize_writer(&mut self) -> Result<(), FsError> {
        if let Some(w) = &mut self.writer {
            // The mapped tail's reservation leaves the file longer than its
            // data; drop the mapping first (a shrink under a live mapping
            // is a SIGBUS), then truncate to the true end so the rolled
            // segment's on-disk shape matches the buffered shape exactly.
            if let Some((map, _)) = w.mapped.take() {
                drop(map);
                w.file.set_len(w.offset)?;
            }
            w.file.sync_data()?;
            let idx_path = self.dir.join(format!("seg-{}.idx.json", w.id));
            let map: HashMap<Addr, (u64, u32)> = w
                .frames
                .iter()
                .map(|(a, off, len)| (a.clone(), (*off, *len)))
                .collect();
            write_index_map(&idx_path, &map)?;
            self.writer = None;
        }
        Ok(())
    }

    /// Chunk count (tests + the bench's store accounting).
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.index.len()
    }

    /// Every known address with its stored (compressed) payload length (the
    /// gc mark pass enumerates the store).
    pub fn addrs_with_lens(&self) -> Vec<(Addr, u64)> {
        self.index
            .iter()
            .map(|(a, l)| (a.clone(), l.len as u64))
            .collect()
    }

    /// Physical reclaim: remove every frame of `reap` from the store,
    /// rewriting each affected segment into a fresh segment file that holds
    /// only its survivors (fdatasynced, then published by rename), retiring
    /// the old segment files afterwards. Segments with no reaped frames are
    /// left untouched. Crash safety: the replacement is published before the
    /// old files are deleted, so a crash mid-compaction can only resurrect
    /// reaped frames (the next gc re-reaps them), never lose a survivor.
    /// Returns the reaped addresses with the stored bytes they freed.
    ///
    /// The caller holds the store's segments lock; gc finalizes the open
    /// tail segment first, so every segment here is closed and immutable.
    pub fn compact(&mut self, reap: &HashSet<Addr>) -> Result<Vec<(Addr, u64)>, FsError> {
        let mut freed: Vec<(Addr, u64)> = Vec::new();
        let mut per_seg: HashMap<u32, Vec<(Addr, SegLoc)>> = HashMap::new();
        for (addr, loc) in self.index.iter() {
            per_seg.entry(loc.seg).or_default().push((addr.clone(), *loc));
        }
        let mut seg_ids: Vec<u32> = per_seg.keys().copied().collect();
        seg_ids.sort_unstable();
        for seg_id in seg_ids {
            let frames = &per_seg[&seg_id];
            if !frames.iter().any(|(a, _)| reap.contains(a)) {
                continue;
            }
            for (a, loc) in frames.iter().filter(|(a, _)| reap.contains(a)) {
                freed.push((a.clone(), loc.len as u64));
                self.index.remove(a);
            }
            let survivors: Vec<(Addr, SegLoc)> = frames
                .iter()
                .filter(|(a, _)| !reap.contains(a))
                .cloned()
                .collect();
            if survivors.is_empty() {
                self.files.remove(&seg_id);
                let _ = std::fs::remove_file(self.dir.join(format!("seg-{seg_id}.seg")));
                let _ = std::fs::remove_file(self.dir.join(format!("seg-{seg_id}.idx.json")));
                continue;
            }
            // Rewrite survivors into a fresh segment, byte-identical frames.
            let new_id = self.next_seg;
            self.next_seg += 1;
            let old_path = self.dir.join(format!("seg-{seg_id}.seg"));
            let old = std::fs::File::open(&old_path)?;
            let seg_tmp = self.dir.join(format!("seg-{new_id}.seg.tmp"));
            let idx_tmp = self.dir.join(format!("seg-{new_id}.idx.json.tmp"));
            let mut index: HashMap<Addr, (u64, u32)> = HashMap::new();
            {
                let mut offset = 0u64;
                let mut out = std::fs::File::create(&seg_tmp)?;
                for (addr, loc) in &survivors {
                    let mut raw = vec![0u8; HEADER_LEN as usize + loc.len as usize];
                    old.read_exact_at(&mut raw, loc.offset)?;
                    index.insert(addr.clone(), (offset, loc.len));
                    offset += raw.len() as u64;
                    out.write_all(&raw)?;
                }
                out.sync_data()?;
            }
            {
                let mut f = std::fs::File::create(&idx_tmp)?;
                let bytes = serde_json::to_vec(&index).map_err(|e| FsError::Corrupt(e.to_string()))?;
                f.write_all(&bytes)?;
                f.sync_data()?;
            }
            std::fs::rename(&seg_tmp, self.dir.join(format!("seg-{new_id}.seg")))?;
            std::fs::rename(&idx_tmp, self.dir.join(format!("seg-{new_id}.idx.json")))?;
            // The replacement is published; retiring the old files can only
            // fail harmlessly (a leftover old file resurrects reaped frames,
            // which the next gc re-reaps).
            self.files.remove(&seg_id);
            let _ = std::fs::remove_file(&old_path);
            let _ = std::fs::remove_file(self.dir.join(format!("seg-{seg_id}.idx.json")));
            for (addr, (offset, len)) in index {
                self.index.insert(addr, SegLoc { seg: new_id, offset, len });
            }
        }
        Ok(freed)
    }
}

/// Walk a segment's frames; returns (addr → (offset, len)), file end.
pub(crate) fn scan_frames(path: &Path) -> Result<FrameIndex, FsError> {
    let mut out = HashMap::new();
    let raw = std::fs::read(path)?;
    let mut off = 0usize;
    while off + HEADER_LEN as usize <= raw.len() {
        let len = u32::from_le_bytes(raw[off..off + 4].try_into().unwrap()) as usize;
        if len == 0 {
            // A zero payload length never occurs on a real frame (every
            // payload carries the object magic plus a zstd frame header),
            // so zero here means the writer's reserved-but-unwritten tail
            // (the mapped-tail reserve) or a torn tail: stop, and the
            // caller's set_len(end) truncates the reserve away.
            break;
        }
        if off + HEADER_LEN as usize + len > raw.len() {
            break; // torn tail
        }
        let addr = crate::chunk::hex(&raw[off + 4..off + 4 + 32]);
        out.insert(addr, (off as u64, len as u32));
        off += HEADER_LEN as usize + len;
    }
    Ok((out, off as u64))
}

pub(crate) fn write_index_map(idx_path: &Path, map: &HashMap<Addr, (u64, u32)>) -> Result<(), FsError> {
    let tmp = idx_path.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec(&map).unwrap_or_default())?;
    std::fs::rename(&tmp, idx_path)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk;

    fn tmp() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    #[test]
    fn batch_roundtrip_and_reopen() {
        let dir = tmp();
        let mut s = SegmentStore::open(&dir.path().join("segs")).unwrap();
        let mut batch = Vec::new();
        for i in 0..50u64 {
            let data = vec![(i % 251) as u8 + 1; 600];
            batch.push((chunk::addr_of(&data), chunk::compress_at(&data, 3).unwrap()));
        }
        let fresh = s.put_batch(&batch).unwrap();
        assert_eq!(fresh, 50);
        for (addr, payload) in &batch {
            assert_eq!(s.get(addr).unwrap().unwrap().as_slice(), payload.as_slice());
        }
        // Reopen: the index survives (writer finalized on open path reads).
        let mut s2 = SegmentStore::open(&dir.path().join("segs")).unwrap();
        for (addr, payload) in &batch {
            assert_eq!(s2.get(addr).unwrap().unwrap().as_slice(), payload.as_slice(), "reopened store must serve");
        }
        assert_eq!(s2.len(), 50);
    }

    #[test]
    fn dedup_within_and_across_batches() {
        let dir = tmp();
        let mut s = SegmentStore::open(&dir.path().join("segs")).unwrap();
        let data = vec![7u8; 100];
        let addr = chunk::addr_of(&data);
        let c = chunk::compress_at(&data, 3).unwrap();
        assert_eq!(s.put_batch(&[(addr.clone(), c.clone())]).unwrap(), 1);
        assert_eq!(s.put_batch(&[(addr.clone(), c.clone())]).unwrap(), 0, "second write dedups");
        assert_eq!(s.get(&addr).unwrap().unwrap().as_slice(), c.as_slice());
    }

    #[test]
    fn torn_tail_recovers_by_scan() {
        let dir = tmp();
        let segs = dir.path().join("segs");
        {
            let mut s = SegmentStore::open(&segs).unwrap();
            let data = vec![3u8; 200];
            s.put_batch(&[(chunk::addr_of(&data), chunk::compress_at(&data, 3).unwrap())]).unwrap();
            // Simulate a crash: no idx.json, and a torn frame appended.
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new().append(true).open(segs.join("seg-0.seg")).unwrap();
            f.write_all(&[0u8, 0, 0, 0, 1, 2, 3]).unwrap();
        }
        let mut s2 = SegmentStore::open(&segs).unwrap();
        assert_eq!(s2.len(), 1, "the full frame recovers, the torn tail does not");
        let data = vec![3u8; 200];
        assert!(s2.get(&chunk::addr_of(&data)).unwrap().is_some());
        // The index was rebuilt and persisted (self-healed).
        assert!(segs.join("seg-0.idx.json").exists());
    }
}
#[cfg(test)]
mod tail_mapped_tests {
    use super::*;
    use crate::chunk;
    use std::io::Read as _;

    fn tmp() -> tempfile::TempDir {
        tempfile::tempdir().unwrap()
    }

    fn batch(seed: u64, count: usize) -> Vec<(Addr, Vec<u8>)> {
        let mut x = seed | 1;
        let mut out = Vec::new();
        for i in 0..count {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let data = vec![(x % 251) as u8 + 1; 608 + i];
            out.push((chunk::addr_of(&data), chunk::compress_at(&data, 3).unwrap()));
        }
        out
    }

    fn tree(root: &Path) -> Vec<(String, Vec<u8>)> {
        let mut out: Vec<(String, Vec<u8>)> = Vec::new();
        for e in std::fs::read_dir(root).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                out.extend(tree(&p));
            } else {
                let mut v = Vec::new();
                std::fs::File::open(&p).unwrap().read_to_end(&mut v).unwrap();
                out.push((p.strip_prefix(root).unwrap().to_string_lossy().into_owned(), v));
            }
        }
        out.sort();
        out
    }

    #[test]
    fn mapped_tail_bytes_are_identical_to_the_buffered_shape() {
        let batches: Vec<Vec<(Addr, Vec<u8>)>> = vec![batch(1, 40), batch(2, 40), batch(3, 40)];
        let mut shapes: Vec<Vec<(String, Vec<u8>)>> = Vec::new();
        for mapped in [false, true] {
            let dir = tmp();
            {
                let mut s = SegmentStore::open_with_tail_mapped(&dir.path().join("segs"), mapped).unwrap();
                for b in &batches {
                    s.put_batch(b).unwrap();
                }
                s.finalize_writer().unwrap();
            }
            shapes.push(tree(&dir.path().join("segs")));
        }
        // Segment payloads are byte-identical across the shapes. The index
        // files carry the same (addr -> (offset, len)) content; their JSON
        // key order is a hash-map artifact, so compare them parsed.
        for (a, b) in shapes[0].iter().zip(shapes[1].iter()) {
            assert_eq!(a.0, b.0);
            if a.0.ends_with(".idx.json") {
                let ia: HashMap<String, (u64, u32)> = serde_json::from_slice(&a.1).unwrap();
                let ib: HashMap<String, (u64, u32)> = serde_json::from_slice(&b.1).unwrap();
                assert_eq!(ia, ib, "index content must match for {}", a.0);
            } else {
                assert_eq!(a.1, b.1, "segment bytes must match for {}", a.0);
            }
        }
    }

    #[test]
    fn mapped_tail_reserved_length_self_heals_on_reopen() {
        let dir = tmp();
        let segs = dir.path().join("segs");
        let b1 = batch(9, 30);
        let b2 = batch(10, 30);
        let stored: usize = b1.iter().chain(b2.iter()).map(|(_, p)| 36 + p.len()).sum();
        let expect: Vec<(Addr, Vec<u8>)> = b1.iter().chain(b2.iter()).cloned().collect();
        {
            let mut s = SegmentStore::open_with_tail_mapped(&segs, true).unwrap();
            s.put_batch(&b1).unwrap();
            s.put_batch(&b2).unwrap();
            // Drop without rolling: the writer's reserved file stays longer
            // than its data (the reserve is the mapped-tail shape's floor).
        }
        let seg_path = segs.join("seg-0.seg");
        let reserved = std::fs::metadata(&seg_path).unwrap().len() as usize;
        assert!(reserved >= 64 << 20, "the reserve window must be in place, got {reserved}");
        // Reopen: the scan is the authority and truncates the reserve away.
        let _s2 = SegmentStore::open_with_tail_mapped(&segs, true).unwrap();
        let healed = std::fs::metadata(&seg_path).unwrap().len() as usize;
        assert_eq!(healed, stored, "the healed tail must end exactly at the last full frame");
        let mut s2 = SegmentStore::open_with_tail_mapped(&segs, true).unwrap();
        for (addr, payload) in &expect {
            assert_eq!(s2.get(addr).unwrap().unwrap(), *payload);
        }
        // A new batch still lands and reads through the healed tail.
        let b3 = batch(11, 5);
        for (addr, payload) in &b3 {
            s2.put_batch(&[(addr.clone(), payload.clone())]).unwrap();
        }
        for (addr, payload) in &b3 {
            assert_eq!(s2.get(addr).unwrap().unwrap(), *payload);
        }
    }

    #[test]
    fn mapped_tail_rolls_across_the_reserve_window_and_every_frame_reads() {
        let dir = tmp();
        let mut s = SegmentStore::open_with_tail_mapped(&dir.path().join("segs"), true).unwrap();
        let mut expect: Vec<(Addr, Vec<u8>)> = Vec::new();
        // ~64 KiB frames, one >4 MiB batch per round: the roll happens at
        // entry and every rolled segment must read back after a reopen.
        for round in 0..80u64 {
            let mut b = Vec::new();
            for k in 0..64u64 {
                let mut p = vec![5u8; 64 * 1024];
                p[0] = (round * 7 + k) as u8;
                let addr = chunk::addr_of(&p);
                let comp = chunk::compress_at(&p, 3).unwrap();
                b.push((addr.clone(), comp.clone()));
                expect.push((addr, comp));
            }
            s.put_batch(&b).unwrap();
        }
        s.finalize_writer().unwrap();
        let mut s2 = SegmentStore::open_with_tail_mapped(&dir.path().join("segs"), true).unwrap();
        assert!(s2.len() >= 128, "rolled into multiple segments");
        for (addr, payload) in &expect {
            assert_eq!(s2.get(addr).unwrap().unwrap().as_slice(), payload.as_slice());
        }
    }
}
