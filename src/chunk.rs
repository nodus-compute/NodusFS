// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! Chunking + addressing. v0: fixed 64 KiB cuts (no CDC; docs/nodusfs.md
//! §10 records the dedup tradeoff and the v1 candidate), SHA-256 over the
//! uncompressed bytes, zstd-3 on disk.
//!
//! The loss-lane pass adds two measured levers here, both runtime toggles:
//! NODUSFS_HW_SHA (hardware SHA-256 through CommonCrypto on Apple Silicon,
//! byte-identical digests to the portable path, addresses agree by test)
//! and NODUSFS_LARGE_CHUNK_REGIME (files at or above 8 MiB cut at 1 MiB;
//! chunk boundaries are a write-time cut only, reads assemble whatever
//! chunk list a manifest carries, so stores written under the old rule
//! stay readable).

use crate::{Addr, FsError};
use sha2::{Digest, Sha256};

/// Target chunk size: 64 KiB, sized for agent context reads (a few chunks
/// per context file) and small enough that appends only dirty the tail.
pub const CHUNK_SIZE: usize = 64 * 1024;

/// The large-file chunk regime: files at or above this size cut at
/// REGIME_CHUNK_SIZE. Below the threshold the len/8 sub-chunk rule holds
/// (transcript/ledger shapes keep their dedup granularity).
pub const REGIME_THRESHOLD: usize = 8 * 1024 * 1024;
pub const REGIME_CHUNK_SIZE: usize = 1024 * 1024;

/// Magic prefix on stored objects so a foreign file in objects/ is detected
/// rather than mis-decompressed.
pub const OBJ_MAGIC: &[u8; 4] = b"NKZ1";

/// One segment frame's header: `u32 payload_len | 32B addr`.
pub const FRAME_HEADER_LEN: usize = 4 + 32;

/// The parallel pipeline's switch: NODUSFS_PAR_PIPELINE=0 forces the
/// sequential write path for attribution; any other value (or unset) runs
/// the parallel pipeline on batches above the store's thresholds.
pub fn par_pipeline_enabled() -> bool {
    std::env::var("NODUSFS_PAR_PIPELINE").as_deref() != Ok("0")
}

/// Build one complete segment frame: `u32 payload_len | 32B addr | payload`.
/// The parallel pipeline encodes these outside the segments lock; put_batch
/// assembles the same bytes inside it.
pub fn frame_bytes(addr: &Addr, payload: &[u8]) -> Result<Vec<u8>, FsError> {
    let ab = unhex(addr)
        .filter(|v| v.len() == 32)
        .ok_or_else(|| FsError::Corrupt(format!("bad addr {addr}")))?;
    let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&ab);
    frame.extend_from_slice(payload);
    Ok(frame)
}

/// Hardware SHA-256 on Apple Silicon (CommonCrypto dispatches the aarch64
/// SHA-2 crypto extensions; ~5x the portable sha2 path on this device and
/// byte-identical digests, unit-tested). NODUSFS_HW_SHA=0 forces the
/// portable path for attribution. Non-macOS targets always take the
/// portable path.
fn hw_sha_enabled() -> bool {
    #[cfg(target_os = "macos")]
    {
        std::env::var("NODUSFS_HW_SHA").as_deref() != Ok("0")
    }
    #[cfg(not(target_os = "macos"))]
    {
        false
    }
}

pub fn addr_of(chunk: &[u8]) -> Addr {
    hex(&digest_of(chunk))
}

/// The digest behind an address: hardware SHA-256 when
/// enabled (Apple Silicon crypto extensions; ~5x the portable path on this
/// device, byte-identical digests, unit-tested), the portable sha2 crate
/// otherwise. Callers that also need the raw bytes (the segment frame's
/// 32B addr field) take the digest directly and hex it once.
pub fn digest_of(chunk: &[u8]) -> [u8; 32] {
    if hw_sha_enabled() {
        #[cfg(target_os = "macos")]
        {
            return hw_sha256(chunk);
        }
        #[cfg(not(target_os = "macos"))]
        {
            unreachable!("hw_sha_enabled is false off macOS")
        }
    }
    let mut h = Sha256::new();
    h.update(chunk);
    h.finalize().into()
}

#[cfg(target_os = "macos")]
extern "C" {
    fn CC_SHA256(data: *const u8, len: u32, md: *mut u8) -> *mut u8;
}

#[cfg(target_os = "macos")]
fn hw_sha256(chunk: &[u8]) -> [u8; 32] {
    let mut md = [0u8; 32];
    // Chunks are at most 1 MiB, far under the u32 length bound.
    unsafe { CC_SHA256(chunk.as_ptr(), chunk.len() as u32, md.as_mut_ptr()) };
    md
}

/// The read lane's final-copy switch: the parallel ordered copy serves big
/// reads from the RAM tier without a serial memcpy floor.
/// NODUSFS_READ_PAR_COPY=0 restores the serial extend for attribution.
pub fn read_par_copy_enabled() -> bool {
    std::env::var("NODUSFS_READ_PAR_COPY").as_deref() != Ok("0")
}

/// The write-time cut for a byte stream of `len` bytes: the len/8
/// sub-chunk rule under 512 KiB (agent transcripts, context notes, ledger
/// rows), the 64 KiB ceiling over it, and the 1 MiB large-file regime at
/// or above 8 MiB (NODUSFS_LARGE_CHUNK_REGIME=0 restores the old rule for
/// attribution). Boundaries are a write-time cut: assemble concatenates
/// whatever chunk list the manifest carries, so files written under any
/// prior rule read back unchanged.
pub fn cut_size_for(len: usize) -> usize {
    regime_cut(len, std::env::var("NODUSFS_LARGE_CHUNK_REGIME").as_deref() != Ok("0"))
}

/// The cut rule with the toggle made explicit (the env glue reads it once
/// per call; tests hold the pure core).
pub(crate) fn regime_cut(len: usize, regime_on: bool) -> usize {
    if regime_on && len >= REGIME_THRESHOLD {
        return REGIME_CHUNK_SIZE;
    }
    chunk_size_for(len)
}

/// Table-driven hex: one lookup per nibble instead of a heap-allocating
/// `format!` per byte (the address path runs on every chunk write and read).
const HEX_DIGITS: &[u8; 16] = b"0123456789abcdef";

pub fn hex(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX_DIGITS[(b >> 4) as usize] as char);
        s.push(HEX_DIGITS[(b & 0x0f) as usize] as char);
    }
    s
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

/// Inverse of `hex` for the service shim's payload encoding.
pub fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let b = s.as_bytes();
    (0..b.len() / 2)
        .map(|i| match (hex_val(b[2 * i]), hex_val(b[2 * i + 1])) {
            (Some(hi), Some(lo)) => Some(hi << 4 | lo),
            _ => None,
        })
        .collect()
}

/// The chunk cut for a byte stream of `len` bytes. Files at or below
/// 512 KiB (agent transcripts, context notes, ledger rows — the shapes the
/// workload audit measured) are sub-chunked at len/8 so a changed tail does
/// not invalidate the whole file's content: the shared prefix dedups across
/// sessions. Larger files cut at the 64 KiB ceiling. Deterministic per
/// length (cut from byte 0).
pub fn chunk_size_for(len: usize) -> usize {
    (len / 8).clamp(512, CHUNK_SIZE)
}

/// Fixed-boundary split of a byte stream into chunks.
pub fn chunk_bytes(data: &[u8]) -> Vec<&[u8]> {
    if data.is_empty() {
        return Vec::new();
    }
    let size = cut_size_for(data.len());
    data.chunks(size.max(1)).collect()
}

pub fn compress_at(data: &[u8], level: i32) -> Result<Vec<u8>, FsError> {
    let mut out = Vec::with_capacity(OBJ_MAGIC.len() + data.len() / 2 + 16);
    out.extend_from_slice(OBJ_MAGIC);
    let frame = zstd::bulk::compress(data, level)
        .map_err(|e| FsError::Io(std::io::Error::other(e.to_string())))?;
    out.extend_from_slice(&frame);
    Ok(out)
}

pub fn compress(data: &[u8]) -> Result<Vec<u8>, FsError> {
    compress_at(data, 3)
}

/// Upper bound a decompressed chunk may need. Exact when the zstd frame
/// carries its content size (every frame this crate writes does); the
/// fallback window covers legacy or foreign frames whose size is unknown.
pub fn decompress_window() -> usize {
    CHUNK_SIZE * 4
}

/// A sane ceiling on a frame's declared content size: our chunks are at
/// most 1 MiB (large-file regime) and v0's were at most 64 KiB; a frame
/// claiming more is corrupt (or foreign), and we fall back to the legacy
/// window rather than trusting a huge allocation.
const FRAME_SIZE_CAP: usize = 16 * 1024 * 1024;

pub fn decompress(stored: &[u8]) -> Result<Vec<u8>, FsError> {
    if stored.len() < OBJ_MAGIC.len() || &stored[..OBJ_MAGIC.len()] != OBJ_MAGIC {
        return Err(FsError::Corrupt("object lacks the NKZ1 magic".into()));
    }
    let body = &stored[OBJ_MAGIC.len()..];
    let window = match zstd::zstd_safe::get_frame_content_size(body) {
        Ok(Some(n)) if n > 0 && n <= FRAME_SIZE_CAP as u64 => n as usize,
        _ => decompress_window(),
    };
    zstd::bulk::decompress(body, window)
        .map_err(|e| FsError::Corrupt(format!("zstd: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunking_cuts_on_boundaries_and_addrs_dedup() {
        // Large file (over the 512 KiB sub-chunk regime): the 64 KiB cut.
        let data = vec![7u8; CHUNK_SIZE * 9 + 11];
        let chunks = chunk_bytes(&data);
        assert_eq!(chunks[0].len(), CHUNK_SIZE);
        assert_eq!(chunks.last().unwrap().len(), 11);
        assert_eq!(addr_of(chunks[0]), addr_of(&vec![7u8; CHUNK_SIZE]));
        // Small file (2 KiB transcript shape): sub-chunks at len/8, so the
        // shared prefix of two near-identical bodies dedups.
        let a = body_of(2048, 1);
        let mut b = a.clone();
        b[2047] ^= 0xff;
        let ca = chunk_bytes(&a);
        let cb = chunk_bytes(&b);
        assert_eq!(ca.len(), cb.len());
        let shared = ca.iter().zip(cb.iter()).filter(|(x, y)| x == y).count();
        assert!(shared >= ca.len() - 1, "all but the divergent chunk dedup");
    }

    fn body_of(len: usize, seed: u64) -> Vec<u8> {
        let mut x = seed | 1;
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x % 251) as u8 + 1
            })
            .collect()
    }

    #[test]
    fn compression_roundtrip_keeps_magic() {
        let data = b"hello agent world".repeat(100);
        let stored = compress(&data).unwrap();
        assert_eq!(&stored[..4], OBJ_MAGIC);
        assert!(stored.len() < data.len());
        assert_eq!(decompress(&stored).unwrap(), data);
    }

    #[test]
    fn hardware_sha_agrees_with_the_portable_path() {
        // The addresses the hw path mints must be the addresses the
        // portable path mints, byte for byte, or content addressing
        // diverges between the two shapes. CommonCrypto dispatches the
        // aarch64 SHA-2 crypto extensions; this holds them to the sha2
        // crate's output across the shapes the store actually cuts.
        for len in [0usize, 1, 511, 512, 513, 64 * 1024, 64 * 1024 + 7, 1024 * 1024] {
            let data: Vec<u8> = (0..len).map(|i| ((i * 31 + 7) % 251) as u8 + 1).collect();
            let mut h = Sha256::new();
            h.update(&data);
            assert_eq!(addr_of(&data), hex(&h.finalize()), "length {len}");
        }
    }

    #[test]
    fn empty_input_chunks_to_nothing() {
        assert!(chunk_bytes(b"").is_empty());
    }
}

#[cfg(test)]
mod regime_tests {
    use super::*;

    #[test]
    fn the_large_file_regime_cuts_at_1_mib_above_8_mib() {
        assert_eq!(regime_cut(9 * 1024 * 1024, true), REGIME_CHUNK_SIZE);
        assert_eq!(regime_cut(REGIME_THRESHOLD, true), REGIME_CHUNK_SIZE);
        assert_eq!(regime_cut(REGIME_THRESHOLD - 1, true), CHUNK_SIZE);
        assert_eq!(regime_cut(2 * 1024 * 1024, true), CHUNK_SIZE);
        // Off (the attribution toggle): the old rule everywhere.
        assert_eq!(regime_cut(9 * 1024 * 1024, false), CHUNK_SIZE);
        // The transcript/ledger shapes are untouched by the regime.
        assert_eq!(regime_cut(2048, true), 512);
        assert_eq!(regime_cut(6144, true), 768);
        // 9 MiB cut at 1 MiB: nine full chunks.
        let data = vec![3u8; 9 * 1024 * 1024];
        let chunks = chunk_bytes(&data);
        assert_eq!(chunks.len(), 9);
        assert_eq!(chunks[0].len(), REGIME_CHUNK_SIZE);
    }

    #[test]
    fn a_1_mib_chunk_decompresses_through_its_frame_content_size() {
        let data: Vec<u8> = (0..REGIME_CHUNK_SIZE).map(|i| ((i * 17 + 3) % 251) as u8 + 1).collect();
        let stored = compress(&data).unwrap();
        assert_eq!(decompress(&stored).unwrap(), data);
    }
}

#[cfg(test)]
mod size_tests {
    use super::*;

    #[test]
    fn chunk_size_rule_is_len_over_eight() {
        assert_eq!(chunk_size_for(6144), 768);
        assert_eq!(chunk_size_for(2048), 512);
        assert_eq!(chunk_size_for(1024 * 1024), CHUNK_SIZE);
        assert_eq!(chunk_bytes(&vec![9u8; 6144]).len(), 8);
    }
}


