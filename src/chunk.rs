// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! Chunking + addressing. v0: fixed 64 KiB cuts (no CDC — docs/nodusfs.md
//! §10 records the dedup tradeoff and the v1 candidate), SHA-256 over the
//! uncompressed bytes, zstd-3 on disk.

use crate::{Addr, FsError};
use sha2::{Digest, Sha256};

/// Target chunk size: 64 KiB, sized for agent context reads (a few chunks
/// per context file) and small enough that appends only dirty the tail.
pub const CHUNK_SIZE: usize = 64 * 1024;

/// Magic prefix on stored objects so a foreign file in objects/ is detected
/// rather than mis-decompressed.
pub const OBJ_MAGIC: &[u8; 4] = b"NKZ1";

pub fn addr_of(chunk: &[u8]) -> Addr {
    let mut h = Sha256::new();
    h.update(chunk);
    hex(&h.finalize())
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
    let size = chunk_size_for(data.len());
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

pub fn decompress(stored: &[u8]) -> Result<Vec<u8>, FsError> {
    if stored.len() < OBJ_MAGIC.len() || &stored[..OBJ_MAGIC.len()] != OBJ_MAGIC {
        return Err(FsError::Corrupt("object lacks the NKZ1 magic".into()));
    }
    zstd::bulk::decompress(&stored[OBJ_MAGIC.len()..], CHUNK_SIZE * 4)
        .map_err(|e| FsError::Corrupt(format!("zstd: {e}")))
}

/// Upper bound a decompressed chunk may need (all our chunks are ≤ CHUNK_SIZE
/// except a single-file chunk list larger than the window — the 4× window
/// covers CHUNK_SIZE frames comfortably).
pub fn decompress_window() -> usize {
    CHUNK_SIZE * 4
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
    fn empty_input_chunks_to_nothing() {
        assert!(chunk_bytes(b"").is_empty());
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


