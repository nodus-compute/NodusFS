// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

#![forbid(unsafe_code)]

//! Self-indexed Hot-Slab immutable sleep pack (`<sha256>.pack`) and monotonic
//! lease-fenced head registry.
//!
//! Binary layout of `<sha256>.pack`:
//! - `[0 .. 64)`: fixed 64-byte header with `MAGIC` (`NDFSPK01`), version,
//!   flags, `hot_slab_end`, `hot_slab_uncompressed_len`,
//!   `manifest_uncompressed_len`, `dict_uncompressed_len`, and raw 32-byte
//!   uncompressed `hot_slab_sha256`.
//! - `[64 .. hot_slab_end)`: LZ4-compressed Hot-Slab containing the JSON
//!   `PackManifest`, optional `zstd` dictionary bytes, and concatenated hot
//!   4 KiB non-zero block payloads.
//! - `[hot_slab_end .. chunk_index_offset)`: `zstd` level-1 compressed cold
//!   chunks (`64 KiB` to `1 MiB` uncompressed blocks).
//! - `[chunk_index_offset .. total_len - 64)`: binary cold chunk index
//!   recording `(offset, compressed_len, uncompressed_len, sha256)` for every
//!   cold chunk.
//! - `[total_len - 64 .. total_len)`: fixed 64-byte trailing footer repeating
//!   `MAGIC`, `hot_slab_end`, `hot_slab_uncompressed_len`,
//!   `chunk_index_offset`, and `hot_slab_sha256`.

use crate::{chunk, FsError};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

pub const MAGIC: &[u8; 8] = b"NDFSPK01";
pub const PACK_VERSION: u16 = 1;
pub const HEADER_LEN: usize = 64;
pub const FOOTER_LEN: usize = 64;
pub const PAGE_SIZE: usize = 4096;

pub const MIN_HOT_SLAB_BUDGET_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_HOT_SLAB_BUDGET_BYTES: usize = 32 * 1024 * 1024;
pub const MAX_HOT_SLAB_BUDGET_BYTES: usize = 64 * 1024 * 1024;

pub const MIN_COLD_CHUNK_BYTES: usize = 64 * 1024;
pub const DEFAULT_COLD_CHUNK_BYTES: usize = 256 * 1024;
pub const MAX_COLD_CHUNK_BYTES: usize = 1024 * 1024;
pub const SMALL_HOT_FILE_MAX_BYTES: usize = 64 * 1024;

const FLAG_HAS_DICT: u16 = 0x0001;
const FLAG_IS_FOOTER: u16 = 0x8000;
const COLD_RECORD_LEN: usize = 48;
const MAX_HOT_SLAB_DECOMPRESS_CAP: usize = 128 * 1024 * 1024;
const MAX_COLD_CHUNK_DECOMPRESS_CAP: usize = 4 * 1024 * 1024;

// ---- Pure-Rust safe LZ4 raw block codec ------------------------------------

const LZ4_MIN_MATCH: usize = 4;
const LZ4_LAST_LITERALS: usize = 5;
const LZ4_MF_LIMIT: usize = 12;
const LZ4_MAX_DISTANCE: usize = 65_535;
const LZ4_HASH_LOG: usize = 14;
const LZ4_HASH_SIZE: usize = 1 << LZ4_HASH_LOG;

#[inline]
fn lz4_hash4(data: &[u8], pos: usize) -> usize {
    let b = [data[pos], data[pos + 1], data[pos + 2], data[pos + 3]];
    let v = u32::from_le_bytes(b);
    ((v.wrapping_mul(2_654_435_761)) >> (32 - LZ4_HASH_LOG)) as usize
}

#[inline]
fn emit_varint(out: &mut Vec<u8>, mut rem: usize) {
    while rem >= 255 {
        out.push(255);
        rem -= 255;
    }
    out.push(rem as u8);
}

#[inline]
fn common_prefix_len(a: &[u8], b: &[u8]) -> usize {
    let n = a.len().min(b.len());
    let mut i = 0usize;
    while i + 8 <= n {
        let mut xa = [0u8; 8];
        let mut xb = [0u8; 8];
        xa.copy_from_slice(&a[i..i + 8]);
        xb.copy_from_slice(&b[i..i + 8]);
        let va = u64::from_le_bytes(xa);
        let vb = u64::from_le_bytes(xb);
        if va != vb {
            return i + ((va ^ vb).trailing_zeros() as usize / 8);
        }
        i += 8;
    }
    while i < n && a[i] == b[i] {
        i += 1;
    }
    i
}

/// Compress `input` into a standard LZ4 raw block without unsafe code.
pub fn lz4_compress(input: &[u8]) -> Vec<u8> {
    if input.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(input.len() / 2 + 32);
    if input.len() < LZ4_MF_LIMIT {
        emit_final_literals(&mut out, input);
        return out;
    }

    let mut table = [0u32; LZ4_HASH_SIZE];
    let mut seen = [false; LZ4_HASH_SIZE];
    let mut anchor = 0usize;
    let mut ip = 0usize;
    let match_limit = input.len() - LZ4_LAST_LITERALS;
    let search_limit = input.len() - LZ4_MF_LIMIT;

    while ip <= search_limit {
        let mut match_pos = None;
        let mut miss_step = 1usize;
        let mut misses = 0usize;
        while ip <= search_limit {
            let h = lz4_hash4(input, ip);
            let cand = table[h] as usize;
            let had = seen[h];
            table[h] = ip as u32;
            seen[h] = true;
            if had
                && ip > cand
                && ip - cand <= LZ4_MAX_DISTANCE
                && input[cand..cand + 4] == input[ip..ip + 4]
            {
                match_pos = Some(cand);
                break;
            }
            ip += miss_step;
            misses += 1;
            miss_step = 1 + (misses >> 5);
        }

        let Some(mut cand) = match_pos else {
            break;
        };

        // Extend match backward into uncommitted literals when identical.
        while ip > anchor && cand > 0 && input[ip - 1] == input[cand - 1] {
            ip -= 1;
            cand -= 1;
        }

        let lit_len = ip - anchor;
        let offset = ip - cand;
        let extra = common_prefix_len(&input[cand + LZ4_MIN_MATCH..match_limit], &input[ip + LZ4_MIN_MATCH..match_limit]);
        let match_len = LZ4_MIN_MATCH + extra;
        let match_code = match_len - LZ4_MIN_MATCH;

        let lit_token = lit_len.min(15) as u8;
        let match_token = match_code.min(15) as u8;
        out.push((lit_token << 4) | match_token);
        if lit_len >= 15 {
            emit_varint(&mut out, lit_len - 15);
        }
        out.extend_from_slice(&input[anchor..ip]);
        out.extend_from_slice(&(offset as u16).to_le_bytes());
        if match_code >= 15 {
            emit_varint(&mut out, match_code - 15);
        }

        ip += match_len;
        anchor = ip;
        if ip <= search_limit {
            let h_prev = lz4_hash4(input, ip.saturating_sub(2));
            table[h_prev] = ip.saturating_sub(2) as u32;
            seen[h_prev] = true;
        }
    }

    emit_final_literals(&mut out, &input[anchor..]);
    out
}

fn emit_final_literals(out: &mut Vec<u8>, lits: &[u8]) {
    let lit_len = lits.len();
    let lit_token = lit_len.min(15) as u8;
    out.push(lit_token << 4);
    if lit_len >= 15 {
        emit_varint(out, lit_len - 15);
    }
    out.extend_from_slice(lits);
}

/// Decompress a standard LZ4 raw block into exactly `uncompressed_len` bytes.
pub fn lz4_decompress(compressed: &[u8], uncompressed_len: usize) -> Result<Vec<u8>, FsError> {
    if uncompressed_len == 0 {
        if compressed.is_empty() {
            return Ok(Vec::new());
        }
        return Err(FsError::Corrupt("non-empty lz4 block for zero uncompressed length".into()));
    }
    if uncompressed_len > MAX_HOT_SLAB_DECOMPRESS_CAP {
        return Err(FsError::Corrupt(format!(
            "lz4 uncompressed length {uncompressed_len} exceeds safety cap"
        )));
    }
    if compressed.is_empty() {
        return Err(FsError::Corrupt("empty lz4 stream for non-zero output".into()));
    }

    let mut out = Vec::with_capacity(uncompressed_len);
    let mut pos = 0usize;

    while pos < compressed.len() {
        let token = compressed[pos];
        pos += 1;

        let mut lit_len = (token >> 4) as usize;
        if lit_len == 15 {
            loop {
                if pos >= compressed.len() {
                    return Err(FsError::Corrupt("truncated lz4 literal length".into()));
                }
                let b = compressed[pos] as usize;
                pos += 1;
                lit_len = lit_len
                    .checked_add(b)
                    .ok_or_else(|| FsError::Corrupt("lz4 literal length overflow".into()))?;
                if b < 255 {
                    break;
                }
            }
        }

        let lit_end = pos
            .checked_add(lit_len)
            .ok_or_else(|| FsError::Corrupt("lz4 literal slice overflow".into()))?;
        if lit_end > compressed.len() {
            return Err(FsError::Corrupt("truncated lz4 literals".into()));
        }
        if out.len() + lit_len > uncompressed_len {
            return Err(FsError::Corrupt("lz4 literals exceed expected output size".into()));
        }
        out.extend_from_slice(&compressed[pos..lit_end]);
        pos = lit_end;

        if pos == compressed.len() {
            break;
        }

        if pos + 2 > compressed.len() {
            return Err(FsError::Corrupt("truncated lz4 match offset".into()));
        }
        let offset = u16::from_le_bytes([compressed[pos], compressed[pos + 1]]) as usize;
        pos += 2;
        if offset == 0 || offset > out.len() {
            return Err(FsError::Corrupt(format!("invalid lz4 match offset {offset}")));
        }

        let mut match_len = ((token & 0x0f) as usize) + LZ4_MIN_MATCH;
        if (token & 0x0f) == 15 {
            loop {
                if pos >= compressed.len() {
                    return Err(FsError::Corrupt("truncated lz4 match length".into()));
                }
                let b = compressed[pos] as usize;
                pos += 1;
                match_len = match_len
                    .checked_add(b)
                    .ok_or_else(|| FsError::Corrupt("lz4 match length overflow".into()))?;
                if b < 255 {
                    break;
                }
            }
        }

        if out.len() + match_len > uncompressed_len {
            return Err(FsError::Corrupt("lz4 match exceeds expected output size".into()));
        }

        let start = out.len() - offset;
        if offset == 1 {
            let b = out[start];
            out.resize(out.len() + match_len, b);
        } else if offset >= match_len {
            out.extend_from_within(start..start + match_len);
        } else {
            let mut rem = match_len;
            let mut copy_from = start;
            while rem > 0 {
                let avail = out.len() - copy_from;
                let step = rem.min(avail);
                out.extend_from_within(copy_from..copy_from + step);
                copy_from += step;
                rem -= step;
            }
        }
    }

    if out.len() != uncompressed_len {
        return Err(FsError::Corrupt(format!(
            "lz4 output length {} does not match expected {uncompressed_len}",
            out.len()
        )));
    }
    Ok(out)
}

// ---- SIMD-friendly 4 KiB zero-page scanner & bitmap ------------------------

/// Scan a slice (up to 4 KiB) using 64-bit word chunks so auto-vectorization
/// reduces zero detection to wide SIMD OR instructions.
#[inline]
pub fn is_zero_block_4k(block: &[u8]) -> bool {
    if block.is_empty() {
        return false;
    }
    let (chunks, rem) = block.as_chunks::<64>();
    for c in chunks {
        let mut local = 0u64;
        for w in c.as_chunks::<8>().0 {
            local |= u64::from_ne_bytes(*w);
        }
        if local != 0 {
            return false;
        }
    }
    let (words, tail) = rem.as_chunks::<8>();
    for w in words {
        if u64::from_ne_bytes(*w) != 0 {
            return false;
        }
    }
    for &b in tail {
        if b != 0 {
            return false;
        }
    }
    true
}

/// Compact bitset over logical 4 KiB blocks in a sleep pack.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ZeroPageBitmap {
    pub total_blocks: usize,
    pub zero_blocks: usize,
    /// Little-endian bitset bytes (`bit i == 1` means block `i` is all-zero).
    pub bits: Vec<u8>,
}

impl ZeroPageBitmap {
    pub fn with_capacity(total_blocks: usize) -> Self {
        ZeroPageBitmap {
            total_blocks: 0,
            zero_blocks: 0,
            bits: Vec::with_capacity(total_blocks.div_ceil(8)),
        }
    }

    pub fn push(&mut self, is_zero: bool) -> usize {
        let idx = self.total_blocks;
        let byte_idx = idx / 8;
        if byte_idx >= self.bits.len() {
            self.bits.push(0);
        }
        if is_zero {
            self.bits[byte_idx] |= 1u8 << (idx % 8);
            self.zero_blocks += 1;
        }
        self.total_blocks += 1;
        idx
    }

    #[inline]
    pub fn is_zero(&self, block_idx: usize) -> bool {
        if block_idx >= self.total_blocks {
            return false;
        }
        let byte_idx = block_idx / 8;
        byte_idx < self.bits.len() && (self.bits[byte_idx] & (1u8 << (block_idx % 8))) != 0
    }
}

// ---- Configuration & Input Types -------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HotSlabConfig {
    pub hot_slab_budget_bytes: usize,
    pub cold_chunk_target_bytes: usize,
    pub small_hot_file_max_bytes: usize,
    /// Allow budgets below 16 MiB in specialized unit tests while clamping by default.
    pub allow_test_budget_override: bool,
    pub zstd_dictionary: Option<Vec<u8>>,
}

impl Default for HotSlabConfig {
    fn default() -> Self {
        HotSlabConfig {
            hot_slab_budget_bytes: DEFAULT_HOT_SLAB_BUDGET_BYTES,
            cold_chunk_target_bytes: DEFAULT_COLD_CHUNK_BYTES,
            small_hot_file_max_bytes: SMALL_HOT_FILE_MAX_BYTES,
            allow_test_budget_override: false,
            zstd_dictionary: None,
        }
    }
}

impl HotSlabConfig {
    pub fn new(hot_slab_budget_bytes: usize) -> Self {
        HotSlabConfig {
            hot_slab_budget_bytes: hot_slab_budget_bytes
                .clamp(MIN_HOT_SLAB_BUDGET_BYTES, MAX_HOT_SLAB_BUDGET_BYTES),
            ..Self::default()
        }
    }

    pub fn effective_budget(&self) -> usize {
        if self.allow_test_budget_override {
            self.hot_slab_budget_bytes.min(MAX_HOT_SLAB_BUDGET_BYTES)
        } else {
            self.hot_slab_budget_bytes
                .clamp(MIN_HOT_SLAB_BUDGET_BYTES, MAX_HOT_SLAB_BUDGET_BYTES)
        }
    }

    pub fn effective_cold_chunk_bytes(&self) -> usize {
        self.cold_chunk_target_bytes
            .clamp(MIN_COLD_CHUNK_BYTES, MAX_COLD_CHUNK_BYTES)
    }
}

#[derive(Debug, Clone)]
pub struct PackEntryInput {
    pub path: String,
    pub data: Vec<u8>,
    pub explicit_hot: bool,
    pub executable: bool,
}

#[derive(Debug, Clone)]
pub struct PackPageInput {
    pub page_idx: u64,
    pub data: [u8; PAGE_SIZE],
    pub explicit_hot: bool,
}

// ---- Manifest & Binary Metadata --------------------------------------------

/// Contiguous block placement span across 4 KiB zero bitmap, Hot-Slab, or cold chunks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum BlockPlacement {
    /// Contiguous all-zero blocks reconstructed in O(1) from `zero_page_bitmap`.
    Zero { bitmap_idx: usize, len: u32 },
    /// Contiguous slice inside the uncompressed Hot-Slab payload region.
    Hot { payload_offset: u32, len: u32 },
    /// Contiguous slice inside a compressed cold chunk at `inner_offset`.
    Cold { chunk_idx: u32, inner_offset: u32, len: u32 },
}

fn push_coalesced_block(blocks: &mut Vec<BlockPlacement>, next: BlockPlacement) {
    if let Some(last) = blocks.last_mut() {
        match (last, &next) {
            (
                BlockPlacement::Zero {
                    bitmap_idx: prev_idx,
                    len: prev_len,
                },
                BlockPlacement::Zero {
                    bitmap_idx: next_idx,
                    len: next_len,
                },
            ) if (*prev_len as usize).is_multiple_of(PAGE_SIZE)
                && *prev_idx + (*prev_len as usize / PAGE_SIZE) == *next_idx =>
            {
                *prev_len += *next_len;
                return;
            }
            (
                BlockPlacement::Hot {
                    payload_offset: prev_off,
                    len: prev_len,
                },
                BlockPlacement::Hot {
                    payload_offset: next_off,
                    len: next_len,
                },
            ) if *prev_off + *prev_len == *next_off => {
                *prev_len += *next_len;
                return;
            }
            (
                BlockPlacement::Cold {
                    chunk_idx: prev_c,
                    inner_offset: prev_in,
                    len: prev_len,
                },
                BlockPlacement::Cold {
                    chunk_idx: next_c,
                    inner_offset: next_in,
                    len: next_len,
                },
            ) if *prev_c == *next_c && *prev_in + *prev_len == *next_in => {
                *prev_len += *next_len;
                return;
            }
            _ => {}
        }
    }
    blocks.push(next);
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackEntryMeta {
    pub path: String,
    pub size: u64,
    pub executable: bool,
    pub is_fully_hot_or_zero: bool,
    pub sha256: String,
    pub blocks: Vec<BlockPlacement>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackPageMeta {
    pub page_idx: u64,
    #[serde(default = "default_page_count")]
    pub count: u32,
    pub placement: BlockPlacement,
}

fn default_page_count() -> u32 {
    1
}

fn push_coalesced_page(pages: &mut Vec<PackPageMeta>, page_idx: u64, placement: BlockPlacement) {
    if let Some(last) = pages.last_mut() {
        if last.page_idx + last.count as u64 == page_idx {
            match (&mut last.placement, &placement) {
                (
                    BlockPlacement::Zero {
                        bitmap_idx: prev_idx,
                        len: prev_len,
                    },
                    BlockPlacement::Zero {
                        bitmap_idx: next_idx,
                        len: next_len,
                    },
                ) if *prev_idx + last.count as usize == *next_idx => {
                    *prev_len += *next_len;
                    last.count += 1;
                    return;
                }
                (
                    BlockPlacement::Hot {
                        payload_offset: prev_off,
                        len: prev_len,
                    },
                    BlockPlacement::Hot {
                        payload_offset: next_off,
                        len: next_len,
                    },
                ) if *prev_off + *prev_len == *next_off => {
                    *prev_len += *next_len;
                    last.count += 1;
                    return;
                }
                (
                    BlockPlacement::Cold {
                        chunk_idx: prev_c,
                        inner_offset: prev_in,
                        len: prev_len,
                    },
                    BlockPlacement::Cold {
                        chunk_idx: next_c,
                        inner_offset: next_in,
                        len: next_len,
                    },
                ) if *prev_c == *next_c && *prev_in + *prev_len == *next_in => {
                    *prev_len += *next_len;
                    last.count += 1;
                    return;
                }
                _ => {}
            }
        }
    }
    pages.push(PackPageMeta {
        page_idx,
        count: 1,
        placement,
    });
}

/// Relative cold-chunk metadata stored inside `PackManifest` in the Hot-Slab.
/// Adding `header.hot_slab_end` to `rel_offset` gives the exact file offset.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManifestColdChunk {
    pub rel_offset: u64,
    pub compressed_len: u32,
    pub uncompressed_len: u32,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PackManifest {
    pub version: u16,
    pub logical_bytes: u64,
    pub zero_stripped_bytes: u64,
    pub hot_payload_bytes: u64,
    pub cold_payload_bytes: u64,
    pub zero_page_bitmap: ZeroPageBitmap,
    pub entries: Vec<PackEntryMeta>,
    pub pages: Vec<PackPageMeta>,
    pub cold_chunks: Vec<ManifestColdChunk>,
}

impl PackManifest {
    pub fn lookup_entry(&self, path: &str) -> Option<&PackEntryMeta> {
        self.entries
            .binary_search_by(|e| e.path.as_str().cmp(path))
            .ok()
            .map(|i| &self.entries[i])
    }

    pub fn lookup_page_placement(&self, page_idx: u64) -> Option<BlockPlacement> {
        let pos = self.pages.partition_point(|p| p.page_idx <= page_idx);
        if pos == 0 {
            return None;
        }
        let run = &self.pages[pos - 1];
        let delta = page_idx.checked_sub(run.page_idx)?;
        if delta >= run.count as u64 {
            return None;
        }
        let d = delta as u32;
        Some(match run.placement {
            BlockPlacement::Zero { bitmap_idx, .. } => BlockPlacement::Zero {
                bitmap_idx: bitmap_idx + d as usize,
                len: PAGE_SIZE as u32,
            },
            BlockPlacement::Hot { payload_offset, .. } => BlockPlacement::Hot {
                payload_offset: payload_offset + d * PAGE_SIZE as u32,
                len: PAGE_SIZE as u32,
            },
            BlockPlacement::Cold {
                chunk_idx,
                inner_offset,
                ..
            } => BlockPlacement::Cold {
                chunk_idx,
                inner_offset: inner_offset + d * PAGE_SIZE as u32,
                len: PAGE_SIZE as u32,
            },
        })
    }

    pub fn resolved_cold_chunks(&self, hot_slab_end: u64) -> Result<Vec<ColdChunkRecord>, FsError> {
        let mut out = Vec::with_capacity(self.cold_chunks.len());
        for c in &self.cold_chunks {
            let raw = chunk::unhex(&c.sha256)
                .filter(|v| v.len() == 32)
                .ok_or_else(|| FsError::Corrupt("bad cold chunk sha256 in manifest".into()))?;
            let mut sha = [0u8; 32];
            sha.copy_from_slice(&raw);
            let offset = hot_slab_end
                .checked_add(c.rel_offset)
                .ok_or_else(|| FsError::Corrupt("cold chunk offset overflow".into()))?;
            out.push(ColdChunkRecord {
                offset,
                compressed_len: c.compressed_len,
                uncompressed_len: c.uncompressed_len,
                sha256: sha,
            });
        }
        Ok(out)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColdChunkRecord {
    pub offset: u64,
    pub compressed_len: u32,
    pub uncompressed_len: u32,
    pub sha256: [u8; 32],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackHeader {
    pub version: u16,
    pub flags: u16,
    pub hot_slab_end: u64,
    pub hot_slab_uncompressed_len: u32,
    pub manifest_uncompressed_len: u32,
    pub dict_uncompressed_len: u32,
    pub hot_slab_sha256: [u8; 32],
}

impl PackHeader {
    pub fn encode(&self) -> [u8; HEADER_LEN] {
        let mut b = [0u8; HEADER_LEN];
        b[0..8].copy_from_slice(MAGIC);
        b[8..10].copy_from_slice(&self.version.to_le_bytes());
        b[10..12].copy_from_slice(&self.flags.to_le_bytes());
        b[12..20].copy_from_slice(&self.hot_slab_end.to_le_bytes());
        b[20..24].copy_from_slice(&self.hot_slab_uncompressed_len.to_le_bytes());
        b[24..28].copy_from_slice(&self.manifest_uncompressed_len.to_le_bytes());
        b[28..32].copy_from_slice(&self.dict_uncompressed_len.to_le_bytes());
        b[32..64].copy_from_slice(&self.hot_slab_sha256);
        b
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, FsError> {
        if bytes.len() < HEADER_LEN {
            return Err(FsError::Corrupt("pack header shorter than 64 bytes".into()));
        }
        if &bytes[0..8] != MAGIC {
            return Err(FsError::Corrupt("pack header lacks NDFSPK01 magic".into()));
        }
        let version = u16::from_le_bytes(bytes[8..10].try_into().unwrap());
        if version != PACK_VERSION {
            return Err(FsError::Corrupt(format!("unsupported pack version {version}")));
        }
        let flags = u16::from_le_bytes(bytes[10..12].try_into().unwrap());
        if (flags & FLAG_IS_FOOTER) != 0 {
            return Err(FsError::Corrupt("footer bytes found at header offset".into()));
        }
        let hot_slab_end = u64::from_le_bytes(bytes[12..20].try_into().unwrap());
        if hot_slab_end < HEADER_LEN as u64 {
            return Err(FsError::Corrupt("invalid hot_slab_end in header".into()));
        }
        let hot_slab_uncompressed_len = u32::from_le_bytes(bytes[20..24].try_into().unwrap());
        let manifest_uncompressed_len = u32::from_le_bytes(bytes[24..28].try_into().unwrap());
        let dict_uncompressed_len = u32::from_le_bytes(bytes[28..32].try_into().unwrap());
        if (manifest_uncompressed_len as u64) + (dict_uncompressed_len as u64)
            > hot_slab_uncompressed_len as u64
        {
            return Err(FsError::Corrupt("manifest + dict exceed hot slab uncompressed length".into()));
        }
        let mut hot_slab_sha256 = [0u8; 32];
        hot_slab_sha256.copy_from_slice(&bytes[32..64]);
        Ok(PackHeader {
            version,
            flags,
            hot_slab_end,
            hot_slab_uncompressed_len,
            manifest_uncompressed_len,
            dict_uncompressed_len,
            hot_slab_sha256,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackFooter {
    pub version: u16,
    pub flags: u16,
    pub hot_slab_end: u64,
    pub hot_slab_uncompressed_len: u32,
    pub chunk_index_offset: u64,
    pub hot_slab_sha256: [u8; 32],
}

impl PackFooter {
    pub fn encode(&self) -> [u8; FOOTER_LEN] {
        let mut b = [0u8; FOOTER_LEN];
        b[0..8].copy_from_slice(MAGIC);
        b[8..10].copy_from_slice(&self.version.to_le_bytes());
        b[10..12].copy_from_slice(&(self.flags | FLAG_IS_FOOTER).to_le_bytes());
        b[12..20].copy_from_slice(&self.hot_slab_end.to_le_bytes());
        b[20..24].copy_from_slice(&self.hot_slab_uncompressed_len.to_le_bytes());
        b[24..32].copy_from_slice(&self.chunk_index_offset.to_le_bytes());
        b[32..64].copy_from_slice(&self.hot_slab_sha256);
        b
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, FsError> {
        if bytes.len() < FOOTER_LEN {
            return Err(FsError::Corrupt("pack footer shorter than 64 bytes".into()));
        }
        let tail = &bytes[bytes.len() - FOOTER_LEN..];
        if &tail[0..8] != MAGIC {
            return Err(FsError::Corrupt("pack footer lacks NDFSPK01 magic".into()));
        }
        let version = u16::from_le_bytes(tail[8..10].try_into().unwrap());
        if version != PACK_VERSION {
            return Err(FsError::Corrupt(format!("unsupported footer version {version}")));
        }
        let raw_flags = u16::from_le_bytes(tail[10..12].try_into().unwrap());
        if (raw_flags & FLAG_IS_FOOTER) == 0 {
            return Err(FsError::Corrupt("missing footer flag in trailing 64 bytes".into()));
        }
        let hot_slab_end = u64::from_le_bytes(tail[12..20].try_into().unwrap());
        let hot_slab_uncompressed_len = u32::from_le_bytes(tail[20..24].try_into().unwrap());
        let chunk_index_offset = u64::from_le_bytes(tail[24..32].try_into().unwrap());
        if hot_slab_end < HEADER_LEN as u64 || chunk_index_offset < hot_slab_end {
            return Err(FsError::Corrupt("invalid footer offsets".into()));
        }
        let mut hot_slab_sha256 = [0u8; 32];
        hot_slab_sha256.copy_from_slice(&tail[32..64]);
        Ok(PackFooter {
            version,
            flags: raw_flags & !FLAG_IS_FOOTER,
            hot_slab_end,
            hot_slab_uncompressed_len,
            chunk_index_offset,
            hot_slab_sha256,
        })
    }
}

pub fn encode_cold_chunk_index(records: &[ColdChunkRecord]) -> Vec<u8> {
    let mut out = Vec::with_capacity(8 + records.len() * COLD_RECORD_LEN);
    out.extend_from_slice(&(records.len() as u64).to_le_bytes());
    for r in records {
        out.extend_from_slice(&r.offset.to_le_bytes());
        out.extend_from_slice(&r.compressed_len.to_le_bytes());
        out.extend_from_slice(&r.uncompressed_len.to_le_bytes());
        out.extend_from_slice(&r.sha256);
    }
    out
}

pub fn decode_cold_chunk_index(bytes: &[u8]) -> Result<Vec<ColdChunkRecord>, FsError> {
    if bytes.len() < 8 {
        return Err(FsError::Corrupt("truncated cold chunk index".into()));
    }
    let count = u64::from_le_bytes(bytes[0..8].try_into().unwrap()) as usize;
    let expected = 8usize
        .checked_add(
            count
                .checked_mul(COLD_RECORD_LEN)
                .ok_or_else(|| FsError::Corrupt("cold chunk count overflow".into()))?,
        )
        .ok_or_else(|| FsError::Corrupt("cold chunk index size overflow".into()))?;
    if bytes.len() != expected {
        return Err(FsError::Corrupt(format!(
            "cold chunk index length {} does not match expected {expected}",
            bytes.len()
        )));
    }
    let mut out = Vec::with_capacity(count);
    let mut pos = 8;
    for _ in 0..count {
        let offset = u64::from_le_bytes(bytes[pos..pos + 8].try_into().unwrap());
        let compressed_len = u32::from_le_bytes(bytes[pos + 8..pos + 12].try_into().unwrap());
        let uncompressed_len = u32::from_le_bytes(bytes[pos + 12..pos + 16].try_into().unwrap());
        let mut sha256 = [0u8; 32];
        sha256.copy_from_slice(&bytes[pos + 16..pos + 48]);
        out.push(ColdChunkRecord { offset, compressed_len, uncompressed_len, sha256 });
        pos += COLD_RECORD_LEN;
    }
    Ok(out)
}

#[inline]
pub fn sha256_bytes(data: &[u8]) -> [u8; 32] {
    chunk::digest_of(data)
}

pub fn compress_cold_chunk(raw: &[u8], dict: Option<&[u8]>) -> Result<Vec<u8>, FsError> {
    match dict.filter(|d| !d.is_empty()) {
        Some(d) => {
            let mut enc = zstd::bulk::Compressor::with_dictionary(1, d)
                .map_err(|e| FsError::Io(std::io::Error::other(e.to_string())))?;
            enc.compress(raw)
                .map_err(|e| FsError::Io(std::io::Error::other(e.to_string())))
        }
        None => zstd::bulk::compress(raw, 1)
            .map_err(|e| FsError::Io(std::io::Error::other(e.to_string()))),
    }
}

pub fn decompress_and_verify_cold_chunk(
    compressed: &[u8],
    uncompressed_len: u32,
    expected_sha256: &[u8; 32],
    dict: Option<&[u8]>,
) -> Result<Vec<u8>, FsError> {
    let cap = uncompressed_len as usize;
    if cap > MAX_COLD_CHUNK_DECOMPRESS_CAP {
        return Err(FsError::Corrupt(format!(
            "cold chunk uncompressed length {cap} exceeds cap"
        )));
    }
    let raw = match dict.filter(|d| !d.is_empty()) {
        Some(d) => {
            let mut dec = zstd::bulk::Decompressor::with_dictionary(d)
                .map_err(|e| FsError::Corrupt(format!("zstd dictionary: {e}")))?;
            dec.decompress(compressed, cap)
                .map_err(|e| FsError::Corrupt(format!("zstd cold chunk: {e}")))?
        }
        None => zstd::bulk::decompress(compressed, cap)
            .map_err(|e| FsError::Corrupt(format!("zstd cold chunk: {e}")))?,
    };
    if raw.len() != cap {
        return Err(FsError::Corrupt(format!(
            "cold chunk decompressed to {} bytes, expected {cap}",
            raw.len()
        )));
    }
    if &sha256_bytes(&raw) != expected_sha256 {
        return Err(FsError::Corrupt("cold chunk sha256 mismatch".into()));
    }
    Ok(raw)
}

// ---- SleepPackBuilder & Receipt --------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SleepPackReceipt {
    pub pack_sha256: String,
    pub pack_path: PathBuf,
    pub total_pack_bytes: u64,
    pub hot_slab_end: u64,
    pub hot_slab_uncompressed_bytes: u64,
    pub logical_bytes: u64,
    pub zero_stripped_bytes: u64,
    pub hot_payload_bytes: u64,
    pub cold_payload_bytes: u64,
    pub cold_chunk_count: usize,
}

pub struct BuiltSleepPack {
    pub bytes: Vec<u8>,
    pub pack_sha256: String,
    pub header: PackHeader,
    pub footer: PackFooter,
    pub manifest: PackManifest,
    pub cold_chunks: Vec<ColdChunkRecord>,
}

pub struct SleepPackBuilder {
    config: HotSlabConfig,
    entries: Vec<PackEntryInput>,
    pages: Vec<PackPageInput>,
}

impl SleepPackBuilder {
    pub fn new(config: HotSlabConfig) -> Self {
        SleepPackBuilder {
            config,
            entries: Vec::new(),
            pages: Vec::new(),
        }
    }

    pub fn add_entry(&mut self, entry: PackEntryInput) -> Result<(), FsError> {
        validate_rel_path(&entry.path)?;
        self.entries.push(entry);
        Ok(())
    }

    pub fn add_page(&mut self, page: PackPageInput) {
        self.pages.push(page);
    }

    pub fn build(mut self) -> Result<BuiltSleepPack, FsError> {
        self.entries.sort_by(|a, b| a.path.cmp(&b.path));
        for w in self.entries.windows(2) {
            if w[0].path == w[1].path {
                return Err(FsError::BadLayer(format!("duplicate pack path {}", w[0].path)));
            }
        }
        self.pages.sort_by_key(|p| p.page_idx);
        for w in self.pages.windows(2) {
            if w[0].page_idx == w[1].page_idx {
                return Err(FsError::BadLayer(format!(
                    "duplicate pack page {}",
                    w[0].page_idx
                )));
            }
        }

        let dict_bytes = self.config.zstd_dictionary.clone().unwrap_or_default();
        let budget = self.config.effective_budget();
        // Reserve room inside the Hot-Slab budget for the manifest JSON + optional dictionary.
        let metadata_headroom = (256 * 1024 + dict_bytes.len()).min(budget / 2);
        let payload_budget = budget.saturating_sub(metadata_headroom);
        let cold_target = self.config.effective_cold_chunk_bytes();
        let small_cutoff = self.config.small_hot_file_max_bytes;

        let mut bitmap = ZeroPageBitmap::default();
        let mut hot_payload: Vec<u8> = Vec::new();
        let mut hot_dedup: HashMap<[u8; 32], u32> = HashMap::new();

        let mut cold_buf: Vec<u8> = Vec::with_capacity(cold_target);
        let mut manifest_cold: Vec<ManifestColdChunk> = Vec::new();
        let mut compressed_cold_blobs: Vec<Vec<u8>> = Vec::new();
        let mut cold_rel_offset = 0u64;

        let mut logical_bytes = 0u64;
        let mut zero_stripped_bytes = 0u64;
        let mut hot_payload_bytes = 0u64;
        let mut cold_payload_bytes = 0u64;

        let flush_cold = |buf: &mut Vec<u8>,
                          mcold: &mut Vec<ManifestColdChunk>,
                          blobs: &mut Vec<Vec<u8>>,
                          rel: &mut u64|
         -> Result<(), FsError> {
            if buf.is_empty() {
                return Ok(());
            }
            let sha = sha256_bytes(buf);
            let comp = compress_cold_chunk(
                buf,
                if dict_bytes.is_empty() { None } else { Some(dict_bytes.as_slice()) },
            )?;
            let comp_len = comp.len() as u32;
            let uncomp_len = buf.len() as u32;
            mcold.push(ManifestColdChunk {
                rel_offset: *rel,
                compressed_len: comp_len,
                uncompressed_len: uncomp_len,
                sha256: chunk::hex(&sha),
            });
            *rel += comp_len as u64;
            blobs.push(comp);
            buf.clear();
            Ok(())
        };

        // Allocate pages first when marked explicit_hot, then remaining pages,
        // and similarly prioritize explicit_hot + small hot files <= small_cutoff.
        let mut page_slots: Vec<Option<BlockPlacement>> = vec![None; self.pages.len()];
        for pass_hot in [true, false] {
            for (idx, page) in self.pages.iter().enumerate() {
                if page.explicit_hot != pass_hot {
                    continue;
                }
                logical_bytes += PAGE_SIZE as u64;
                let is_z = is_zero_block_4k(&page.data);
                let b_idx = bitmap.push(is_z);
                if is_z {
                    zero_stripped_bytes += PAGE_SIZE as u64;
                    page_slots[idx] = Some(BlockPlacement::Zero {
                        bitmap_idx: b_idx,
                        len: PAGE_SIZE as u32,
                    });
                } else if page.explicit_hot && hot_payload.len() + PAGE_SIZE <= payload_budget {
                    let digest = sha256_bytes(&page.data);
                    let off = if let Some(&existing) = hot_dedup.get(&digest) {
                        existing
                    } else {
                        let o = hot_payload.len() as u32;
                        hot_payload.extend_from_slice(&page.data);
                        hot_dedup.insert(digest, o);
                        o
                    };
                    hot_payload_bytes += PAGE_SIZE as u64;
                    page_slots[idx] = Some(BlockPlacement::Hot {
                        payload_offset: off,
                        len: PAGE_SIZE as u32,
                    });
                } else {
                    if cold_buf.len() + PAGE_SIZE > cold_target && !cold_buf.is_empty() {
                        flush_cold(
                            &mut cold_buf,
                            &mut manifest_cold,
                            &mut compressed_cold_blobs,
                            &mut cold_rel_offset,
                        )?;
                    }
                    let chunk_idx = manifest_cold.len() as u32;
                    let inner_offset = cold_buf.len() as u32;
                    cold_buf.extend_from_slice(&page.data);
                    cold_payload_bytes += PAGE_SIZE as u64;
                    page_slots[idx] = Some(BlockPlacement::Cold {
                        chunk_idx,
                        inner_offset,
                        len: PAGE_SIZE as u32,
                    });
                }
            }
        }

        // Prioritize entries: (0) explicit_hot, (1) small files <= small_cutoff, (2) cold files.
        let mut entry_order: Vec<usize> = (0..self.entries.len()).collect();
        entry_order.sort_by_key(|&i| {
            let e = &self.entries[i];
            if e.explicit_hot {
                0u8
            } else if e.data.len() <= small_cutoff {
                1u8
            } else {
                2u8
            }
        });

        let mut entry_metas: Vec<Option<PackEntryMeta>> = vec![None; self.entries.len()];
        for idx in entry_order {
            let entry = &self.entries[idx];
            let want_hot = entry.explicit_hot || entry.data.len() <= small_cutoff;
            let file_sha = chunk::hex(&sha256_bytes(&entry.data));
            logical_bytes += entry.data.len() as u64;

            let mut blocks = Vec::new();
            let mut all_hot_or_zero = true;

            for blk in entry.data.chunks(PAGE_SIZE) {
                let blk_len = blk.len();
                let is_z = blk_len == PAGE_SIZE && is_zero_block_4k(blk);
                let b_idx = bitmap.push(is_z);
                if is_z {
                    zero_stripped_bytes += blk_len as u64;
                    push_coalesced_block(
                        &mut blocks,
                        BlockPlacement::Zero {
                            bitmap_idx: b_idx,
                            len: blk_len as u32,
                        },
                    );
                } else if want_hot && hot_payload.len() + blk_len <= payload_budget {
                    let digest = sha256_bytes(blk);
                    let off = if blk_len == PAGE_SIZE {
                        if let Some(&existing) = hot_dedup.get(&digest) {
                            existing
                        } else {
                            let o = hot_payload.len() as u32;
                            hot_payload.extend_from_slice(blk);
                            hot_dedup.insert(digest, o);
                            o
                        }
                    } else {
                        let o = hot_payload.len() as u32;
                        hot_payload.extend_from_slice(blk);
                        o
                    };
                    hot_payload_bytes += blk_len as u64;
                    push_coalesced_block(
                        &mut blocks,
                        BlockPlacement::Hot {
                            payload_offset: off,
                            len: blk_len as u32,
                        },
                    );
                } else {
                    all_hot_or_zero = false;
                    if cold_buf.len() + blk_len > cold_target && !cold_buf.is_empty() {
                        flush_cold(
                            &mut cold_buf,
                            &mut manifest_cold,
                            &mut compressed_cold_blobs,
                            &mut cold_rel_offset,
                        )?;
                    }
                    let chunk_idx = manifest_cold.len() as u32;
                    let inner_offset = cold_buf.len() as u32;
                    cold_buf.extend_from_slice(blk);
                    cold_payload_bytes += blk_len as u64;
                    push_coalesced_block(
                        &mut blocks,
                        BlockPlacement::Cold {
                            chunk_idx,
                            inner_offset,
                            len: blk_len as u32,
                        },
                    );
                }
            }

            entry_metas[idx] = Some(PackEntryMeta {
                path: entry.path.clone(),
                size: entry.data.len() as u64,
                executable: entry.executable,
                is_fully_hot_or_zero: all_hot_or_zero,
                sha256: file_sha,
                blocks,
            });
        }

        flush_cold(
            &mut cold_buf,
            &mut manifest_cold,
            &mut compressed_cold_blobs,
            &mut cold_rel_offset,
        )?;

        let mut pages_meta: Vec<PackPageMeta> = Vec::new();
        for (p, slot) in self.pages.iter().zip(page_slots) {
            push_coalesced_page(
                &mut pages_meta,
                p.page_idx,
                slot.expect("every page receives a placement"),
            );
        }

        let entries_meta: Vec<PackEntryMeta> = entry_metas
            .into_iter()
            .map(|e| e.expect("every entry receives metadata"))
            .collect();

        let manifest = PackManifest {
            version: PACK_VERSION,
            logical_bytes,
            zero_stripped_bytes,
            hot_payload_bytes,
            cold_payload_bytes,
            zero_page_bitmap: bitmap,
            entries: entries_meta,
            pages: pages_meta,
            cold_chunks: manifest_cold,
        };

        let manifest_json =
            serde_json::to_vec(&manifest).map_err(|e| FsError::Corrupt(e.to_string()))?;

        let mut uncompressed_hot_slab =
            Vec::with_capacity(manifest_json.len() + dict_bytes.len() + hot_payload.len());
        uncompressed_hot_slab.extend_from_slice(&manifest_json);
        uncompressed_hot_slab.extend_from_slice(&dict_bytes);
        uncompressed_hot_slab.extend_from_slice(&hot_payload);

        let hot_slab_sha256 = sha256_bytes(&uncompressed_hot_slab);
        let compressed_hot_slab = lz4_compress(&uncompressed_hot_slab);
        let hot_slab_end = (HEADER_LEN + compressed_hot_slab.len()) as u64;
        let flags = if dict_bytes.is_empty() { 0 } else { FLAG_HAS_DICT };

        let header = PackHeader {
            version: PACK_VERSION,
            flags,
            hot_slab_end,
            hot_slab_uncompressed_len: uncompressed_hot_slab.len() as u32,
            manifest_uncompressed_len: manifest_json.len() as u32,
            dict_uncompressed_len: dict_bytes.len() as u32,
            hot_slab_sha256,
        };

        let cold_records = manifest.resolved_cold_chunks(hot_slab_end)?;
        let cold_index_bytes = encode_cold_chunk_index(&cold_records);
        let chunk_index_offset = hot_slab_end + cold_rel_offset;

        let footer = PackFooter {
            version: PACK_VERSION,
            flags,
            hot_slab_end,
            hot_slab_uncompressed_len: uncompressed_hot_slab.len() as u32,
            chunk_index_offset,
            hot_slab_sha256,
        };

        let total_len = chunk_index_offset as usize + cold_index_bytes.len() + FOOTER_LEN;
        let mut pack_bytes = Vec::with_capacity(total_len);
        pack_bytes.extend_from_slice(&header.encode());
        pack_bytes.extend_from_slice(&compressed_hot_slab);
        for blob in &compressed_cold_blobs {
            pack_bytes.extend_from_slice(blob);
        }
        debug_assert_eq!(pack_bytes.len() as u64, chunk_index_offset);
        pack_bytes.extend_from_slice(&cold_index_bytes);
        pack_bytes.extend_from_slice(&footer.encode());

        let pack_sha256 = chunk::hex(&sha256_bytes(&pack_bytes));
        Ok(BuiltSleepPack {
            bytes: pack_bytes,
            pack_sha256,
            header,
            footer,
            manifest,
            cold_chunks: cold_records,
        })
    }

    pub fn write_to_file(self, out_pack: &Path) -> Result<SleepPackReceipt, FsError> {
        let built = self.build()?;
        if let Some(parent) = out_pack.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let tmp = out_pack.with_extension(format!("pack.tmp-{}", std::process::id()));
        {
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&built.bytes)?;
            f.sync_data()?;
        }
        std::fs::rename(&tmp, out_pack)?;
        Ok(SleepPackReceipt {
            pack_sha256: built.pack_sha256,
            pack_path: out_pack.to_path_buf(),
            total_pack_bytes: built.bytes.len() as u64,
            hot_slab_end: built.header.hot_slab_end,
            hot_slab_uncompressed_bytes: built.header.hot_slab_uncompressed_len as u64,
            logical_bytes: built.manifest.logical_bytes,
            zero_stripped_bytes: built.manifest.zero_stripped_bytes,
            hot_payload_bytes: built.manifest.hot_payload_bytes,
            cold_payload_bytes: built.manifest.cold_payload_bytes,
            cold_chunk_count: built.cold_chunks.len(),
        })
    }
}

// ---- Hydrated Hot-Slab & SleepPackReader -----------------------------------

/// Parsed, SHA-256-verified Hot-Slab ready for O(1) hot and zero-page reads.
#[derive(Debug, Clone)]
pub struct HydratedHotSlab {
    pub header: PackHeader,
    pub manifest: PackManifest,
    slab_raw: Vec<u8>,
    dict_range: (usize, usize),
    payload_start: usize,
    pub cold_chunks: Vec<ColdChunkRecord>,
}

impl HydratedHotSlab {
    /// Hydrate from the contiguous prefix `[0 .. hot_slab_end)` fetched in a
    /// single local read or single HTTP `Range: bytes=0-<end>` GET.
    pub fn from_prefix_bytes(prefix: &[u8]) -> Result<Self, FsError> {
        let header = PackHeader::decode(prefix)?;
        let end = header.hot_slab_end as usize;
        if prefix.len() < end {
            return Err(FsError::Corrupt(format!(
                "hot slab prefix truncated: got {}, need {end}",
                prefix.len()
            )));
        }
        let compressed = &prefix[HEADER_LEN..end];
        let raw = lz4_decompress(compressed, header.hot_slab_uncompressed_len as usize)?;
        if sha256_bytes(&raw) != header.hot_slab_sha256 {
            return Err(FsError::Corrupt("hot slab sha256 mismatch".into()));
        }
        let m_end = header.manifest_uncompressed_len as usize;
        let d_end = m_end + header.dict_uncompressed_len as usize;
        let manifest: PackManifest = serde_json::from_slice(&raw[..m_end])
            .map_err(|e| FsError::Corrupt(format!("pack manifest json: {e}")))?;
        let cold_chunks = manifest.resolved_cold_chunks(header.hot_slab_end)?;
        Ok(HydratedHotSlab {
            header,
            manifest,
            slab_raw: raw,
            dict_range: (m_end, d_end),
            payload_start: d_end,
            cold_chunks,
        })
    }

    pub fn dict_slice(&self) -> Option<&[u8]> {
        let (s, e) = self.dict_range;
        if s == e {
            None
        } else {
            Some(&self.slab_raw[s..e])
        }
    }

    pub fn hot_payload_slice(&self) -> &[u8] {
        &self.slab_raw[self.payload_start..]
    }

    /// Reconstruct a single block span when it is Zero or Hot, or return `None` if Cold.
    pub fn read_hot_or_zero_block(&self, placement: &BlockPlacement) -> Result<Option<Vec<u8>>, FsError> {
        match *placement {
            BlockPlacement::Zero { bitmap_idx, len } => {
                let blocks = (len as usize).div_ceil(PAGE_SIZE);
                for k in 0..blocks {
                    if !self.manifest.zero_page_bitmap.is_zero(bitmap_idx + k) {
                        return Err(FsError::Corrupt(format!(
                            "zero block {} not marked in zero_page_bitmap",
                            bitmap_idx + k
                        )));
                    }
                }
                Ok(Some(vec![0u8; len as usize]))
            }
            BlockPlacement::Hot { payload_offset, len } => {
                let payload = self.hot_payload_slice();
                let start = payload_offset as usize;
                let end = start + len as usize;
                if end > payload.len() {
                    return Err(FsError::Corrupt("hot block slice out of bounds".into()));
                }
                Ok(Some(payload[start..end].to_vec()))
            }
            BlockPlacement::Cold { .. } => Ok(None),
        }
    }

    /// Read a hot entry solely from the Hot-Slab + zero-page bitmap without touching cold tail bytes.
    pub fn read_hot_entry(&self, path: &str) -> Result<Vec<u8>, FsError> {
        let meta = self
            .manifest
            .lookup_entry(path)
            .ok_or_else(|| FsError::NotFound(path.to_owned()))?;
        let mut out = Vec::with_capacity(meta.size as usize);
        for blk in &meta.blocks {
            match self.read_hot_or_zero_block(blk)? {
                Some(bytes) => out.extend_from_slice(&bytes),
                None => {
                    return Err(FsError::BadLayer(format!(
                        "entry {path} references a cold chunk outside hot slab"
                    )))
                }
            }
        }
        if chunk::hex(&sha256_bytes(&out)) != meta.sha256 {
            return Err(FsError::Corrupt(format!("entry {path} sha256 mismatch")));
        }
        Ok(out)
    }

    /// Read a 4 KiB page if it is Zero or Hot.
    pub fn read_hot_or_zero_page(&self, page_idx: u64) -> Result<Option<[u8; PAGE_SIZE]>, FsError> {
        let placement = self
            .manifest
            .lookup_page_placement(page_idx)
            .ok_or_else(|| FsError::NotFound(format!("page {page_idx}")))?;
        match self.read_hot_or_zero_block(&placement)? {
            Some(v) => {
                if v.len() != PAGE_SIZE {
                    return Err(FsError::Corrupt("invalid page length".into()));
                }
                let mut page = [0u8; PAGE_SIZE];
                page.copy_from_slice(&v);
                Ok(Some(page))
            }
            None => Ok(None),
        }
    }
}

/// Reader over a local `.pack` file supporting both fast prefix wake and
/// verified lazy cold-chunk reads.
pub struct SleepPackReader {
    path: PathBuf,
    total_len: u64,
    pub hot: HydratedHotSlab,
    pub footer: PackFooter,
    cold_cache: Mutex<HashMap<u32, Vec<u8>>>,
}

impl SleepPackReader {
    /// Open and verify header, footer, cold chunk index, and Hot-Slab SHA-256.
    pub fn open(path: &Path) -> Result<Self, FsError> {
        let mut file = std::fs::File::open(path)?;
        let total_len = file.metadata()?.len();
        if total_len < (HEADER_LEN + FOOTER_LEN) as u64 {
            return Err(FsError::Corrupt("pack file too small for header and footer".into()));
        }

        // Read trailing 64-byte footer first (demonstrating the cold tail open path).
        file.seek(SeekFrom::End(-(FOOTER_LEN as i64)))?;
        let mut footer_buf = [0u8; FOOTER_LEN];
        file.read_exact(&mut footer_buf)?;
        let footer = PackFooter::decode(&footer_buf)?;
        if footer.chunk_index_offset > total_len - FOOTER_LEN as u64 {
            return Err(FsError::Corrupt("footer chunk_index_offset out of bounds".into()));
        }

        let idx_len = (total_len - FOOTER_LEN as u64 - footer.chunk_index_offset) as usize;
        file.seek(SeekFrom::Start(footer.chunk_index_offset))?;
        let mut idx_buf = vec![0u8; idx_len];
        file.read_exact(&mut idx_buf)?;
        let tail_index = decode_cold_chunk_index(&idx_buf)?;

        // Single contiguous read of [0 .. hot_slab_end).
        if footer.hot_slab_end > footer.chunk_index_offset {
            return Err(FsError::Corrupt("hot_slab_end exceeds chunk_index_offset".into()));
        }
        file.seek(SeekFrom::Start(0))?;
        let mut prefix = vec![0u8; footer.hot_slab_end as usize];
        file.read_exact(&mut prefix)?;
        let hot = HydratedHotSlab::from_prefix_bytes(&prefix)?;

        if hot.header.hot_slab_sha256 != footer.hot_slab_sha256
            || hot.header.hot_slab_end != footer.hot_slab_end
            || hot.header.hot_slab_uncompressed_len != footer.hot_slab_uncompressed_len
        {
            return Err(FsError::Corrupt("pack header and footer disagree".into()));
        }
        if hot.cold_chunks != tail_index {
            return Err(FsError::Corrupt(
                "manifest cold chunk table disagrees with trailing chunk index".into(),
            ));
        }

        Ok(SleepPackReader {
            path: path.to_path_buf(),
            total_len,
            hot,
            footer,
            cold_cache: Mutex::new(HashMap::new()),
        })
    }

    /// Wake only `[0 .. hot_slab_end)` from a local file without reading cold chunks.
    pub fn open_hot_slab_only(path: &Path, known_hot_slab_end: Option<u64>) -> Result<HydratedHotSlab, FsError> {
        let mut file = std::fs::File::open(path)?;
        let total = file.metadata()?.len();
        let end = match known_hot_slab_end {
            Some(e) => e,
            None => {
                let mut hdr_buf = [0u8; HEADER_LEN];
                file.read_exact(&mut hdr_buf)?;
                let hdr = PackHeader::decode(&hdr_buf)?;
                file.seek(SeekFrom::Start(0))?;
                hdr.hot_slab_end
            }
        };
        if end > total {
            return Err(FsError::Corrupt("hot_slab_end exceeds pack file size".into()));
        }
        let mut prefix = vec![0u8; end as usize];
        file.read_exact(&mut prefix)?;
        HydratedHotSlab::from_prefix_bytes(&prefix)
    }

    pub fn total_len(&self) -> u64 {
        self.total_len
    }

    pub fn load_cold_chunk(&self, chunk_idx: u32) -> Result<Vec<u8>, FsError> {
        if let Some(cached) = self.cold_cache.lock().unwrap().get(&chunk_idx).cloned() {
            return Ok(cached);
        }
        let rec = *self
            .hot
            .cold_chunks
            .get(chunk_idx as usize)
            .ok_or_else(|| FsError::Corrupt(format!("missing cold chunk index {chunk_idx}")))?;
        let end = rec
            .offset
            .checked_add(rec.compressed_len as u64)
            .ok_or_else(|| FsError::Corrupt("cold chunk range overflow".into()))?;
        if end > self.footer.chunk_index_offset {
            return Err(FsError::Corrupt("cold chunk overlaps chunk index".into()));
        }
        let mut file = std::fs::File::open(&self.path)?;
        file.seek(SeekFrom::Start(rec.offset))?;
        let mut comp = vec![0u8; rec.compressed_len as usize];
        file.read_exact(&mut comp)?;
        let raw = decompress_and_verify_cold_chunk(
            &comp,
            rec.uncompressed_len,
            &rec.sha256,
            self.hot.dict_slice(),
        )?;
        self.cold_cache.lock().unwrap().insert(chunk_idx, raw.clone());
        Ok(raw)
    }

    pub fn read_block(&self, placement: &BlockPlacement) -> Result<Vec<u8>, FsError> {
        if let Some(v) = self.hot.read_hot_or_zero_block(placement)? {
            return Ok(v);
        }
        match *placement {
            BlockPlacement::Cold { chunk_idx, inner_offset, len } => {
                let chunk = self.load_cold_chunk(chunk_idx)?;
                let start = inner_offset as usize;
                let end = start + len as usize;
                if end > chunk.len() {
                    return Err(FsError::Corrupt("cold block slice out of bounds".into()));
                }
                Ok(chunk[start..end].to_vec())
            }
            _ => unreachable!(),
        }
    }

    pub fn read_entry(&self, path: &str) -> Result<Vec<u8>, FsError> {
        let meta = self
            .hot
            .manifest
            .lookup_entry(path)
            .ok_or_else(|| FsError::NotFound(path.to_owned()))?;
        let mut out = Vec::with_capacity(meta.size as usize);
        for blk in &meta.blocks {
            out.extend_from_slice(&self.read_block(blk)?);
        }
        if chunk::hex(&sha256_bytes(&out)) != meta.sha256 {
            return Err(FsError::Corrupt(format!("entry {path} sha256 mismatch")));
        }
        Ok(out)
    }

    pub fn read_page(&self, page_idx: u64) -> Result<[u8; PAGE_SIZE], FsError> {
        let placement = self
            .hot
            .manifest
            .lookup_page_placement(page_idx)
            .ok_or_else(|| FsError::NotFound(format!("page {page_idx}")))?;
        let v = self.read_block(&placement)?;
        if v.len() != PAGE_SIZE {
            return Err(FsError::Corrupt("invalid page block size".into()));
        }
        let mut page = [0u8; PAGE_SIZE];
        page.copy_from_slice(&v);
        Ok(page)
    }
}

// ---- Directory / Layer Integration Helpers ---------------------------------

fn validate_rel_path(p: &str) -> Result<(), FsError> {
    if p.is_empty()
        || p.starts_with('/')
        || p.contains('\0')
        || p.split('/').any(|c| c.is_empty() || c == "." || c == "..")
    {
        return Err(FsError::BadLayer(format!("invalid relative pack path {p:?}")));
    }
    Ok(())
}

fn collect_dir_files(root: &Path, cur: &Path, out: &mut Vec<(String, PathBuf)>) -> Result<(), FsError> {
    let mut entries: Vec<_> = std::fs::read_dir(cur)?.collect::<Result<Vec<_>, _>>()?;
    entries.sort_by_key(|e| e.file_name());
    for e in entries {
        let ft = e.file_type()?;
        let p = e.path();
        if ft.is_dir() {
            collect_dir_files(root, &p, out)?;
        } else if ft.is_file() {
            let rel = p
                .strip_prefix(root)
                .map_err(|_| FsError::BadLayer("path prefix mismatch".into()))?;
            let rel_str = rel
                .components()
                .map(|c| c.as_os_str().to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("/");
            out.push((rel_str, p));
        }
    }
    Ok(())
}

fn is_executable_file(path: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path)
            .map(|m| (m.permissions().mode() & 0o111) != 0)
            .unwrap_or(false)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        false
    }
}

fn set_executable_if_needed(path: &Path, executable: bool) -> Result<(), FsError> {
    #[cfg(unix)]
    if executable {
        use std::os::unix::fs::PermissionsExt;
        let mut perms = std::fs::metadata(path)?.permissions();
        perms.set_mode(perms.mode() | 0o111);
        std::fs::set_permissions(path, perms)?;
    }
    #[cfg(not(unix))]
    let _ = (path, executable);
    Ok(())
}

pub fn seal_dir_to_sleep_pack(
    dir: &Path,
    hot_paths: &[String],
    config: &HotSlabConfig,
    out_pack: &Path,
) -> Result<SleepPackReceipt, FsError> {
    let mut files = Vec::new();
    collect_dir_files(dir, dir, &mut files)?;
    let hot_set: HashSet<&str> = hot_paths.iter().map(String::as_str).collect();
    let mut builder = SleepPackBuilder::new(config.clone());
    for (rel, full) in files {
        let explicit_hot = hot_set.contains(rel.as_str())
            || hot_paths
                .iter()
                .any(|prefix| rel.starts_with(&format!("{}/", prefix.trim_end_matches('/'))));
        let data = std::fs::read(&full)?;
        let executable = is_executable_file(&full);
        builder.add_entry(PackEntryInput {
            path: rel,
            data,
            explicit_hot,
            executable,
        })?;
    }
    builder.write_to_file(out_pack)
}

/// Materialize all Hot-Slab and zero-page files into `dest_dir` using only the
/// `[0 .. hot_slab_end)` prefix, returning the count of materialized hot files.
pub fn wake_hot_slab_to_dir(
    pack_path: &Path,
    known_hot_slab_end: Option<u64>,
    dest_dir: &Path,
) -> Result<usize, FsError> {
    let hot = SleepPackReader::open_hot_slab_only(pack_path, known_hot_slab_end)?;
    materialize_hot_slab(&hot, dest_dir)
}

pub fn materialize_hot_slab(hot: &HydratedHotSlab, dest_dir: &Path) -> Result<usize, FsError> {
    std::fs::create_dir_all(dest_dir)?;
    let mut count = 0usize;
    for entry in &hot.manifest.entries {
        if !entry.is_fully_hot_or_zero {
            continue;
        }
        validate_rel_path(&entry.path)?;
        let bytes = hot.read_hot_entry(&entry.path)?;
        let out = dest_dir.join(&entry.path);
        if let Some(parent) = out.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&out, &bytes)?;
        set_executable_if_needed(&out, entry.executable)?;
        count += 1;
    }
    Ok(count)
}

/// Materialize every entry (hot, zero, and cold) from `pack_path` into `dest_dir`.
pub fn hydrate_full_pack_to_dir(pack_path: &Path, dest_dir: &Path) -> Result<usize, FsError> {
    let reader = SleepPackReader::open(pack_path)?;
    std::fs::create_dir_all(dest_dir)?;
    for entry in &reader.hot.manifest.entries {
        validate_rel_path(&entry.path)?;
        let bytes = reader.read_entry(&entry.path)?;
        let out = dest_dir.join(&entry.path);
        if let Some(parent) = out.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&out, &bytes)?;
        set_executable_if_needed(&out, entry.executable)?;
    }
    Ok(reader.hot.manifest.entries.len())
}

// ---- Monotonic Lease-Fenced Head Registry ----------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FencedPackHead {
    pub sandbox_id: String,
    pub seq: u64,
    pub lease_id: String,
    pub pack_sha256: String,
    pub hot_slab_end: u64,
}

/// Atomic monotonic `seq > latest_seq` fenced pack head registry (in-memory or
/// durably file-backed).
pub struct FencedPackRegistry {
    backing_file: Option<PathBuf>,
    heads: Mutex<BTreeMap<String, FencedPackHead>>,
}

impl FencedPackRegistry {
    pub fn new_in_memory() -> Self {
        FencedPackRegistry {
            backing_file: None,
            heads: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn open(path: &Path) -> Result<Self, FsError> {
        let heads = if path.exists() {
            let raw = std::fs::read(path)?;
            serde_json::from_slice(&raw)
                .map_err(|e| FsError::Corrupt(format!("fenced registry json: {e}")))?
        } else {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)?;
                }
            }
            BTreeMap::new()
        };
        Ok(FencedPackRegistry {
            backing_file: Some(path.to_path_buf()),
            heads: Mutex::new(heads),
        })
    }

    pub fn valid_sandbox_id(id: &str) -> bool {
        (1..=128).contains(&id.len())
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    }

    pub fn valid_pack_sha256(sha: &str) -> bool {
        sha.len() == 64
            && sha
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    }

    /// Commit a new pack head if and only if `seq > latest_seq` for `sandbox_id`.
    /// Rejects `seq == 0` or `seq <= latest_seq` with `FsError::BadLayer`.
    pub fn commit_pack_head(
        &self,
        sandbox_id: &str,
        seq: u64,
        lease_id: &str,
        pack_sha256: &str,
        hot_slab_end: u64,
    ) -> Result<FencedPackHead, FsError> {
        if !Self::valid_sandbox_id(sandbox_id) {
            return Err(FsError::BadLayer(format!("invalid sandbox_id {sandbox_id:?}")));
        }
        if lease_id.is_empty() {
            return Err(FsError::BadLayer("empty lease_id".into()));
        }
        if !Self::valid_pack_sha256(pack_sha256) {
            return Err(FsError::BadLayer(format!("invalid pack_sha256 {pack_sha256:?}")));
        }
        if hot_slab_end < HEADER_LEN as u64 {
            return Err(FsError::BadLayer("invalid hot_slab_end".into()));
        }
        if seq == 0 {
            return Err(FsError::BadLayer("stale fence seq 0 must exceed 0".into()));
        }

        let mut guard = self.heads.lock().unwrap();
        let latest_seq = guard.get(sandbox_id).map_or(0, |h| h.seq);
        if seq <= latest_seq {
            return Err(FsError::BadLayer(format!(
                "stale fence seq {seq} <= latest_seq {latest_seq} for sandbox {sandbox_id}"
            )));
        }

        let next = FencedPackHead {
            sandbox_id: sandbox_id.to_owned(),
            seq,
            lease_id: lease_id.to_owned(),
            pack_sha256: pack_sha256.to_owned(),
            hot_slab_end,
        };
        guard.insert(sandbox_id.to_owned(), next.clone());

        if let Some(path) = &self.backing_file {
            let serialized =
                serde_json::to_vec(&*guard).map_err(|e| FsError::Corrupt(e.to_string()))?;
            let tmp = path.with_extension(format!("json.tmp-{}", std::process::id()));
            {
                let mut f = std::fs::File::create(&tmp)?;
                f.write_all(&serialized)?;
                f.sync_data()?;
            }
            if let Err(e) = std::fs::rename(&tmp, path) {
                // Roll back in-memory state if atomic persist fails.
                if latest_seq == 0 {
                    guard.remove(sandbox_id);
                }
                return Err(FsError::Io(e));
            }
        }

        Ok(next)
    }

    pub fn get_head(&self, sandbox_id: &str) -> Option<FencedPackHead> {
        self.heads.lock().unwrap().get(sandbox_id).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn high_entropy_bytes(len: usize, seed: u64) -> Vec<u8> {
        let mut x = seed | 1;
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                (x & 0xff) as u8
            })
            .collect()
    }

    #[test]
    fn lz4_handles_empty_small_high_entropy_and_long_rle_matches() {
        // Empty input.
        assert!(lz4_compress(&[]).is_empty());
        assert!(lz4_decompress(&[], 0).unwrap().is_empty());

        // Boundary and tiny sizes around MF_LIMIT (0..32 bytes).
        for n in 1..=32 {
            let raw = high_entropy_bytes(n, 42 + n as u64);
            let comp = lz4_compress(&raw);
            assert_eq!(lz4_decompress(&comp, raw.len()).unwrap(), raw, "size {n}");
        }

        // High-entropy incompressible 128 KiB payload.
        let random_blob = high_entropy_bytes(128 * 1024 + 19, 0xdead_beef);
        let comp_rand = lz4_compress(&random_blob);
        assert_eq!(
            lz4_decompress(&comp_rand, random_blob.len()).unwrap(),
            random_blob
        );

        // Long RLE (> 64 KiB single-byte repeat) + multi-byte overlapping repeat (> 64 KiB).
        let mut rle = vec![b'A'; 150 * 1024];
        for i in 0..(90 * 1024) {
            rle.push(b"NDFS7"[i % 5]);
        }
        let comp_rle = lz4_compress(&rle);
        assert!(comp_rle.len() < rle.len() / 50);
        assert_eq!(lz4_decompress(&comp_rle, rle.len()).unwrap(), rle);

        // Exact 64 KiB window boundary distance (65535 bytes).
        let mut win = high_entropy_bytes(65_535, 99);
        let prefix_copy = win[0..256].to_vec();
        win.extend_from_slice(&prefix_copy);
        let comp_win = lz4_compress(&win);
        assert_eq!(lz4_decompress(&comp_win, win.len()).unwrap(), win);
    }

    #[test]
    fn lz4_rejects_corrupt_streams() {
        let raw = b"nodus sleep pack hot slab working set ".repeat(64);
        let mut comp = lz4_compress(&raw);
        assert!(lz4_decompress(&comp, raw.len() + 1).is_err());
        assert!(lz4_decompress(&comp[..comp.len() - 3], raw.len()).is_err());
        // Corrupt match offset to 0.
        for b in &mut comp {
            *b ^= 0xff;
        }
        assert!(lz4_decompress(&comp, raw.len()).is_err());
    }

    #[test]
    fn zero_page_stripping_emits_zero_payload_and_restores_bit_exact() {
        let dir = tempfile::tempdir().unwrap();
        let pack_path = dir.path().join("test.pack");

        let mut builder = SleepPackBuilder::new(HotSlabConfig::default());
        // 1 MiB all-zero sparse file + mixed zero/non-zero file + pages.
        let mut mixed = vec![0u8; PAGE_SIZE * 8];
        mixed[PAGE_SIZE * 3..PAGE_SIZE * 4].copy_from_slice(&[0x5a; PAGE_SIZE]);
        mixed[PAGE_SIZE * 7 + 17] = 0x99;

        builder
            .add_entry(PackEntryInput {
                path: "mem/zeros.bin".into(),
                data: vec![0u8; 256 * PAGE_SIZE],
                explicit_hot: true,
                executable: false,
            })
            .unwrap();
        builder
            .add_entry(PackEntryInput {
                path: "mem/mixed.bin".into(),
                data: mixed.clone(),
                explicit_hot: true,
                executable: false,
            })
            .unwrap();
        builder.add_page(PackPageInput {
            page_idx: 0,
            data: [0u8; PAGE_SIZE],
            explicit_hot: true,
        });
        let hot_page = [0x42u8; PAGE_SIZE];
        builder.add_page(PackPageInput {
            page_idx: 7,
            data: hot_page,
            explicit_hot: true,
        });

        let receipt = builder.write_to_file(&pack_path).unwrap();
        // 256 zero blocks in zeros.bin + 6 zero blocks in mixed.bin + 1 zero page = 263 zero blocks!
        assert_eq!(receipt.zero_stripped_bytes, 263 * PAGE_SIZE as u64);
        // 2 non-zero blocks in mixed.bin + 1 non-zero hot page = 3 hot blocks!
        assert_eq!(receipt.hot_payload_bytes, 3 * PAGE_SIZE as u64);
        assert!(receipt.total_pack_bytes < 8 * 1024);

        let reader = SleepPackReader::open(&pack_path).unwrap();
        assert_eq!(reader.read_entry("mem/zeros.bin").unwrap(), vec![0u8; 256 * PAGE_SIZE]);
        assert_eq!(reader.read_entry("mem/mixed.bin").unwrap(), mixed);
        assert_eq!(reader.read_page(0).unwrap(), [0u8; PAGE_SIZE]);
        assert_eq!(reader.read_page(7).unwrap(), hot_page);
    }

    #[test]
    fn hot_slab_prefix_hydrates_without_cold_tail_and_detects_bit_flips() {
        let dir = tempfile::tempdir().unwrap();
        let pack_path = dir.path().join("split.pack");

        let dict = b"common python import torch\nclass Model(nn.Module):\n".to_vec();
        let cfg = HotSlabConfig {
            zstd_dictionary: Some(dict),
            ..HotSlabConfig::default()
        };

        let mut builder = SleepPackBuilder::new(cfg);
        let hot_code = b"import torch\nprint('ready')\n".repeat(40);
        let cold_weights = high_entropy_bytes(320 * 1024, 777);

        builder
            .add_entry(PackEntryInput {
                path: "app/main.py".into(),
                data: hot_code.clone(),
                explicit_hot: true,
                executable: true,
            })
            .unwrap();
        builder
            .add_entry(PackEntryInput {
                path: "artifacts/model.bin".into(),
                data: cold_weights.clone(),
                explicit_hot: false,
                executable: false,
            })
            .unwrap();

        let receipt = builder.write_to_file(&pack_path).unwrap();
        assert!(receipt.cold_chunk_count >= 1);

        // Read ONLY [0 .. hot_slab_end) and verify hot entry works even if cold tail is absent.
        let full_bytes = std::fs::read(&pack_path).unwrap();
        let prefix = &full_bytes[..receipt.hot_slab_end as usize];
        let hydrated = HydratedHotSlab::from_prefix_bytes(prefix).unwrap();
        assert_eq!(hydrated.read_hot_entry("app/main.py").unwrap(), hot_code);
        assert!(hydrated.read_hot_entry("artifacts/model.bin").is_err());

        // Flip a bit inside the Hot-Slab compressed payload -> FsError::Corrupt.
        let mut corrupt_prefix = prefix.to_vec();
        let mid = HEADER_LEN + (corrupt_prefix.len() - HEADER_LEN) / 2;
        corrupt_prefix[mid] ^= 0x01;
        assert!(matches!(
            HydratedHotSlab::from_prefix_bytes(&corrupt_prefix),
            Err(FsError::Corrupt(_))
        ));

        // Flip a bit inside a cold chunk -> hot reads still pass, cold read returns FsError::Corrupt.
        let mut corrupt_cold = full_bytes.clone();
        let cold_byte_pos = receipt.hot_slab_end as usize + 12;
        corrupt_cold[cold_byte_pos] ^= 0x04;
        let corrupt_pack_path = dir.path().join("corrupt_cold.pack");
        std::fs::write(&corrupt_pack_path, &corrupt_cold).unwrap();
        let reader = SleepPackReader::open(&corrupt_pack_path).unwrap();
        assert_eq!(reader.read_entry("app/main.py").unwrap(), hot_code);
        assert!(matches!(
            reader.read_entry("artifacts/model.bin"),
            Err(FsError::Corrupt(_))
        ));
    }

    #[test]
    fn dir_seal_hot_wake_and_full_hydrate_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let src = dir.path().join("src_ws");
        std::fs::create_dir_all(src.join("src")).unwrap();
        std::fs::create_dir_all(src.join("build")).unwrap();
        std::fs::write(src.join("src/agent.py"), b"def run(): return 42\n").unwrap();
        std::fs::write(src.join("build/blob.bin"), high_entropy_bytes(200 * 1024, 123)).unwrap();

        let pack_path = dir.path().join("ws.pack");
        let receipt = seal_dir_to_sleep_pack(
            &src,
            &["src".to_owned()],
            &HotSlabConfig::default(),
            &pack_path,
        )
        .unwrap();

        let hot_dest = dir.path().join("hot_out");
        let woken = wake_hot_slab_to_dir(&pack_path, Some(receipt.hot_slab_end), &hot_dest).unwrap();
        assert_eq!(woken, 1);
        assert_eq!(
            std::fs::read(hot_dest.join("src/agent.py")).unwrap(),
            b"def run(): return 42\n"
        );
        assert!(!hot_dest.join("build/blob.bin").exists());

        let full_dest = dir.path().join("full_out");
        let full_count = hydrate_full_pack_to_dir(&pack_path, &full_dest).unwrap();
        assert_eq!(full_count, 2);
        assert_eq!(
            std::fs::read(full_dest.join("build/blob.bin")).unwrap(),
            std::fs::read(src.join("build/blob.bin")).unwrap()
        );
    }

    #[test]
    fn fenced_pack_registry_rejects_stale_and_duplicate_epochs_and_persists() {
        let dir = tempfile::tempdir().unwrap();
        let reg_path = dir.path().join("heads.json");
        let sha_a = "a".repeat(64);
        let sha_b = "b".repeat(64);
        let sha_stale = "c".repeat(64);

        let reg = FencedPackRegistry::open(&reg_path).unwrap();
        assert!(matches!(
            reg.commit_pack_head("sbx-1", 0, "lease-0", &sha_a, 1024),
            Err(FsError::BadLayer(_))
        ));

        reg.commit_pack_head("sbx-1", 5, "lease-5", &sha_a, 4096).unwrap();
        // Duplicate seq == 5 rejected.
        let dup = reg.commit_pack_head("sbx-1", 5, "lease-5b", &sha_stale, 4096);
        assert!(matches!(dup, Err(FsError::BadLayer(m)) if m.contains("stale fence seq")));
        // Older worker finishing offload at seq == 3 rejected.
        let old = reg.commit_pack_head("sbx-1", 3, "lease-3", &sha_stale, 2048);
        assert!(matches!(old, Err(FsError::BadLayer(m)) if m.contains("stale fence seq")));

        // Newer seq == 6 succeeds and persists across reopen.
        reg.commit_pack_head("sbx-1", 6, "lease-6", &sha_b, 8192).unwrap();
        let reopened = FencedPackRegistry::open(&reg_path).unwrap();
        let head = reopened.get_head("sbx-1").unwrap();
        assert_eq!(head.seq, 6);
        assert_eq!(head.lease_id, "lease-6");
        assert_eq!(head.pack_sha256, sha_b);
        assert_eq!(head.hot_slab_end, 8192);
    }
}
