// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! Layers: immutable manifests (path → chunk list) and the hot pack file
//! (uncompressed chunk concatenation + index) that gets mmap'd for
//! zero-decompression, zero-syscall-per-chunk reads.

use crate::{Addr, FsError, LayerId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// The chunk-fetch signature the pack builder takes (the store's RAM-tier
/// return type, aliased for clippy's type-complexity lint).
type ChunkResult = Result<std::sync::Arc<[u8]>, FsError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntryManifest {
    pub path: String,
    pub chunks: Vec<Addr>,
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LayerManifest {
    pub layer: LayerId,
    pub entries: Vec<EntryManifest>,
}

impl LayerManifest {
    /// Canonical manifest: entries sorted by path. The id is the SHA-256 of
    /// the serialized bytes, so identical trees seal to the identical layer.
    pub fn build(mut entries: Vec<EntryManifest>) -> LayerManifest {
        entries.sort_by(|a, b| a.path.cmp(&b.path));
        let candidate = LayerManifest { layer: LayerId(String::new()), entries };
        let bytes = serde_json::to_vec(&candidate).unwrap_or_default();
        let mut h = Sha256::new();
        h.update(&bytes);
        LayerManifest { layer: LayerId(crate::chunk::hex(&h.finalize())), ..candidate }
    }

    pub fn lookup(&self, path: &str) -> Option<&EntryManifest> {
        self.entries.binary_search_by(|e| e.path.as_str().cmp(path)).ok().map(|i| &self.entries[i])
    }

    pub fn list_prefix(&self, prefix: &str) -> Vec<String> {
        self.entries
            .iter()
            .filter(|e| e.path.starts_with(prefix))
            .map(|e| e.path.clone())
            .collect()
    }
}

/// A per-chunk index into the pack: byte offset + length of the chunk's
/// uncompressed bytes.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PackSlot {
    pub offset: u64,
    pub len: u32,
}

/// The mmap'd hot pack for one layer. Built lazily on first open (§3).
pub struct Pack {
    _file: std::fs::File,
    map: memmap2::Mmap,
    pub index: HashMap<Addr, PackSlot>,
}

impl Pack {
    /// Build (or reuse) `<root>/pack/<layer>.pack` for a manifest, then mmap
    /// it. Building is idempotent and atomic (tmp + rename).
    pub fn ensure_for(
        root: &Path,
        manifest: &LayerManifest,
        get_chunk: &dyn Fn(&Addr) -> ChunkResult,
    ) -> Result<Pack, FsError> {
        let pack_path = root.join("pack").join(format!("{}.pack", manifest.layer.0));
        let idx_path = root.join("pack").join(format!("{}.idx.json", manifest.layer.0));
        if !pack_path.exists() || !idx_path.exists() {
            let mut index: HashMap<Addr, PackSlot> = HashMap::new();
            // Unique tmp name: concurrent builders of the same layer (N agents
            // opening the same swarm head) must not share a tmp path — a
            // shared one lets one builder's rename consume another's file and
            // can publish a truncated pack.
            let tmp = pack_path.with_extension(format!("tmp-{}", std::process::id()));
            {
                let mut f = std::fs::File::create(&tmp)?;
                use std::io::Write;
                let mut offset = 0u64;
                let mut blob: Vec<u8> = Vec::new();
                for e in &manifest.entries {
                    for c in &e.chunks {
                        if index.contains_key(c) {
                            continue;
                        }
                        let bytes = get_chunk(c)?;
                        index.insert(c.clone(), PackSlot { offset, len: bytes.len() as u32 });
                        blob.extend_from_slice(&bytes);
                        offset += bytes.len() as u64;
                    }
                }
                f.write_all(&blob)?;
                f.sync_data().ok();
            }
            std::fs::rename(&tmp, &pack_path)?;
            let itmp = idx_path.with_extension(format!("tmp-{}", std::process::id()));
            std::fs::write(&itmp, serde_json::to_vec(&index).map_err(|e| FsError::Corrupt(e.to_string()))?)?;
            std::fs::rename(&itmp, &idx_path)?;
        }
        Pack::open(&pack_path, &idx_path)
    }

    pub fn open(pack_path: &PathBuf, idx_path: &PathBuf) -> Result<Pack, FsError> {
        let file = std::fs::File::open(pack_path)?;
        let map = unsafe { memmap2::Mmap::map(&file)? };
        let raw = std::fs::read_to_string(idx_path)?;
        let index: HashMap<Addr, PackSlot> =
            serde_json::from_str(&raw).map_err(|e| FsError::Corrupt(format!("pack index: {e}")))?;
        Ok(Pack { _file: file, map, index })
    }

    /// The chunk's bytes as a borrowed slice over the mapped pages — no
    /// decompression, no per-chunk syscall. The caller's owned copy happens
    /// at the API boundary (read() returns Vec<u8> by the frozen interface).
    pub fn slice(&self, addr: &Addr) -> Option<&[u8]> {
        let slot = self.index.get(addr)?;
        let start = slot.offset as usize;
        let end = start + slot.len as usize;
        if end > self.map.len() {
            return None;
        }
        Some(&self.map[start..end])
    }
}

/// A shared pack handle behind a Mutex (sessions clone the Arc).
pub type SharedPack = Arc<Mutex<Option<Pack>>>;

pub fn shared_pack() -> SharedPack {
    Arc::new(Mutex::new(None))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identical_trees_seal_to_identical_layer_ids() {
        let a = LayerManifest::build(vec![EntryManifest {
            path: "b.txt".into(),
            chunks: vec!["aa".into()],
            size: 1,
        }]);
        let b = LayerManifest::build(vec![EntryManifest {
            path: "b.txt".into(),
            chunks: vec!["aa".into()],
            size: 1,
        }]);
        assert_eq!(a.layer, b.layer);
        assert_ne!(a.layer, LayerManifest::build(vec![]).layer);
    }

    #[test]
    fn lookup_is_sorted_binary_search() {
        let m = LayerManifest::build(vec![
            EntryManifest { path: "c".into(), chunks: vec![], size: 0 },
            EntryManifest { path: "a".into(), chunks: vec![], size: 0 },
        ]);
        assert!(m.lookup("a").is_some());
        assert!(m.lookup("b").is_none());
        assert_eq!(m.list_prefix(""), vec!["a".to_string(), "c".to_string()]);
    }
}
