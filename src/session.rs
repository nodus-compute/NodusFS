// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! The per-session COW view: overlay over an immutable base layer, chunked
//! writes with floating references, commit that seals a new layer, drop
//! that tears down by reference release, and a provenance journal record
//! per op.

use crate::journal::Journal;
use crate::layer::{EntryManifest, LayerManifest};
use crate::store::NodusStore;
use crate::{Addr, EntryStat, FsError, LayerId, ViewStats};
use std::collections::{BTreeMap, HashMap};
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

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
            stats: RefCell::new(ViewStats::default()),
        })
    }

    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn assemble(&self, chunks: &[Addr]) -> Result<Vec<u8>, FsError> {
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
        // v0: read + re-chunk + write. The whole file re-chunks, but dedup
        // keeps every unchanged chunk (only the tail chunk differs), so an
        // append's real storage cost is the tail. A tail-only chunk edit is
        // the v1 optimization.
        let mut all = self.read(path).unwrap_or_default();
        all.extend_from_slice(data);
        self.write(path, &all)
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
            let tmp = mpath.with_extension("tmp");
            std::fs::write(&tmp, serde_json::to_vec(&manifest).unwrap())?;
            std::fs::rename(&tmp, &mpath)?;
        }
        // Durability ordering: the segment store fsyncs before the manifest
        // is published and the journal records the commit.
        self.store.sync_data()?;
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
        let _ = self.store.sync_data();
        let seq = self.next_seq();
        self.store.record_journal_op(&self.session_id, seq, "drop", "", &[], 0);
        if let Some(j) = &self.store.journal {
            j.sync();
        }
    }
}

/// Replay a session's ops from the journal back into a fresh session over
/// the same base — the replayable-sessions seam. Ops after (and including)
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
