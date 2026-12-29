// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! The correctness and durability eval section. Five checks produce
//! pass/fail plus evidence, and each timing workload carries the ids of the
//! checks that gate it: a timing row is only published when its gates pass.
//!
//!   E1  dedup verified by content equality
//!   E2  replay of (open + ops) reconstructs a session exactly
//!   E3  drop releases everything at the observable surface
//!   E4  crash consistency (SIGKILL mid-write; see crash.rs)
//!   E5  the RAM tier caps exactly at budget

use crate::fixture::{body_text, dedup_body, rm_rf};
use crate::registry::SuiteCtx;
use nodusfs::journal::Journal;
use nodusfs::store::open_session_on;
use nodusfs::{AgentFs, AgentView, NodusStore, StoreConfig};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

pub struct CheckOut {
    pub id: &'static str,
    pub title: &'static str,
    pub status: &'static str,
    pub evidence: Value,
    pub ms: u64,
}

pub fn run_all(ctx: &SuiteCtx) -> Vec<CheckOut> {
    vec![
        e1_dedup_content_equality(ctx),
        e2_replay_reconstruction(ctx),
        e3_drop_release(ctx),
        crate::crash::e4_crash_consistency(ctx),
        e5_ram_budget_cap(ctx),
    ]
}

fn fresh_store(dir: &Path, journal: bool, budget: u64, pack: bool) -> Result<Arc<NodusStore>, String> {
    if dir.exists() {
        let _ = std::fs::remove_dir_all(dir);
    }
    let cfg = StoreConfig {
        root: dir.to_path_buf(),
        ram_budget_bytes: budget,
        journal_enabled: journal,
        use_pack: pack,
        compression_level: 3,
    };
    NodusStore::open(cfg).map_err(|e| format!("{e}"))
}

fn timed<F: FnOnce() -> Result<Value, String>>(f: F) -> (u64, Result<Value, String>) {
    let t0 = std::time::Instant::now();
    let r = f();
    (t0.elapsed().as_millis() as u64, r)
}

// ---------------------------------------------------------------- E1

/// E1: the dedup workload's content is what comes back. 8 sessions write
/// the 90%-shared transcript shape, commit, and every file is read back
/// through a fresh session AND materialized to disk and byte-compared
/// against the deterministic bodies.
fn e1_dedup_content_equality(ctx: &SuiteCtx) -> CheckOut {
    let title = "dedup verified by content equality";
    let dir = ctx.root.join("checks").join("E1");
    let (ms, result) = timed(|| {
        let store = fresh_store(&dir.join("store"), true, 256 * 1024 * 1024, false)?;
        let mut layers: Vec<(usize, nodusfs::LayerId)> = Vec::new();
        for s in 0..ctx.scale.dedup_sessions {
            let mut view = open_session_on(&store, None).map_err(|e| format!("{e}"))?;
            for t in 0..ctx.scale.transcripts {
                AgentView::write(&mut view, &format!("session-{s}/t{t:03}.md"), &dedup_body(0, s, t))
                    .map_err(|e| format!("{e}"))?;
            }
            let layer = AgentView::commit(&mut view).map_err(|e| format!("{e}"))?;
            drop(view);
            layers.push((s, layer));
        }
        let st = store.stats();
        let mut files_checked = 0u64;
        let mut bytes_checked = 0u64;
        let mut mismatches = 0u64;
        let mat_dir = dir.join("materialized");
        for (s, layer) in &layers {
            // Read-back through a fresh session over the committed layer.
            let view = open_session_on(&store, Some(layer.clone())).map_err(|e| format!("{e}"))?;
            for t in 0..ctx.scale.transcripts {
                let expect = dedup_body(0, *s, t);
                match AgentView::read(&view, &format!("session-{s}/t{t:03}.md")) {
                    Ok(got) => {
                        files_checked += 1;
                        bytes_checked += got.len() as u64;
                        if got != expect {
                            mismatches += 1;
                        }
                    }
                    Err(_) => mismatches += 1,
                }
            }
            drop(view);
            // Materialize path: the same layer exported to a real directory.
            let dest = mat_dir.join(format!("session-{s}"));
            store.materialize(layer, &dest).map_err(|e| format!("{e}"))?;
            for t in 0..ctx.scale.transcripts {
                let expect = dedup_body(0, *s, t);
                match std::fs::read(dest.join(format!("session-{s}")).join(format!("t{t:03}.md"))) {
                    Ok(got) => {
                        if got != expect {
                            mismatches += 1;
                        }
                    }
                    Err(_) => mismatches += 1,
                }
            }
            let _ = std::fs::remove_dir_all(&dest);
        }
        let logical = st.logical_bytes;
        let stored = st.disk_bytes;
        let pass = mismatches == 0 && files_checked == (ctx.scale.dedup_sessions * ctx.scale.transcripts) as u64;
        let evidence = json!({
            "sessions": ctx.scale.dedup_sessions,
            "files_per_session": ctx.scale.transcripts,
            "files_checked": files_checked,
            "bytes_checked": bytes_checked,
            "mismatches": mismatches,
            "logical_bytes": logical,
            "stored_bytes": stored,
            "stored_over_logical": round3(stored as f64 / logical.max(1) as f64),
            "store_chunks": st.chunks,
            "claim": "every committed file reads back and materializes byte-identical to its source body; dedup never loses a byte",
        });
        drop(store);
        rm_rf(&dir);
        if pass {
            Ok(evidence)
        } else {
            Err(format!("mismatches={mismatches} files_checked={files_checked}"))
        }
    });
    finish("E1", title, ms, result)
}

// ---------------------------------------------------------------- E2

/// E2: replay reconstructs a session exactly. A scripted session (writes,
/// appends, deletes) is committed; the journal is replayed into a model and
/// the model must match the committed manifest's paths, sizes, AND chunk
/// lists, then every file's bytes must read back equal to the scripted
/// content.
fn e2_replay_reconstruction(ctx: &SuiteCtx) -> CheckOut {
    let title = "replay of (open + ops) reconstructs a session exactly";
    let dir = ctx.root.join("checks").join("E2");
    let (ms, result) = timed(|| {
        let store = fresh_store(&dir.join("store"), true, 256 * 1024 * 1024, false)?;
        let mut view = open_session_on(&store, None).map_err(|e| format!("{e}"))?;
        let mut expected: BTreeMap<String, Vec<u8>> = BTreeMap::new();
        for i in 0..40usize {
            let path = format!("w{i:02}.md");
            let body = body_text(8_000_000 + i as u64, 2048);
            AgentView::write(&mut view, &path, &body).map_err(|e| format!("{e}"))?;
            expected.insert(path, body);
        }
        for i in 0..10usize {
            let path = format!("w{i:02}.md");
            let tail = body_text(9_000_000 + i as u64, 512);
            AgentView::append(&mut view, &path, &tail).map_err(|e| format!("{e}"))?;
            let mut merged = expected.get(&path).cloned().unwrap_or_default();
            merged.extend_from_slice(&tail);
            expected.insert(path, merged);
        }
        for i in 30..36usize {
            let path = format!("w{i:02}.md");
            AgentView::delete(&mut view, &path).map_err(|e| format!("{e}"))?;
            expected.remove(&path);
        }
        let layer = AgentView::commit(&mut view).map_err(|e| format!("{e}"))?;
        drop(view);

        // Replay the journal into a model: write sets chunks+size, append
        // extends (the tail-only record carries the appended bytes'
        // addresses), delete tombstones.
        let journal_path = dir.join("store").join("journal").join("ops.jsonl");
        let records = Journal::replay(&journal_path).map_err(|e| format!("{e}"))?;
        let mut model: BTreeMap<String, (Vec<String>, u64)> = BTreeMap::new();
        let mut replayed = 0u64;
        for r in &records {
            let op = r["op"].as_str().unwrap_or_default();
            match op {
                "write" => {
                    let path = r["path"].as_str().unwrap_or_default().to_string();
                    let chunks: Vec<String> = r["chunks"]
                        .as_array()
                        .map(|a| a.iter().filter_map(|c| c.as_str().map(String::from)).collect())
                        .unwrap_or_default();
                    let bytes = r["bytes"].as_u64().unwrap_or(0);
                    model.insert(path, (chunks, bytes));
                    replayed += 1;
                }
                "append" => {
                    let path = r["path"].as_str().unwrap_or_default().to_string();
                    let addrs: Vec<String> = r["chunks"]
                        .as_array()
                        .map(|a| a.iter().filter_map(|c| c.as_str().map(String::from)).collect())
                        .unwrap_or_default();
                    let bytes = r["bytes"].as_u64().unwrap_or(0);
                    let entry = model.entry(path).or_insert_with(|| (Vec::new(), 0));
                    if !addrs.is_empty() {
                        let (chunks, size) = entry;
                        let mut next = chunks.clone();
                        next.extend(addrs);
                        *size += bytes;
                        *chunks = next;
                    }
                    replayed += 1;
                }
                "delete" => {
                    let path = r["path"].as_str().unwrap_or_default().to_string();
                    model.remove(&path);
                    replayed += 1;
                }
                _ => {}
            }
        }

        let manifest = store.manifest_for(&layer).map_err(|e| format!("{e}"))?;
        let mut chunk_lists_equal = true;
        let mut sizes_equal = true;
        let mut paths_match = true;
        for e in &manifest.entries {
            match model.get(&e.path) {
                Some((chunks, size)) => {
                    if chunks != &e.chunks {
                        chunk_lists_equal = false;
                    }
                    if *size != e.size {
                        sizes_equal = false;
                    }
                }
                None => paths_match = false,
            }
        }
        if model.len() != manifest.entries.len() {
            paths_match = false;
        }

        // Byte verification: a fresh session over the committed layer reads
        // every path back equal to the scripted content.
        let view = open_session_on(&store, Some(layer)).map_err(|e| format!("{e}"))?;
        let mut bytes_verified = 0u64;
        let mut mismatches = 0u64;
        for (path, body) in &expected {
            match AgentView::read(&view, path) {
                Ok(got) => {
                    bytes_verified += got.len() as u64;
                    if got != *body {
                        mismatches += 1;
                    }
                }
                Err(_) => mismatches += 1,
            }
        }
        let pass = paths_match
            && chunk_lists_equal
            && sizes_equal
            && mismatches == 0
            && expected.len() == manifest.entries.len();
        let evidence = json!({
            "journal_records": records.len(),
            "ops_replayed": replayed,
            "model_entries": model.len(),
            "manifest_entries": manifest.entries.len(),
            "paths_match": paths_match,
            "chunk_lists_equal": chunk_lists_equal,
            "sizes_equal": sizes_equal,
            "bytes_verified": bytes_verified,
            "mismatches": mismatches,
            "claim": "the journal alone reconstructs the session's committed state (paths, sizes, chunk lists), and the bytes match the scripted ops",
        });
        drop(view);
        drop(store);
        rm_rf(&dir);
        if pass {
            Ok(evidence)
        } else {
            Err(format!(
                "paths_match={paths_match} chunks={chunk_lists_equal} sizes={sizes_equal} mismatches={mismatches}"
            ))
        }
    });
    finish("E2", title, ms, result)
}

// ---------------------------------------------------------------- E3

/// E3: drop IS teardown at the observable surface: the journal carries the
/// drop record, the open-session count returns, the base layer's content
/// stays readable through fresh references, and the uncommitted overlay is
/// gone.
fn e3_drop_release(ctx: &SuiteCtx) -> CheckOut {
    let title = "drop releases everything (journal record, overlay, references)";
    let dir = ctx.root.join("checks").join("E3");
    let (ms, result) = timed(|| {
        let store = fresh_store(&dir.join("store"), true, 256 * 1024 * 1024, false)?;
        // Seed a base layer with 3 files.
        let seed = dir.join("seed");
        std::fs::create_dir_all(seed.join("base")).map_err(|e| e.to_string())?;
        let seed_bodies: Vec<(String, Vec<u8>)> = (0..3)
            .map(|i| (format!("base/{i}.md"), body_text(10_000_000 + i, 2048)))
            .collect();
        for (path, body) in &seed_bodies {
            std::fs::write(seed.join(path), body).map_err(|e| e.to_string())?;
        }
        let base = store.seal_snapshot(&seed).map_err(|e| format!("{e}"))?;
        let _ = std::fs::remove_dir_all(&seed);

        let mut view = open_session_on(&store, Some(base.clone())).map_err(|e| format!("{e}"))?;
        for i in 0..5usize {
            AgentView::write(&mut view, &format!("uncommitted/{i}.md"), &body_text(11_000_000 + i as u64, 1024))
                .map_err(|e| format!("{e}"))?;
        }
        let open_before = store.stats().sessions_open;
        drop(view);
        let open_after = store.stats().sessions_open;

        // The journal must carry the drop record for the session that opened.
        let journal_path = dir.join("store").join("journal").join("ops.jsonl");
        let records = Journal::replay(&journal_path).map_err(|e| format!("{e}"))?;
        let drop_record = records.iter().rev().find(|r| r["op"] == "drop").cloned();
        let session_of_drop = drop_record
            .as_ref()
            .and_then(|r| r["session"].as_str())
            .unwrap_or_default()
            .to_string();
        let had_open_before_drop = {
            let mut seen_open = false;
            for r in &records {
                if r["op"] == "open" && r["session"].as_str().unwrap_or_default() == session_of_drop {
                    seen_open = true;
                }
                if r["op"] == "drop" && r["session"].as_str().unwrap_or_default() == session_of_drop {
                    break;
                }
            }
            seen_open
        };

        // References intact: a fresh session over the base reads all 3 files.
        let view = open_session_on(&store, Some(base)).map_err(|e| format!("{e}"))?;
        let mut base_files_verified = 0u64;
        let mut base_mismatches = 0u64;
        for (path, body) in &seed_bodies {
            match AgentView::read(&view, path) {
                Ok(got) => {
                    if got == *body {
                        base_files_verified += 1;
                    } else {
                        base_mismatches += 1;
                    }
                }
                Err(_) => base_mismatches += 1,
            }
        }
        // The uncommitted overlay is gone.
        let uncommitted_invisible = (0..5usize).all(|i| {
            AgentView::stat(&view, &format!("uncommitted/{i}.md")).is_none()
        });
        let pass = open_before == 1
            && open_after == 0
            && drop_record.is_some()
            && had_open_before_drop
            && base_mismatches == 0
            && base_files_verified == 3
            && uncommitted_invisible;
        let evidence = json!({
            "sessions_open_before_drop": open_before,
            "sessions_open_after_drop": open_after,
            "drop_record_found": drop_record.is_some(),
            "drop_record": drop_record,
            "base_files_verified": base_files_verified,
            "base_mismatches": base_mismatches,
            "uncommitted_invisible": uncommitted_invisible,
            "claim": "the drop journaled, the session count returned, the base layer's references stayed valid, and the uncommitted overlay is invisible",
        });
        drop(view);
        drop(store);
        rm_rf(&dir);
        if pass {
            Ok(evidence)
        } else {
            Err(format!(
                "open {open_before}->{open_after} drop_record={} base={base_files_verified}/3 uncommitted_invisible={uncommitted_invisible}",
                drop_record.is_some()
            ))
        }
    });
    finish("E3", title, ms, result)
}

// ---------------------------------------------------------------- E5

/// E5: the RAM tier caps exactly at budget. A working set far larger than a
/// tiny budget is swept twice; resident bytes are polled after every read
/// and must never exceed the budget, with real evictions along the way.
fn e5_ram_budget_cap(ctx: &SuiteCtx) -> CheckOut {
    let title = "the RAM tier caps exactly at budget";
    let dir = ctx.root.join("checks").join("E5");
    let (ms, result) = timed(|| {
        let store = fresh_store(&dir.join("store"), false, 512 * 1024, false)?;
        let seed = dir.join("seed");
        std::fs::create_dir_all(&seed).map_err(|e| e.to_string())?;
        let files = 96usize;
        for i in 0..files {
            std::fs::write(seed.join(format!("f{i:02}.bin")), body_text(12_000_000 + i as u64, 64 * 1024))
                .map_err(|e| e.to_string())?;
        }
        let layer = store.seal_snapshot(&seed).map_err(|e| format!("{e}"))?;
        let _ = std::fs::remove_dir_all(&seed);
        let view = open_session_on(&store, Some(layer)).map_err(|e| format!("{e}"))?;

        let budget = 512 * 1024u64;
        let mut peak: u64 = 0;
        let mut violations = 0u64;
        let mut reads = 0u64;
        let poll = |peak: &mut u64, violations: &mut u64, store: &NodusStore| {
            let rb = store.stats().ram_bytes;
            if rb > *peak {
                *peak = rb;
            }
            if rb > budget {
                *violations += 1;
            }
        };
        poll(&mut peak, &mut violations, &store);
        for _ in 0..2 {
            for i in 0..files {
                let _ = AgentView::read(&view, &format!("f{i:02}.bin"));
                reads += 1;
                poll(&mut peak, &mut violations, &store);
            }
        }
        let st = store.stats();
        let pass = violations == 0 && st.ram_evictions > 0 && peak <= budget && peak > 0;
        let evidence = json!({
            "budget_bytes": budget,
            "peak_ram_bytes": peak,
            "violations": violations,
            "evictions": st.ram_evictions,
            "reads": reads,
            "working_set_files": files,
            "working_set_bytes": files as u64 * 64 * 1024,
            "claim": "resident bytes never exceeded the budget across the sweep and eviction was real (demotion to disk, never loss)",
        });
        drop(view);
        drop(store);
        rm_rf(&dir);
        if pass {
            Ok(evidence)
        } else {
            Err(format!("peak={peak} budget={budget} violations={violations} evictions={}", st.ram_evictions))
        }
    });
    finish("E5", title, ms, result)
}

fn finish(id: &'static str, title: &'static str, ms: u64, result: Result<Value, String>) -> CheckOut {
    match result {
        Ok(evidence) => CheckOut { id, title, status: "pass", evidence, ms },
        Err(reason) => CheckOut {
            id,
            title,
            status: "fail",
            evidence: json!({ "reason": reason }),
            ms,
        },
    }
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixture::Scale;

    fn test_ctx(root: &Path) -> SuiteCtx {
        SuiteCtx {
            root: root.to_path_buf(),
            small_tree: root.join("small"),
            big_tree: root.join("big"),
            scale: Scale::smoke(),
        }
    }

    #[test]
    fn e1_e2_e3_e5_pass_on_a_fresh_store() {
        let dir = tempfile::tempdir().unwrap();
        let ctx = test_ctx(dir.path());
        std::fs::create_dir_all(&ctx.small_tree).unwrap();
        std::fs::create_dir_all(&ctx.big_tree).unwrap();
        crate::fixture::build_transcript_tree(&ctx.small_tree, 20);
        for i in 0..8 {
            std::fs::write(ctx.big_tree.join(format!("f{i}.dat")), vec![7u8; 1024]).unwrap();
        }
        let checks = run_all(&ctx);
        let by_id: BTreeMap<String, String> = checks
            .iter()
            .map(|c| (c.id.to_string(), c.status.to_string()))
            .collect();
        // E4 runs the crash parent and child here too: it must pass at smoke
        // window size.
        assert_eq!(by_id.get("E1").map(String::as_str), Some("pass"), "E1: {:?}", checks.iter().find(|c| c.id == "E1").unwrap().evidence);
        assert_eq!(by_id.get("E2").map(String::as_str), Some("pass"), "E2: {:?}", checks.iter().find(|c| c.id == "E2").unwrap().evidence);
        assert_eq!(by_id.get("E3").map(String::as_str), Some("pass"), "E3: {:?}", checks.iter().find(|c| c.id == "E3").unwrap().evidence);
        assert_eq!(by_id.get("E4").map(String::as_str), Some("pass"), "E4: {:?}", checks.iter().find(|c| c.id == "E4").unwrap().evidence);
        assert_eq!(by_id.get("E5").map(String::as_str), Some("pass"), "E5: {:?}", checks.iter().find(|c| c.id == "E5").unwrap().evidence);
    }
}
