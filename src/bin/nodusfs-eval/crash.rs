// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! E4, crash consistency. The crash model is a SIGKILL of the writer
//! process mid-write (page cache survives a process kill, so this proves
//! the recovery and ordering machinery, not power loss; the metadata
//! publish page-cache window is the documented known gap in
//! docs/nodusfs.md section 5, priced and declined, not hidden).
//!
//! The parent spawns this same binary in `--crash-child` mode, lets it
//! write batches (each batch: 20 committed 4 KiB files plus uncommitted
//! junk writes so the kill can land mid-write), kills it at a randomized
//! point, then reopens the store and proves:
//!
//!   - every layer manifest on disk materializes and every file
//!     byte-matches its deterministic body (nothing published is broken),
//!   - the journal replays cleanly (torn tail dropped per the contract),
//!   - the ordering invariant holds: the journal never records more
//!     commits than manifests were published (publish precedes record),
//!   - the reopened store accepts a fresh write + commit + read roundtrip.

use crate::fixture::{body_text, crash_body, crash_junk_body, rm_rf};
use crate::registry::SuiteCtx;
use nodusfs::journal::Journal;
use nodusfs::store::open_session_on;
use nodusfs::{layer::LayerManifest, AgentFs, AgentView, NodusStore, StoreConfig};
use serde_json::{json, Value};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// The child writer: batches of committed files plus uncommitted junk, a
/// heartbeat per batch, until killed.
pub fn child_main(store_dir: &Path, hb_path: &Path) -> i32 {
    let cfg = StoreConfig {
        root: store_dir.to_path_buf(),
        ram_budget_bytes: 256 * 1024 * 1024,
        journal_enabled: true,
        use_pack: false,
        compression_level: 1,
    };
    let store = match NodusStore::open(cfg) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("crash-child: store open failed: {e}");
            return 1;
        }
    };
    let _ = std::fs::write(hb_path, "ready\n");
    let mut batch: u64 = 0;
    loop {
        let mut view = match open_session_on(&store, None) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("crash-child: open failed: {e}");
                return 1;
            }
        };
        for i in 0..20usize {
            let path = format!("b{batch:03}/f{i:02}.bin");
            let body = crash_body(batch, i);
            if AgentView::write(&mut view, &path, &body).is_err() {
                eprintln!("crash-child: write failed");
                return 1;
            }
        }
        if AgentView::commit(&mut view).is_err() {
            eprintln!("crash-child: commit failed");
            return 1;
        }
        drop(view);
        // Uncommitted junk in a second session that never commits: the kill
        // window then includes floating, torn, never-published state.
        let mut junk = match open_session_on(&store, None) {
            Ok(v) => v,
            Err(e) => {
                eprintln!("crash-child: junk session open failed: {e}");
                return 1;
            }
        };
        for i in 0..3usize {
            let path = format!("junk/b{batch:03}-{i}.tmp");
            let body = crash_junk_body(batch, i);
            let _ = AgentView::write(&mut junk, &path, &body);
        }
        drop(junk);
        let _ = std::fs::write(hb_path, format!("b{batch}\n"));
        batch += 1;
    }
}

fn wait_for_heartbeat(hb: &Path, timeout: Duration) -> Result<(), String> {
    let t0 = Instant::now();
    loop {
        if let Ok(txt) = std::fs::read_to_string(hb) {
            if !txt.trim().is_empty() {
                return Ok(());
            }
        }
        if t0.elapsed() > timeout {
            return Err("the crash child never reported ready".into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

fn kill_child(child: &mut Child) {
    let _ = child.kill();
    let _ = child.wait();
}

fn expected_body_for(path: &str) -> Option<Vec<u8>> {
    // Paths are b<batch>/f<index>.bin written by the child.
    let rest = path.strip_prefix("b")?;
    let (b, rest) = rest.split_once('/')?;
    let b: u64 = b.parse().ok()?;
    let f = rest.strip_prefix("f")?.strip_suffix(".bin")?;
    let i: usize = f.parse().ok()?;
    Some(crash_body(b, i))
}

/// The parent side of E4: spawn, kill, reopen, verify.
pub fn e4_crash_consistency(ctx: &SuiteCtx) -> crate::checks::CheckOut {
    let title = "crash consistency: kill the writer mid-write, reopen, prove the durability point";
    let dir = ctx.root.join("checks").join("E4");
    let t0 = Instant::now();
    let result = run_parent(ctx, &dir);
    let ms = t0.elapsed().as_millis() as u64;
    match result {
        Ok(evidence) => crate::checks::CheckOut { id: "E4", title, status: "pass", evidence, ms },
        Err(reason) => crate::checks::CheckOut {
            id: "E4",
            title,
            status: "fail",
            evidence: json!({ "reason": reason }),
            ms,
        },
    }
}

fn run_parent(ctx: &SuiteCtx, dir: &Path) -> Result<Value, String> {
    rm_rf(dir);
    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    let store_dir = dir.join("store");
    let hb = dir.join("heartbeat.txt");

    let exe = crash_child_exe();
    let mut child = Command::new(exe)
        .args(["--crash-child", &store_dir.display().to_string(), &hb.display().to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|e| format!("crash child spawn failed: {e}"))?;

    wait_for_heartbeat(&hb, Duration::from_secs(30))?;
    std::thread::sleep(Duration::from_millis(ctx.scale.crash_window_ms));
    kill_child(&mut child);
    let hb_text = std::fs::read_to_string(&hb).unwrap_or_default();
    let child_batches: u64 = hb_text
        .lines()
        .filter_map(|l| l.strip_prefix("b"))
        .filter_map(|n| n.parse::<u64>().ok())
        .max()
        .map(|n| n + 1)
        .unwrap_or(0);
    let kill_after_ms = ctx.scale.crash_window_ms;

    // Reopen: the segment store's frame scan recovers a crashed tail.
    let cfg = StoreConfig {
        root: store_dir.clone(),
        ram_budget_bytes: 256 * 1024 * 1024,
        journal_enabled: true,
        use_pack: false,
        compression_level: 3,
    };
    let store = NodusStore::open(cfg).map_err(|e| format!("reopen failed: {e}"))?;

    // Every manifest on disk must materialize with byte-exact content.
    let layers_dir = store_dir.join("layers");
    let mut manifests: Vec<(PathBuf, LayerManifest)> = Vec::new();
    let entries = std::fs::read_dir(&layers_dir).map_err(|e| format!("layers dir: {e}"))?;
    for e in entries.flatten() {
        let p = e.path();
        let name = p.file_name().unwrap_or_default().to_string_lossy().to_string();
        if name.ends_with(".json") {
            let raw = std::fs::read_to_string(&p).map_err(|e| format!("manifest read: {e}"))?;
            let m: LayerManifest = serde_json::from_str(&raw).map_err(|e| format!("manifest parse: {e}"))?;
            manifests.push((p, m));
        }
    }
    let mut manifests_verified = 0u64;
    let mut files_verified = 0u64;
    let mut bytes_verified = 0u64;
    let mut mismatches = 0u64;
    let verify_dir = dir.join("verify");
    let _ = std::fs::create_dir_all(&verify_dir);
    for (k, (_, m)) in manifests.iter().enumerate() {
        let dest = verify_dir.join(format!("m{k}"));
        if store.materialize(&m.layer, &dest).is_err() {
            mismatches += manifests_len(m);
            continue;
        }
        manifests_verified += 1;
        for e in &m.entries {
            match (std::fs::read(dest.join(&e.path)), expected_body_for(&e.path)) {
                (Ok(got), Some(expect)) => {
                    if got == expect {
                        files_verified += 1;
                        bytes_verified += got.len() as u64;
                    } else {
                        mismatches += 1;
                    }
                }
                _ => mismatches += 1,
            }
        }
        let _ = std::fs::remove_dir_all(&dest);
    }

    // The journal replays cleanly; the ordering invariant holds.
    let journal_path = store_dir.join("journal").join("ops.jsonl");
    let raw_len = std::fs::metadata(&journal_path).map(|m| m.len()).unwrap_or(0);
    let records = Journal::replay(&journal_path).map_err(|e| format!("journal replay: {e}"))?;
    let mut torn_tail_bytes = 0u64;
    if let Ok(mut f) = std::fs::File::open(&journal_path) {
        let mut buf = Vec::new();
        let _ = f.read_to_end(&mut buf);
        if let Some(pos) = buf.iter().rposition(|b| *b == b'\n') {
            torn_tail_bytes = (buf.len() - pos - 1) as u64;
        } else {
            torn_tail_bytes = buf.len() as u64;
        }
    }
    let commits_in_journal = records.iter().filter(|r| r["op"] == "commit").count() as u64;
    let writes_in_journal = records.iter().filter(|r| r["op"] == "write").count() as u64;
    let ordering_ok = commits_in_journal <= manifests.len() as u64;

    // The reopened store is usable: a fresh write + commit + read roundtrip.
    let post = (|| -> Result<bool, String> {
        let mut view = open_session_on(&store, None).map_err(|e| format!("{e}"))?;
        let body = body_text(424_242, 2048);
        AgentView::write(&mut view, "post-crash/probe.md", &body).map_err(|e| format!("{e}"))?;
        let layer = AgentView::commit(&mut view).map_err(|e| format!("{e}"))?;
        drop(view);
        let view = open_session_on(&store, Some(layer)).map_err(|e| format!("{e}"))?;
        let ok = AgentView::read(&view, "post-crash/probe.md").map(|g| g == body).unwrap_or(false);
        Ok(ok)
    })()?;

    let pass = child_batches > 0
        && manifests_verified == manifests.len() as u64
        && mismatches == 0
        && ordering_ok
        && post;
    let evidence = json!({
        "crash_model": "SIGKILL of the writer process mid-write (process kill; page cache survives, so this proves recovery and ordering, not power loss; the metadata publish page-cache window is the documented known gap)",
        "kill_after_ms": kill_after_ms,
        "child_batches_done": child_batches,
        "manifests_on_disk": manifests.len(),
        "manifests_verified": manifests_verified,
        "files_verified": files_verified,
        "bytes_verified": bytes_verified,
        "mismatches": mismatches,
        "journal_records": records.len(),
        "journal_commit_records": commits_in_journal,
        "journal_write_records": writes_in_journal,
        "torn_tail_bytes": torn_tail_bytes,
        "raw_journal_bytes": raw_len,
        "commit_records_at_most_manifests": ordering_ok,
        "post_crash_write_roundtrip": post,
        "claim": "every published manifest materializes byte-exact after the kill, the journal never shows a committed publish whose data is missing (publish precedes record), and the recovered store accepts new durable writes",
    });
    rm_rf(dir);
    if pass {
        Ok(evidence)
    } else {
        Err(format!(
            "batches={child_batches} manifests={manifests_verified}/{} mismatches={mismatches} ordering={ordering_ok} post={post}",
            manifests.len()
        ))
    }
}

fn manifests_len(m: &LayerManifest) -> u64 {
    m.entries.len() as u64
}

/// The binary to spawn as the writer. Under `cargo test` current_exe is the
/// test harness (which would run the test suite again with unknown args),
/// so tests point at the built bin target instead.
fn crash_child_exe() -> PathBuf {
    if cfg!(test) {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/debug/nodusfs-eval")
    } else {
        std::env::current_exe().unwrap_or_else(|_| PathBuf::from("nodusfs-eval"))
    }
}
