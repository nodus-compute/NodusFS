// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! The NodusFS benchmark harness (docs/nodusfs.md §8): agent-real workloads
//! run against NodusFS and against general-purpose baselines on the same
//! box, in the same process, in the same run — APFS, a user-level RAM disk,
//! and git's worktree/clone flows. Every output row lands in the results
//! JSON with its honesty label and the device's ambient load at run time.
//!
//! Run order is deliberate and recorded: baselines run FIRST, then the FS
//! phases, so a comparison can never lean on FS-warmed page cache.
//!
//!   cargo run --release -p nodusfs --bin nodusfs-bench -- --quick --out bench/results/nodusfs.json

use nodusfs::chunk;
use nodusfs::store::open_session_on;
use nodusfs::{AgentFs, AgentView, NodusStore, StoreConfig};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Instant;

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let quick = args.iter().any(|a| a == "--quick");
    let gc_only = args.iter().any(|a| a == "--gc-only");
    let posix_dir = args
        .iter()
        .position(|a| a == "--posix-dir")
        .and_then(|i| args.get(i + 1))
        .map(PathBuf::from);
    let out_path = args
        .iter()
        .position(|a| a == "--out")
        .and_then(|i| args.get(i + 1))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("bench/results/nodusfs.json"));

    let scale = Scale::quick(quick);
    let started = Instant::now();
    eprintln!("nodusfs-bench: quick={quick} scale={scale:?}");

    let mut report = json!({
        "meta": {
            "host": hostname(),
            "ts": iso_now(),
            "label": "measured",
            "quick": quick,
            "order": ["baselines", "nodusfs"],
            "notes": [
                "cold-page cache control on macOS requires root; warm steady-state is the measured regime and is labeled as such",
                "overlayfs is not measurable on this device (no FUSE, no Docker); the Linux/mini lane row carries the honest gap",
            ],
        },
        "ambient": ambient(),
    });

    // The shared fixture tree: agent-context shape (§8).
    let work = std::env::temp_dir().join(format!(
        "nodusfs-bench-{}-{}",
        std::process::id(),
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs()
    ));
    std::fs::create_dir_all(&work).unwrap();

    if gc_only {
        // The standalone gc campaign (one lane, one machine, quiet): the W9
        // row plus the ambient snapshot, nothing else runs.
        report["nodusfs"] = json!({});
        report["nodusfs"]["w9_gc"] = gc_lane(&work);
        report["meta"]["wall_seconds"] = json!(started.elapsed().as_secs_f64());
        std::fs::write(&out_path, serde_json::to_string_pretty(&report).unwrap()).unwrap();
        eprintln!("nodusfs-bench: wrote {}", out_path.display());
        println!("{}", serde_json::to_string_pretty(&report["nodusfs"]["w9_gc"]).unwrap());
        let _ = std::fs::remove_dir_all(&work);
        return;
    }

    let tree = work.join("tree");
    build_fixture_tree(&tree, &scale);
    let big = work.join("big-tree");
    build_big_tree(&big, scale.w2_files);

    // ---- baselines first -------------------------------------------------
    report["baselines"] = json!({});
    if let Some(pd) = &posix_dir {
        // The portable row set against an arbitrary mounted POSIX path —
        // the JuiceFS comparison row's harness (the mini mounts JuiceFS
        // with a SQLite backend and passes the mount point here).
        run_posix_dir_baselines(&mut report, pd, &tree, &big, &scale);
    }
    run_apfs_baselines(&mut report, &work, &tree, &big, &scale);
    run_ramdisk_baselines(&mut report, &work, &tree, &scale);
    run_git_baselines(&mut report, &work, &tree, &big, &scale);

    // ---- nodusfs ----------------------------------------------------------
    report["nodusfs"] = json!({});
    run_nodusfs_phases(&mut report, &work, &tree, &big, &scale);

    report["meta"]["wall_seconds"] = json!(started.elapsed().as_secs_f64());

    // Persist the claims into the automation's trend store when the sweep
    // points us at it (NODUSFS_TREND_STORE) — the nightly detector then
    // watches the FS metrics like any other (regression = a detection event).
    if let Ok(trend_path) = std::env::var("NODUSFS_TREND_STORE") {
        if !trend_path.is_empty() {
            append_trend_rows(&trend_path, &report);
        }
    }
    if let Some(parent) = out_path.parent() {
        std::fs::create_dir_all(parent).unwrap();
    }
    std::fs::write(&out_path, serde_json::to_string_pretty(&report).unwrap()).unwrap();
    eprintln!("nodusfs-bench: wrote {}", out_path.display());
    print_summary(&report);
    let _ = std::fs::remove_dir_all(&work);
}

fn append_trend_rows(trend_path: &str, report: &Value) {
    let n = &report["nodusfs"];
    let rows: Vec<(String, f64, &str)> = vec![
        ("nodusfs.w1_session_boot_warm_p50_us".into(), n["w1"]["open_session_warm_p50_us"].as_f64().unwrap_or(0.0), "us"),
        ("nodusfs.w2_materialize_p50_us".into(), n["w2"]["materialize_p50_us"].as_f64().unwrap_or(0.0), "us"),
        ("nodusfs.w3_context_read_p50_ns".into(), n["w3"]["read_p50_ns"].as_f64().unwrap_or(0.0), "ns"),
        ("nodusfs.w4_write_ops_per_s".into(), n["w4"]["write_ops_per_s"].as_f64().unwrap_or(0.0), "ops/s"),
        ("nodusfs.w4_write_ops_per_s_level1".into(), n["w4"]["write_ops_per_s_compression_level1"].as_f64().unwrap_or(0.0), "ops/s"),
        ("nodusfs.w4b_growing_append_ops_per_s".into(), n["w4b"]["growing_append_ops_per_s"].as_f64().unwrap_or(0.0), "ops/s"),
        ("nodusfs.w5_dedup_ratio".into(), n["w5"]["dedup_ratio_by_bytes"].as_f64().unwrap_or(0.0), "ratio"),
        ("nodusfs.w7_teardown_us".into(), n["w7"]["per_session_us"].as_f64().unwrap_or(0.0), "us"),
    ];
    if let Some(parent) = std::path::Path::new(trend_path).parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(trend_path) {
        use std::io::Write;
        for (metric, value, unit) in rows {
            let row = json!({
                "ts": iso_now(), "run_id": format!("nodusfs-{}", std::process::id()),
                "head_sha": "bench", "family": "nodusfs", "metric": metric,
                "value": value, "unit": unit, "honesty": "measured",
                "source": "bench/results/nodusfs.json", "absent_reason": null,
            });
            let _ = writeln!(f, "{row}");
        }
    }
}

fn print_summary(report: &Value) {
    println!("== NodusFS bench summary (labels: measured) ==");
    if let Some(a) = report["ambient"].as_object() {
        println!("ambient: swap={} ", a.get("swap").and_then(|v| v.as_str()).unwrap_or("?"));
    }
    for family in ["baselines", "nodusfs"] {
        println!("-- {family}");
        if let Some(obj) = report[family].as_object() {
            for (backend, phases) in obj {
                println!("  {backend}:");
                if let Some(p) = phases.as_object() {
                    for (k, v) in p {
                        println!("    {k} = {v}");
                    }
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Scale {
    w4_files: usize,
    w4b_appends: usize,
    w2_files: usize,
    w5_sessions: usize,
    w3_iters: usize,
}

impl Scale {
    fn quick(quick: bool) -> Scale {
        if quick {
            Scale { w4_files: 2_000, w4b_appends: 800, w2_files: 1_000, w5_sessions: 8, w3_iters: 200 }
        } else {
            Scale { w4_files: 5_000, w4b_appends: 2_400, w2_files: 2_000, w5_sessions: 8, w3_iters: 400 }
        }
    }
}

// ---------------------------------------------------------------- fixtures

fn fill(seed: u64, len: usize) -> Vec<u8> {
    // xorshift64: deterministic, cheap. The seed is scrambled first — a raw
    // `seed | 1` collapses even/odd pairs into one stream (measured the hard
    // way: the fixture halves silently collided).
    let mut x = seed
        .wrapping_mul(0x9E3779B97F4A7C15)
        .wrapping_add(0x7F4A7C159E3779B9)
        | 1;
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        out.push((x % 251) as u8 + 1);
    }
    out
}

/// The W2 fixture: `n` files of 6 KiB (the ~12 MB checkout shape).
fn build_big_tree(big: &Path, n: usize) {
    std::fs::create_dir_all(big).unwrap();
    for i in 0..n {
        std::fs::write(big.join(format!("f{i:05}.dat")), body_text(20000 + i as u64, 6144)).unwrap();
    }
}

fn body_text(seed: u64, len: usize) -> Vec<u8> {
    let raw = fill(seed, len);
    raw.iter().map(|b| if *b < 32 { b'x' } else { *b }).collect()
}

/// The agent-context fixture: 20 context files + 200 transcript files with
/// a controlled dedup shape (20 distinct bodies, 90% shared per transcript).
fn build_fixture_tree(tree: &Path, scale: &Scale) {
    std::fs::create_dir_all(tree.join("transcript")).unwrap();
    std::fs::create_dir_all(tree.join("context")).unwrap();
    for i in 0..10usize {
        let size = match i {
            0 => 4096,
            1..=10 => 2048,
            _ => 8192,
        };
        std::fs::write(tree.join("context").join(format!("ctx-{i:02}.md")), body_text(1000 + i as u64, size)).unwrap();
    }
    for t in 0..200usize {
        let shared = body_text(5000 + (t % 20) as u64, 2048 - 128);
        let unique = body_text(90000 + t as u64, 128);
        let mut v = shared;
        v.extend_from_slice(&unique);
        std::fs::write(tree.join("transcript").join(format!("t{t:03}.md")), v).unwrap();
    }
    let _ = scale;
}

// ---------------------------------------------------------------- helpers

fn time_ns<F: FnMut()>(mut f: F) -> u64 {
    let t = Instant::now();
    f();
    t.elapsed().as_nanos() as u64
}

fn percentile(mut v: Vec<u64>, p: f64) -> u64 {
    v.sort_unstable();
    if v.is_empty() {
        return 0;
    }
    let idx = (((v.len() as f64) * p).ceil() as usize).saturating_sub(1).min(v.len() - 1);
    v[idx]
}

fn rss_kb() -> u64 {
    Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

fn hostname() -> String {
    std::fs::read_to_string("/etc/hostname")
        .ok()
        .or_else(|| Command::new("hostname").output().ok().map(|o| String::from_utf8(o.stdout).unwrap_or_default().trim().to_string()))
        .unwrap_or_else(|| "unknown".into())
}

fn iso_now() -> String {
    // ISO-ish timestamp without external crates.
    let d = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
    format!("epoch+{}ms", d.as_millis())
}

fn ambient() -> Value {
    let load = Command::new("uptime").output().ok().map(|o| String::from_utf8(o.stdout).unwrap_or_default()).unwrap_or_default();
    let swap = Command::new("sysctl").arg("vm.swapusage").output().ok().map(|o| String::from_utf8(o.stdout).unwrap_or_default()).unwrap_or_default();
    json!({
        "load_sample": load.trim(),
        "swap": swap.trim(),
        "rss_kb_at_start": rss_kb(),
        "label": "measured",
    })
}

fn du_sk(path: &Path) -> u64 {
    Command::new("du").args(["-sk", &path.display().to_string()]).output().ok().and_then(|o| {
        String::from_utf8(o.stdout).ok().and_then(|s| s.split_whitespace().next().and_then(|x| x.parse().ok()))
    }).unwrap_or(0)
}

fn sh(cmd: &str, args: &[&str], cwd: &Path) -> bool {
    Command::new(cmd).args(args).current_dir(cwd).output().map(|o| o.status.success()).unwrap_or(false)
}

// ---------------------------------------------------------------- baselines

/// The SAME workload rows against any mounted POSIX filesystem (JuiceFS,
/// NFS, btrfs, whatever the lane provides). Runs after copying the fixture
/// onto the target so the row measures the target FS, not the fixture's
/// source device.
fn run_posix_dir_baselines(report: &mut Value, root: &Path, tree: &Path, big: &Path, scale: &Scale) {
    let b = report["baselines"].as_object_mut().unwrap();
    let local_tree = root.join("nodusfs-bench-tree");
    let _ = std::fs::remove_dir_all(&local_tree);
    let copy_t = time_ns(|| {
        let _ = Command::new("cp").args(["-R", &tree.display().to_string(), &local_tree.display().to_string()]).output();
    });
    let mut read_times = Vec::new();
    let ctx_files: Vec<PathBuf> = (0..10)
        .map(|i| local_tree.join("context").join(format!("ctx-{i:02}.md")))
        .collect();
    for _ in 0..scale.w3_iters {
        for f in &ctx_files {
            let f = f.clone();
            read_times.push(time_ns(|| {
                let _ = std::fs::read(&f);
            }));
        }
    }
    let w4dir = root.join("nodusfs-bench-w4");
    std::fs::create_dir_all(&w4dir).unwrap();
    let mut write_times = Vec::new();
    for i in 0..scale.w4_files {
        let p = w4dir.join(format!("f{i:05}.md"));
        let data = body_text(7000 + i as u64, 2048);
        write_times.push(time_ns(|| {
            let _ = std::fs::write(&p, &data);
        }));
    }
    let mut append_times = Vec::new();
    for i in 0..scale.w4_files {
        let p = w4dir.join(format!("f{i:05}.md"));
        let data = body_text(8000 + i as u64, 512);
        append_times.push(time_ns(|| {
            if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&p) {
                let _ = f.write_all(&data);
            }
        }));
    }
    let big_copy = {
        let dst = root.join("nodusfs-bench-big");
        let _ = std::fs::remove_dir_all(&dst);
        time_ns(|| {
            let _ = Command::new("cp").args(["-R", &big.display().to_string(), &dst.display().to_string()]).output();
        })
    };
    let _ = std::fs::remove_dir_all(&w4dir);
    let _ = std::fs::remove_dir_all(&local_tree);
    let _ = std::fs::remove_dir_all(root.join("nodusfs-bench-big"));
    b["posix_dir"] = json!({
        "mount": root.display().to_string(),
        "w1_tree_copy_p50_us": copy_t / 1000,
        "w2_bigtree_copy_p50_us": big_copy / 1000,
        "w3_context_read_p50_us": percentile(read_times.clone(), 0.5) / 1000,
        "w3_context_read_p95_us": percentile(read_times, 0.95) / 1000,
        "w4_write_ops_per_s": scale.w4_files as f64 / (write_times.iter().sum::<u64>() as f64 / 1e9),
        "w4_append_ops_per_s": scale.w4_files as f64 / (append_times.iter().sum::<u64>() as f64 / 1e9),
        "label": "measured",
    });
}


fn run_apfs_baselines(report: &mut Value, work: &Path, tree: &Path, big: &Path, scale: &Scale) {
    let b = &mut report["baselines"];

    // W1 boot equivalent on APFS: materialize the tree (cp -c = APFS clone;
    // cp -R = full copy). Timed per op, cleaned up between runs.
    let mut clone_times = Vec::new();
    let mut copy_times = Vec::new();
    for i in 0..10 {
        let dst = work.join(format!("apfs-clone-{i}"));
        let t = time_ns(|| {
            let _ = Command::new("cp").args(["-cR", &tree.display().to_string(), &dst.display().to_string()]).output();
        });
        clone_times.push(t);
        let _ = std::fs::remove_dir_all(&dst);
        let dst2 = work.join(format!("apfs-copy-{i}"));
        let t = time_ns(|| {
            let _ = Command::new("cp").args(["-R", &tree.display().to_string(), &dst2.display().to_string()]).output();
        });
        copy_times.push(t);
        let _ = std::fs::remove_dir_all(&dst2);
    }
    // W3 first-token on APFS (warm page cache — labeled).
    let mut read_times = Vec::new();
    let ctx_files: Vec<PathBuf> = (0..10)
        .map(|i| tree.join("context").join(format!("ctx-{i:02}.md")))
        .collect();
    for _ in 0..scale.w3_iters {
        for f in &ctx_files {
            let f = f.clone();
            read_times.push(time_ns(|| {
                let _ = std::fs::read(&f);
            }));
        }
    }
    // W4 small-file writes on APFS.
    let mut write_times = Vec::new();
    let w4dir = work.join("apfs-w4");
    std::fs::create_dir_all(&w4dir).unwrap();
    for i in 0..scale.w4_files {
        let p = w4dir.join(format!("f{i:05}.md"));
        let data = body_text(7000 + i as u64, 2048);
        write_times.push(time_ns(|| {
            let _ = std::fs::write(&p, &data);
        }));
    }
    // Appends: open in append mode, write 512 B.
    let mut append_times = Vec::new();
    for i in 0..scale.w4_files {
        let p = w4dir.join(format!("f{i:05}.md"));
        let data = body_text(8000 + i as u64, 512);
        append_times.push(time_ns(|| {
            if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&p) {
                let _ = f.write_all(&data);
            }
        }));
    }
    // W4b growing-file appends on APFS: one file appended N times. The
    // append syscall is O(append) by construction, so this is the
    // head-to-head target for the tail-only path (the rechunk path pays
    // O(file) per op on the same shape).
    let grow_path = w4dir.join("growing.log");
    std::fs::write(&grow_path, body_text(91000, 2048)).unwrap();
    let mut grow_times = Vec::new();
    for i in 0..scale.w4b_appends {
        let data = body_text(82000 + i as u64, 512);
        grow_times.push(time_ns(|| {
            if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&grow_path) {
                let _ = f.write_all(&data);
            }
        }));
    }
    // W2 materialize-equivalent on the big tree: full copy (cp -R) and
    // APFS clone (cp -c), timed per op.
    let mut big_copy_times = Vec::new();
    let mut big_clone_times = Vec::new();
    for i in 0..3 {
        let dst = work.join(format!("apfs-big-copy-{i}"));
        let t = time_ns(|| {
            let _ = Command::new("cp").args(["-R", &big.display().to_string(), &dst.display().to_string()]).output();
        });
        big_copy_times.push(t);
        let _ = std::fs::remove_dir_all(&dst);
        let dst = work.join(format!("apfs-big-clone-{i}"));
        let t = time_ns(|| {
            let _ = Command::new("cp").args(["-cR", &big.display().to_string(), &dst.display().to_string()]).output();
        });
        big_clone_times.push(t);
        let _ = std::fs::remove_dir_all(&dst);
    }
    // Widen: tar-extract/restore (the archive-restore sandbox-boot shape)
    // on the big tree — tar once, then time extractions.
    let tarball = work.join("big.tar");
    let _ = Command::new("tar").args(["-cf", &tarball.display().to_string(), "-C", &big.display().to_string(), "."]).output();
    let mut tar_times = Vec::new();
    for i in 0..3 {
        let dst = work.join(format!("tar-out-{i}"));
        std::fs::create_dir_all(&dst).unwrap();
        let t = time_ns(|| {
            let _ = Command::new("tar").args(["-xf", &tarball.display().to_string(), "-C", &dst.display().to_string()]).output();
        });
        tar_times.push(t);
        let _ = std::fs::remove_dir_all(&dst);
    }
    let logical = tree_size_bytes(tree);
    b["apfs"] = json!({
        "w1_boot_cp_clone_p50_us": percentile(clone_times.clone(), 0.5) / 1000,
        "w1_boot_cp_clone_p95_us": percentile(clone_times.clone(), 0.95) / 1000,
        "w1_boot_cp_copy_p50_us": percentile(copy_times.clone(), 0.5) / 1000,
        "w1_boot_cp_copy_p95_us": percentile(copy_times.clone(), 0.95) / 1000,
        "w2_bigtree_cp_copy_p50_us": percentile(big_copy_times.clone(), 0.5) / 1000,
        "w2_bigtree_cp_copy_p95_us": percentile(big_copy_times.clone(), 0.95) / 1000,
        "w2_bigtree_cp_clone_p50_us": percentile(big_clone_times.clone(), 0.5) / 1000,
        "w2_bigtree_cp_clone_p95_us": percentile(big_clone_times, 0.95) / 1000,
        "w2_bigtree_tar_extract_p50_us": percentile(tar_times.clone(), 0.5) / 1000,
        "w2_bigtree_tar_extract_p95_us": percentile(tar_times, 0.95) / 1000,
        "w3_context_read_p50_us": percentile(read_times.clone(), 0.5) / 1000,
        "w3_context_read_p95_us": percentile(read_times, 0.95) / 1000,
        "w4_write_ops_per_s": scale.w4_files as f64 / (write_times.iter().sum::<u64>() as f64 / 1e9),
        "w4_append_ops_per_s": scale.w4_files as f64 / (append_times.iter().sum::<u64>() as f64 / 1e9),
        "w4b_growing_append_ops_per_s": scale.w4b_appends as f64 / (grow_times.iter().sum::<u64>() as f64 / 1e9),
        "fixture_logical_bytes": logical,
        "label": "measured",
    });
}

fn run_ramdisk_baselines(report: &mut Value, work: &Path, tree: &Path, scale: &Scale) {
    let b = &mut report["baselines"];
    // Attach a user-level RAM disk (hdiutil ram:// + diskutil eraseVolume).
    let sectors = 262_144u64; // 128 MiB
    let out = Command::new("hdiutil").args(["attach", &format!("ram://{sectors}"), "-nomount", "-nobrowse"]).output();
    let dev = out.ok().and_then(|o| {
        String::from_utf8(o.stdout).ok().and_then(|s| {
            s.lines().next().and_then(|l| l.split_whitespace().next().map(String::from))
        })
    });
    let Some(dev) = dev else {
        b["ramdisk"] = json!({"label": "not-measurable", "reason": "hdiutil ram:// attach failed on this device"});
        return;
    };
    if !sh("diskutil", &["eraseVolume", "HFS+", "nodusbench", &dev], work) {
        let _ = Command::new("hdiutil").args(["detach", &dev]).output();
        b["ramdisk"] = json!({"label": "not-measurable", "reason": "diskutil eraseVolume failed"});
        return;
    }
    let mount = PathBuf::from("/Volumes/nodusbench");
    // Copy the fixture onto the RAM disk once (setup, untimed).
    let rtree = mount.join("tree");
    let _ = Command::new("cp").args(["-R", &tree.display().to_string(), &rtree.display().to_string()]).output();
    let mut read_times = Vec::new();
    let ctx_files: Vec<PathBuf> = (0..10)
        .map(|i| rtree.join("context").join(format!("ctx-{i:02}.md")))
        .collect();
    for _ in 0..scale.w3_iters {
        for f in &ctx_files {
            let f = f.clone();
            read_times.push(time_ns(|| {
                let _ = std::fs::read(&f);
            }));
        }
    }
    let mut write_times = Vec::new();
    let w4dir = mount.join("w4");
    std::fs::create_dir_all(&w4dir).unwrap();
    for i in 0..scale.w4_files {
        let p = w4dir.join(format!("f{i:05}.md"));
        let data = body_text(7000 + i as u64, 2048);
        write_times.push(time_ns(|| {
            let _ = std::fs::write(&p, &data);
        }));
    }
    let mut append_times = Vec::new();
    for i in 0..scale.w4_files {
        let p = w4dir.join(format!("f{i:05}.md"));
        let data = body_text(8000 + i as u64, 512);
        append_times.push(time_ns(|| {
            if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&p) {
                let _ = f.write_all(&data);
            }
        }));
    }
    b["ramdisk"] = json!({
        "w3_context_read_p50_us": percentile(read_times.clone(), 0.5) / 1000,
        "w3_context_read_p95_us": percentile(read_times, 0.95) / 1000,
        "w4_write_ops_per_s": scale.w4_files as f64 / (write_times.iter().sum::<u64>() as f64 / 1e9),
        "w4_append_ops_per_s": scale.w4_files as f64 / (append_times.iter().sum::<u64>() as f64 / 1e9),
        "label": "measured",
        "mount": mount.display().to_string(),
    });
    let _ = Command::new("hdiutil").args(["detach", &dev]).output();
}

fn run_git_baselines(report: &mut Value, work: &Path, tree: &Path, big: &Path, scale: &Scale) {
    let b = &mut report["baselines"];
    let repo = work.join("repo");
    std::fs::create_dir_all(&repo).unwrap();
    let _ = Command::new("cp").args(["-R", &tree.display().to_string(), &repo.join("fixture").display().to_string()]).output();
    if !sh("git", &["init", "-q", "."], &repo)
        || !sh("git", &["add", "-A"], &repo)
        || !sh("git", &["-c", "user.email=bench@nodus", "-c", "user.name=bench", "commit", "-q", "-m", "fixture"], &repo)
    {
        b["git"] = json!({"label": "not-measurable", "reason": "git fixture setup failed"});
        return;
    }
    let mut worktree_times = Vec::new();
    for i in 0..scale.w5_sessions {
        let dst = work.join(format!("wt-{i}"));
        let t = time_ns(|| {
            let _ = Command::new("git")
                .args(["worktree", "add", "-q", &dst.display().to_string(), "HEAD"])
                .current_dir(&repo)
                .output();
        });
        worktree_times.push(t);
        let _ = Command::new("git").args(["worktree", "remove", "--force", &dst.display().to_string()]).current_dir(&repo).output();
    }
    // W2 clone-equivalent runs on the big tree's repo, seeded from the tree.
    let big_repo = work.join("big-repo");
    std::fs::create_dir_all(&big_repo).unwrap();
    for e in std::fs::read_dir(big).unwrap().flatten() {
        let dst = big_repo.join(e.path().file_name().unwrap());
        let _ = Command::new("cp").args(["-R", &e.path().display().to_string(), &dst.display().to_string()]).output();
    }
    if sh("git", &["init", "-q", "."], &big_repo)
        && sh("git", &["add", "-A"], &big_repo)
        && sh("git", &["-c", "user.email=bench@nodus", "-c", "user.name=bench", "commit", "-q", "-m", "fixture"], &big_repo)
    {
        let mut clone_times = Vec::new();
        for i in 0..5 {
            let dst = work.join(format!("cl-{i}"));
            let t = time_ns(|| {
                let _ = Command::new("git")
                    .args(["clone", "-q", "--shared", &big_repo.display().to_string(), &dst.display().to_string()])
                    .current_dir(work)
                    .output();
            });
            clone_times.push(t);
            let _ = std::fs::remove_dir_all(&dst);
        }
        b["git_w2"] = json!({
            "w2_clone_shared_p50_us": percentile(clone_times.clone(), 0.5) / 1000,
            "w2_clone_shared_p95_us": percentile(clone_times, 0.95) / 1000,
            "label": "measured",
        });
    } else {
        b["git_w2"] = json!({"label": "not-measurable", "reason": "big repo setup failed"});
    }
    b["git"] = json!({
        "w1_boot_worktree_add_p50_us": percentile(worktree_times.clone(), 0.5) / 1000,
        "w1_boot_worktree_add_p95_us": percentile(worktree_times.clone(), 0.95) / 1000,
        "label": "measured",
    });
}

fn tree_size_bytes(tree: &Path) -> u64 {
    fn walk(p: &Path, out: &mut u64) {
        if let Ok(rd) = std::fs::read_dir(p) {
            for e in rd.flatten() {
                let path = e.path();
                if path.is_dir() {
                    walk(&path, out);
                } else if let Ok(m) = e.metadata() {
                    *out += m.len();
                }
            }
        }
    }
    let mut out = 0;
    walk(tree, &mut out);
    out
}

// ---------------------------------------------------------------- nodusfs

fn nodus_store(work: &Path, name: &str, journal: bool, budget: u64, use_pack: bool) -> Arc<NodusStore> {
    nodus_store_at(work, name, journal, budget, use_pack, 3)
}

fn nodus_store_at(work: &Path, name: &str, journal: bool, budget: u64, use_pack: bool, level: i32) -> Arc<NodusStore> {
    let cfg = StoreConfig {
        root: work.join(name),
        ram_budget_bytes: budget,
        journal_enabled: journal,
        use_pack,
        compression_level: level,
    };
    NodusStore::open(cfg).unwrap()
}

fn run_nodusfs_phases(report: &mut Value, work: &Path, tree: &Path, big: &Path, scale: &Scale) {
    let b = &mut report["nodusfs"];

    fn append_path_label() -> &'static str {
        if std::env::var("NODUSFS_APPEND_TAIL").as_deref() == Ok("0") { "rechunk" } else { "tail" }
    }
    fn group_commit_label() -> bool {
        std::env::var("NODUSFS_GROUP_COMMIT").as_deref() != Ok("0")
    }
    fn head_registry_label() -> bool {
        std::env::var("NODUSFS_HEAD_REGISTRY").as_deref() != Ok("0")
    }
    fn publish_rebase_label() -> bool {
        std::env::var("NODUSFS_PUBLISH_REBASE").as_deref() != Ok("0")
    }
    fn sync_linger_label() -> u64 {
        std::env::var("NODUSFS_SYNC_LINGER_US")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0)
    }

    // Setup: seal the fixture tree once (the "one clone" cost), untimed.
    let main = nodus_store(work, "main-store", true, 256 * 1024 * 1024, true);
    let base = main.seal_snapshot(tree).unwrap();
    let big_base = main.seal_snapshot(big).unwrap();

    // W1 session boot: cold (first open — includes the pack build) and warm
    // (subsequent opens over the mapped pack).
    let cold_open_us = time_ns(|| {
        let held_cold = open_session_on(&main, Some(base.clone())).unwrap();
        std::mem::forget(held_cold); // the pack build is the cold cost; the drop fsync is W7's
    }) / 1000;
    let mut warm_opens = Vec::new();
    let mut held: Vec<nodusfs::session::Session> = Vec::new();
    for _ in 0..50 {
        let t = time_ns(|| {
            held.push(open_session_on(&main, Some(base.clone())).unwrap());
        });
        warm_opens.push(t);
    }
    drop(held); // teardown cost is W7's row, not W1's

    // W2 checkout-equivalent: materialize the layer into a real dir.
    {
        let dest = work.join("nodusfs-materialize");
        let mut mats = Vec::new();
        for i in 0..3 {
            let t = time_ns(|| {
                main.materialize(&big_base, &dest).unwrap();
            });
            mats.push(t);
            let _ = std::fs::remove_dir_all(&dest);
            let _ = i;
        }
        b["w2"] = json!({
            "materialize_p50_us": percentile(mats.clone(), 0.5) / 1000,
            "materialize_p95_us": percentile(mats, 0.95) / 1000,
            "label": "measured",
        });
    }

    // W3 first-token context reads (p50/p95 over the 10 context files).
    {
        let view = open_session_on(&main, Some(base.clone())).unwrap();
        let paths: Vec<String> = (0..10).map(|i| format!("context/ctx-{i:02}.md")).collect();
        // Warm the chunks first (steady-state agent regime).
        for p in &paths {
            let _ = view.read(p);
        }
        let mut reads = Vec::new();
        for _ in 0..scale.w3_iters {
            for p in &paths {
                let p = p.clone();
                reads.push(time_ns(|| {
                    let _ = view.read(&p);
                }));
            }
        }
        let stats = view.stats();
        b["w3"] = json!({
            "read_p50_ns": percentile(reads.clone(), 0.5),
            "read_p95_ns": percentile(reads, 0.95),
            "pack_hits": stats.pack_hits,
            "label": "measured",
        });
    }

    // W4 small-file writes + appends (append = read+re-chunk in v0).
    {
        let mut view = open_session_on(&main, None).unwrap();
        let mut write_times = Vec::new();
        for i in 0..scale.w4_files {
            let p = format!("scratch/f{i:05}.md");
            let data = body_text(7000 + i as u64, 2048);
            write_times.push(time_ns(|| {
                view.write(&p, &data).unwrap();
            }));
        }
        let mut append_times = Vec::new();
        for i in 0..scale.w4_files {
            let p = format!("scratch/f{i:05}.md");
            let data = body_text(8000 + i as u64, 512);
            append_times.push(time_ns(|| {
                view.append(&p, &data).unwrap();
            }));
        }
        let vs = view.stats();
        // The same writes at compression level 1 — the write-throughput /
        // storage-ratio tradeoff the SCORECARD prices honestly.
        let l1 = nodus_store_at(work, "w4-level1", false, 256 * 1024 * 1024, false, 1);
        let mut l1view = open_session_on(&l1, None).unwrap();
        let mut l1_times = Vec::new();
        for i in 0..scale.w4_files {
            let p = format!("scratch/f{i:05}.md");
            let data = body_text(7000 + i as u64, 2048);
            l1_times.push(time_ns(|| {
                l1view.write(&p, &data).unwrap();
            }));
        }
        b["w4"] = json!({
            "write_ops_per_s": scale.w4_files as f64 / (write_times.iter().sum::<u64>() as f64 / 1e9),
            "append_ops_per_s": scale.w4_files as f64 / (append_times.iter().sum::<u64>() as f64 / 1e9),
            "append_path": append_path_label(),
            "bytes_written": vs.bytes_written,
            "bytes_note": "appends count the appended bytes only on the tail path (the rechunk path counts the whole rewritten file, as before)",
            "write_ops_per_s_compression_level1": scale.w4_files as f64 / (l1_times.iter().sum::<u64>() as f64 / 1e9),
            "label": "measured",
        });
    }

    // W4b growing-file appends (the transcript/ledger shape): ONE file,
    // appended N times. This is the regime the tail-only path exists for:
    // a rechunking append costs O(file) per op here, a tail-only one
    // O(append). The APFS baseline row for the same shape is in
    // run_apfs_baselines (an O(append) syscall by construction).
    {
        let mut view = open_session_on(&main, None).unwrap();
        view.write("ledger/main.log", &body_text(91000, 2048)).unwrap();
        let mut grow_times = Vec::new();
        for i in 0..scale.w4b_appends {
            let data = body_text(82000 + i as u64, 512);
            grow_times.push(time_ns(|| {
                view.append("ledger/main.log", &data).unwrap();
            }));
        }
        b["w4b"] = json!({
            "file": "ledger/main.log",
            "appends": scale.w4b_appends,
            "final_size_bytes": 2048 + scale.w4b_appends as u64 * 512,
            "growing_append_ops_per_s": scale.w4b_appends as f64 / (grow_times.iter().sum::<u64>() as f64 / 1e9),
            "append_path": append_path_label(),
            "label": "measured",
        });
    }

    // W5 dedup: N sessions each writing the 200-transcript shape with 90%
    // shared bodies; logical vs stored bytes, plus an APFS du comparison.
    // Runs on a dedicated store so the accounting isolates this phase.
    {
        let w5store = nodus_store(work, "w5-store", true, 256 * 1024 * 1024, false);
        let w5_base = w5store.seal_snapshot(tree).unwrap();
        let logical_base = w5store.stats().logical_bytes;
        let disk_base = w5store.stats().disk_bytes;
        let mut logical = 0u64;
        for s in 0..scale.w5_sessions {
            let mut view = open_session_on(&w5store, Some(w5_base.clone())).unwrap();
            for t in 0..200usize {
                let shared = body_text(5000 + (t % 20) as u64, 2048 - 128);
                let unique = body_text(90000 + t as u64 + (s as u64) * 1000, 128);
                let mut v = shared;
                v.extend_from_slice(&unique);
                logical += v.len() as u64;
                view.write(&format!("session-{s}/t{t:03}.md"), &v).unwrap();
            }
            let _ = view.commit();
        }
        let stats = w5store.stats();
        let _logical_written = stats.logical_bytes - logical_base;
        let stored_written = stats.disk_bytes - disk_base;
        let objects_bytes = du_sk(&w5store.cfg.root.join("segments")) * 1024;
        let journal_bytes = du_sk(&w5store.cfg.root.join("journal")) * 1024;
        let apfs_trees_disk = du_sk(tree) * 1024 * scale.w5_sessions as u64;
        b["w5"] = json!({
            "sessions": scale.w5_sessions,
            "logical_bytes_written": logical,
            "stored_bytes_written": stored_written,
            "dedup_ratio_by_bytes": logical as f64 / stored_written.max(1) as f64,
            "segments_du_bytes": objects_bytes,
            "segments_du_note": "v1 packs chunks into 4 MiB segments, so du tracks the true stored size up to the segment tail; v0's per-object 4KiB block inflation is gone",
            "journal_bytes": journal_bytes,
            "apfs_independent_trees_disk_bytes": apfs_trees_disk,
            "label": "measured",
        });
    }

    // W6 RAM-efficiency sweep: same working set, three budgets.
    {
        let mut sweep = BTreeMap::new();
        let big_tree = work.join("big-tree");
        for budget in [256u64, 1024, 4096] {
            let store = nodus_store(work, &format!("sweep-{budget}"), false, budget * 1024, false);
            let layer = store.seal_snapshot(&big_tree).unwrap();
            let view = open_session_on(&store, Some(layer.clone())).unwrap();
            let paths: Vec<String> = (0..10).map(|i| format!("context/ctx-{i:02}.md")).collect();
            let tpaths: Vec<String> = (0..200).map(|t| format!("transcript/t{t:03}.md")).collect();
            let bpaths: Vec<String> =
                (0..scale.w2_files.min(1000)).map(|f| format!("f{f:05}.dat")).collect();
            for round in 0..3 {
                for p in paths.iter().chain(tpaths.iter()).chain(bpaths.iter()) {
                    let _ = view.read(p);
                }
                let _ = round;
            }
            let s = store.stats();
            // The agent-real pattern: a hot context set (the 100 files an
            // agent actually re-reads) looped after one warm pass.
            let hot: Vec<String> = bpaths.iter().take(100).cloned().collect();
            for p in &hot {
                let _ = view.read(p);
            }
            let h_before = (s.ram_hits, s.ram_misses);
            for _ in 0..3 {
                for p in &hot {
                    let _ = view.read(p);
                }
            }
            let s_after = store.stats();
            let hot_fetches = (s_after.ram_hits + s_after.ram_misses) - (h_before.0 + h_before.1);
            let hot_hits = s_after.ram_hits - h_before.0;
            let hot_rate = if hot_fetches > 0 { hot_hits as f64 / hot_fetches as f64 } else { 0.0 };
            let mraw = std::fs::read_to_string(store.cfg.root.join("layers").join(format!("{}.json", layer.0))).unwrap();
            let m: serde_json::Value = serde_json::from_str(&mraw).unwrap();
            let e0 = m["entries"].as_array().and_then(|a| a.first()).map(|e| (e["chunks"].as_array().map(|c| c.len()).unwrap_or(0), e["size"].as_u64().unwrap_or(0))).unwrap_or((0, 0));
            let e0_distinct = m["entries"].as_array().and_then(|a| a.first()).and_then(|e| e["chunks"].as_array()).map(|c| c.iter().map(|x| x.as_str().unwrap_or("").to_string()).collect::<std::collections::HashSet<_>>().len()).unwrap_or(0);
            let fetches = s.ram_hits + s.ram_misses;
            sweep.insert(
                format!("{budget}kib"),
                json!({
                    "hit_rate": if fetches > 0 { s.ram_hits as f64 / fetches as f64 } else { 0.0 },
                    "ram_bytes": s.ram_bytes,
                    "hits": s.ram_hits,
                    "misses": s.ram_misses,
                    "hot_set_hit_rate": hot_rate,
                    "hot_set_files": hot.len(),
                    "store_chunks": s.chunks,
                    "file0_chunks": e0.0,
                    "file0_size": e0.1,
                    "file0_distinct_chunks": e0_distinct,
                    "store_logical_bytes": s.logical_bytes,
                    "rss_kb": rss_kb(),
                }),
            );
        }
        b["w6"] = json!({ "sweep": sweep, "label": "measured" });
    }

    // W7 teardown: open + write + drop, 8 sessions; wall + RSS delta.
    {
        let before = rss_kb();
        let t0 = Instant::now();
        for i in 0..scale.w5_sessions {
            let mut view = open_session_on(&main, Some(base.clone())).unwrap();
            view.write(&format!("tear/{i}.md"), &body_text(4000 + i as u64, 4096)).unwrap();
            drop(view);
        }
        let wall_us = t0.elapsed().as_micros() as u64;
        let after = rss_kb();
        b["w7"] = json!({
            "teardown_wall_us_total": wall_us,
            "per_session_us": wall_us / scale.w5_sessions as u64,
            "rss_before_kb": before,
            "rss_after_kb": after,
            "label": "measured",
        });
    }

    // ---- swarm communication rows (the FS as the crew's bus) --------------
    {
        // The swarm namespace: a shared prompt layer, then writers exchange
        // dense payload blocks (codec-agnostic bytes with a shared prefix
        // so artifact overlap is priced too).
        let swarm_tree = work.join("swarm-seed");
        std::fs::create_dir_all(swarm_tree.join("shared")).unwrap();
        std::fs::write(swarm_tree.join("shared/prompt.md"), body_text(777, 8192)).unwrap();
        let seed_layer = main.seal_snapshot(&swarm_tree).unwrap();
        main.swarm_commit("bench-crew", (*main.manifest_for(&seed_layer).unwrap()).clone(), None).unwrap();

        let msg = |i: u64, writer: u64| -> Vec<u8> {
            let mut v = body_text(60000 + writer, 8192); // shared 8 KiB prefix per writer
            v.extend_from_slice(&body_text(70000 + i * 100 + writer, 8192));
            v
        };

        // S1: bus round-trip — writer publishes, reader wakes on the bus
        // and reads at the new head. Measured per message.
        {
            let mut writer = main.swarm_open("bench-crew").unwrap();
            let reader = main.swarm_open("bench-crew").unwrap();
            let mut rounds = Vec::new();
            for i in 0..100 {
                let gen = main.swarm_generation();
                let data = msg(i, 1);
                let t = time_ns(|| {
                    writer.write(&format!("bus/msg-{i:03}.bin"), &data).unwrap();
                    writer.commit_to_swarm().unwrap();
                    let g = reader.swarm_wait(gen, std::time::Duration::from_secs(5));
                    assert!(g > gen, "bus must wake the reader");
                    let head = main.swarm_head("bench-crew").unwrap().unwrap();
                    let m = main.manifest_for(&head).unwrap();
                    let path = m.entries.last().unwrap().path.clone();
                    let _ = reader.read(&path).unwrap();
                });
                rounds.push(t);
            }
            // UDS baseline: same payload over a socketpair pingpong. A dedicated
            // echo thread drains one side and echoes it back; a same-thread
            // echo would self-deadlock (the write blocks on a full buffer that
            // only the not-yet-run read drains).
            let (sock_a, sock_b) = std::os::unix::net::UnixStream::pair().unwrap();
            let echo_rx = sock_b.try_clone().unwrap();
            let mut echo_tx = sock_b.try_clone().unwrap();
            let echo = std::thread::spawn(move || {
                use std::io::Read;
                let mut r = std::io::BufReader::new(echo_rx);
                let mut hdr = [0u8; 4];
                loop {
                    if r.read_exact(&mut hdr).is_err() {
                        break;
                    }
                    let n = u32::from_le_bytes(hdr) as usize;
                    let mut buf = vec![0u8; n];
                    if r.read_exact(&mut buf).is_err() {
                        break;
                    }
                    let _ = echo_tx.write_all(&(n as u32).to_le_bytes());
                    let _ = echo_tx.write_all(&buf);
                }
            });
            let payload = msg(0, 1);
            let mut uds_times = Vec::new();
            for _ in 0..100 {
                let payload = payload.clone();
                let mut w = sock_a.try_clone().unwrap();
                let mut r = sock_a.try_clone().unwrap();
                let t = time_ns(|| {
                    use std::io::{Read, Write};
                    let _ = w.write_all(&(payload.len() as u32).to_le_bytes());
                    let _ = w.write_all(&payload);
                    let _ = w.flush();
                    let mut hdr = [0u8; 4];
                    let _ = r.read_exact(&mut hdr);
                    let n = u32::from_le_bytes(hdr) as usize;
                    let mut buf = vec![0u8; n];
                    let _ = r.read_exact(&mut buf);
                });
                uds_times.push(t);
            }
            drop(sock_a);
            let _ = echo.join();
            // Words-in-prompt arithmetic: the same payload re-sent as prompt
            // text costs ~bytes/4 tokens per message, every turn.
            let payload_tokens_est = payload.len() as f64 / 4.0;
            b["swarm"] = json!({
                "s1_bus_roundtrip_p50_us": percentile(rounds.clone(), 0.5) / 1000,
                "s1_bus_roundtrip_p95_us": percentile(rounds, 0.95) / 1000,
                "s1_uds_pingpong_p50_us": percentile(uds_times.clone(), 0.5) / 1000,
                "s1_uds_pingpong_p95_us": percentile(uds_times, 0.95) / 1000,
                "group_commit": group_commit_label(),
                "head_registry": head_registry_label(),
                "publish_rebase": publish_rebase_label(),
                "sync_linger_us": sync_linger_label(),
                "s2_tokens_per_message_fs_bus": 0,
                "s2_tokens_per_message_words_in_prompt_est": payload_tokens_est,
                "s2_labels": "tokens row: 0 is arithmetic (the payload never enters a prompt); the words-in-prompt row is estimated at 4 chars/token; the LLM-path latency baseline is the published ~2.5 s/turn orchestration median, not measured here",
                "label": "measured",
            });
        }

        // S3: concurrent-writer scaling on one namespace + S4 overlap dedup.
        {
            let mut scaling = serde_json::Map::new();
            let mut last_stats = main.stats();
            let mut last_syncs = last_stats.group_syncs;
            let mut last_sync_us = last_stats.group_sync_total_us;
            let mut last_holds = last_stats.publish_lock_holds;
            let mut last_hold_us = last_stats.publish_lock_hold_us;
            for n in [2usize, 4, 8, 16] {
                let barrier = Arc::new(std::sync::Barrier::new(n));
                // Per-writer publish interval: the headline metric. Each
                // writer times its own write + commit_to_swarm op; the row
                // reports the median across writers of each writer's median
                // (and p95), so per-writer latency survives the aggregate.
                let intervals: Arc<std::sync::Mutex<Vec<Vec<u64>>>> =
                    Arc::new(std::sync::Mutex::new(Vec::new()));
                let views: Arc<std::sync::Mutex<Vec<nodusfs::ViewStats>>> =
                    Arc::new(std::sync::Mutex::new(Vec::new()));
                let mut handles = Vec::new();
                let t0 = Instant::now();
                for w in 0..n {
                    let main = main.clone();
                    let barrier = barrier.clone();
                    let intervals = intervals.clone();
                    let views = views.clone();
                    handles.push(std::thread::spawn(move || {
                        let mut writer = main.swarm_open("bench-crew").unwrap();
                        barrier.wait();
                        let mut mine = Vec::new();
                        for i in 0..25 {
                            let data = msg(i, w as u64);
                            let started = Instant::now();
                            writer.write(&format!("w{w}/msg-{i:03}.bin"), &data).unwrap();
                            writer.commit_to_swarm().unwrap();
                            mine.push(started.elapsed().as_nanos() as u64);
                        }
                        intervals.lock().unwrap().push(mine);
                        views.lock().unwrap().push(writer.stats());
                    }));
                }
                for h in handles {
                    h.join().unwrap();
                }
                let wall = t0.elapsed().as_secs_f64();
                let stats = main.stats();
                let stats_now = stats.clone();
                let logical_now = stats.logical_bytes - last_stats.logical_bytes;
                let stored_now = stats.disk_bytes - last_stats.disk_bytes;
                last_stats = stats;
                let all = intervals.lock().unwrap().clone();
                let per_writer_p50: Vec<u64> =
                    all.iter().map(|v| percentile(v.clone(), 0.5)).collect();
                let per_writer_p95: Vec<u64> =
                    all.iter().map(|v| percentile(v.clone(), 0.95)).collect();
                // Per-lane deltas (the store counters are cumulative) plus
                // the per-writer phase medians: the batch size and the sync
                // share of the wall decompose the aggregate ceiling; the
                // phases decompose the per-writer interval.
                let vs = views.lock().unwrap().clone();
                let phase_ms = |pick: &dyn Fn(&nodusfs::ViewStats) -> u64| -> f64 {
                    let vals: Vec<u64> = vs.iter().map(pick).collect();
                    percentile(vals, 0.5) as f64 / 1000.0
                };
                let syncs_delta = stats_now.group_syncs.saturating_sub(last_syncs);
                let sync_ms_delta = (stats_now.group_sync_total_us.saturating_sub(last_sync_us)) as f64 / 1000.0;
                let holds_delta = stats_now.publish_lock_holds.saturating_sub(last_holds);
                let hold_ms_delta = (stats_now.publish_lock_hold_us.saturating_sub(last_hold_us)) as f64 / 1000.0;
                scaling.insert(format!("{n}"), json!({
                    "writers": n,
                    "messages_total": n * 25,
                    "wall_s": wall,
                    "msgs_per_s": (n * 25) as f64 / wall,
                    "per_writer_publish_p50_ms": percentile(per_writer_p50, 0.5) as f64 / 1e6,
                    "per_writer_publish_p95_ms": percentile(per_writer_p95, 0.5) as f64 / 1e6,
                    "phase_sync_wait_ms": phase_ms(&|v| v.swarm_sync_wait_us),
                    "phase_publish_ms": phase_ms(&|v| v.swarm_publish_us),
                    "phase_adopt_ms": phase_ms(&|v| v.swarm_adopt_us),
                    "cas_attempts_per_publish": vs.iter().map(|v| v.swarm_cas_attempts).sum::<u64>() as f64 / (n * 25) as f64,
                    "group_syncs": syncs_delta,
                    "group_sync_total_ms": sync_ms_delta,
                    "batch_per_sync": (n * 25) as f64 / syncs_delta.max(1) as f64,
                    "publish_holds": holds_delta,
                    "publish_hold_ms": hold_ms_delta,
                    "round_logical_bytes": logical_now,
                    "round_stored_bytes": stored_now,
                }));
                last_syncs = stats_now.group_syncs;
                last_sync_us = stats_now.group_sync_total_us;
                last_holds = stats_now.publish_lock_holds;
                last_hold_us = stats_now.publish_lock_hold_us;
            }
            b["swarm_scaling"] = json!({
                "sweep": scaling,
                "group_commit": group_commit_label(),
                "head_registry": head_registry_label(),
                "publish_rebase": publish_rebase_label(),
                "sync_linger_us": sync_linger_label(),
                "note": "each writer holds its own session; the publish path merges against the current head inside the namespace publish lock (publish-scoped rebase) or, behind the NODUSFS attribution toggles, the optimistic CAS loop; per-writer publish interval is the median across writers of each writer's own median op time; message bodies share an 8 KiB prefix so cross-agent artifact overlap is priced in the dedup columns",
                "label": "measured",
            });
        }
    }

    // W8 journal overhead: the same W4 with the journal off vs on.
    {
        let run_w4 = |journal: bool| -> (f64, u64) {
            let store = nodus_store(work, &format!("journal-{}", if journal { "on" } else { "off" }), journal, 256 * 1024 * 1024, false);
            let mut view = open_session_on(&store, None).unwrap();
            let mut times = Vec::new();
            for i in 0..scale.w4_files {
                let p = format!("f{i:05}.md");
                let data = body_text(7000 + i as u64, 2048);
                times.push(time_ns(|| {
                    view.write(&p, &data).unwrap();
                }));
            }
            let ops_per_s = scale.w4_files as f64 / (times.iter().sum::<u64>() as f64 / 1e9);
            let journal_bytes = du_sk(&store.cfg.root.join("journal")) * 1024;
            (ops_per_s, journal_bytes)
        };
        let (off_ops, _) = run_w4(false);
        let (on_ops, journal_bytes) = run_w4(true);
        b["w8"] = json!({
            "write_ops_per_s_no_journal": off_ops,
            "write_ops_per_s_with_journal": on_ops,
            "journal_overhead_pct": (1.0 - on_ops / off_ops.max(1.0)) * 100.0,
            "journal_bytes_total": journal_bytes,
            "label": "measured",
        });
    }

    // W9 gc (fn gc_lane): report + reap latency over a garbage-heavy
    // store, then the concurrent-write cost of a reap loop vs the solo
    // write rate (same-window A/B, medians).
    b["w9_gc"] = gc_lane(work);

    let stats = main.stats();
    b["w1"] = json!({
        "open_session_cold_us": cold_open_us,
        "open_session_warm_p50_us": percentile(warm_opens.clone(), 0.5) / 1000,
        "open_session_warm_p95_us": percentile(warm_opens, 0.95) / 1000,
        "seal_once_us_note": "seal is the once-per-tree cost, not per-session",
        "label": "measured",
    });
    b["store"] = json!({
        "stats": stats,
        "pack_hits_total": main.pack_hits(),
        "label": "measured",
    });
    let _ = chunk::CHUNK_SIZE;
}


/// The W9 gc lane (shared by the full suite and --gc-only): report + reap
/// latency over a garbage-heavy store, then the concurrent-write cost of a
/// reap loop vs the solo write rate (same-window A/B, medians).
fn gc_lane(work: &Path) -> Value {
    let store = nodus_store(work, "gc-store", true, 256 * 1024 * 1024, true);
    let small_tree = work.join("gc-tree");
    std::fs::create_dir_all(&small_tree).unwrap();
    std::fs::write(small_tree.join("ctx.md"), b"gc lane base layer").unwrap();
    let base = store.seal_snapshot(&small_tree).unwrap();
    let mut seed = 9_000u64;
    for _ in 0..50 {
        // A discarded session: unique body, dropped without committing.
        let mut view = open_session_on(&store, Some(base.clone())).unwrap();
        let p = format!("scratch/d{seed}.md");
        let data = body_text(seed, 40 * 1024);
        view.write(&p, &data).unwrap();
        seed += 1;
        drop(view);
    }
    for _ in 0..3 {
        // Live content for contrast: committed layers stay referenced.
        let mut view = open_session_on(&store, Some(base.clone())).unwrap();
        let p = format!("live/l{seed}.md");
        view.write(&p, b"live body").unwrap();
        seed += 1;
        view.commit().unwrap();
    }

    let mut report_ms = Vec::new();
    for _ in 0..3 {
        report_ms.push(time_ns(|| {
            let _ = store.gc(nodusfs::gc_floating::GcMode::Report).unwrap();
        }));
    }
    let reap = store.gc(nodusfs::gc_floating::GcMode::Reap).unwrap();

    // Same-window A/B: a writer loop (open, write unique 4 KiB, drop)
    // alone, then the same loop while a reaper runs, interleaved twice.
    let seed_cell = std::sync::atomic::AtomicU64::new(20_000);
    let writer_base = store.seal_snapshot(&small_tree).unwrap();
    let write_window = |store: &Arc<NodusStore>, seconds: f64| -> f64 {
        let deadline = Instant::now() + std::time::Duration::from_secs_f64(seconds);
        let mut ops = 0u64;
        loop {
            let mut view = open_session_on(store, Some(writer_base.clone())).unwrap();
            let s = seed_cell.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let data = body_text(s, 4 * 1024);
            view.write(&format!("scratch/w{s}.md"), &data).unwrap();
            drop(view);
            ops += 1;
            if Instant::now() >= deadline {
                break;
            }
        }
        ops as f64 / seconds
    };
    let mut solo = Vec::new();
    let mut together = Vec::new();
    for _ in 0..2 {
        solo.push(write_window(&store, 1.5));
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop2 = stop.clone();
        let reaper_store = store.clone();
        let reaper = std::thread::spawn(move || {
            while !stop2.load(std::sync::atomic::Ordering::Relaxed) {
                let _ = reaper_store.gc(nodusfs::gc_floating::GcMode::Reap);
            }
        });
        together.push(write_window(&store, 1.5));
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        reaper.join().unwrap();
    }
    solo.sort_by(|a, b| a.partial_cmp(b).unwrap());
    together.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let solo_med = solo[solo.len() / 2];
    let together_med = together[together.len() / 2];

    json!({
        "seed_discarded_sessions": 50,
        "seed_garbage_logical_bytes": reap.candidate_logical_bytes,
        "seed_garbage_stored_bytes": reap.candidate_stored_bytes,
        "gc_report_p50_ms": percentile(report_ms, 0.5) as f64 / 1e6,
        "gc_reap_ms": reap.elapsed_ms,
        "gc_reaped_chunks": reap.reaped.len(),
        "gc_reaped_stored_bytes": reap.reaped.iter().map(|c| c.stored_bytes).sum::<u64>(),
        "write_ops_solo_per_s": solo_med,
        "write_ops_during_reap_per_s": together_med,
        "during_reap_ratio": together_med / solo_med.max(1.0),
        "note": "the reap loop competes with the writer for the segments lock; compaction rewrites whole segments, so the during-reap ratio prices that honestly",
        "label": "measured",
    })
}

#[cfg(test)]
mod bench_fixture_tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn fixture_chunks_are_distinct_across_files() {
        let a = body_text(20000, 6144);
        let b = body_text(20001, 6144);
        assert_ne!(&a[0..768], &b[0..768], "streams for adjacent seeds must differ");
        let da: HashSet<String> = chunk::chunk_bytes(&a).iter().map(|c| chunk::addr_of(c)).collect();
        let db: HashSet<String> = chunk::chunk_bytes(&b).iter().map(|c| chunk::addr_of(c)).collect();
        assert_eq!(da.len(), 8);
        assert_eq!(db.len(), 8);
        assert_eq!(da.intersection(&db).count(), 0, "no chunk may collide across files");
    }

    #[test]
    fn fixture_matches_the_sealed_shape() {
        let dir = tempfile::tempdir().unwrap();
        let big = dir.path().join("big");
        build_big_tree(&big, 10);
        let store = nodus_store(dir.path(), "probe", false, 64 * 1024 * 1024, false);
        let _layer = store.seal_snapshot(&big).unwrap();
        let s = store.stats();
        assert_eq!(s.chunks, 80, "10 files x 8 distinct chunks");
        assert_eq!(s.logical_bytes, 10 * 6144);
    }
}
