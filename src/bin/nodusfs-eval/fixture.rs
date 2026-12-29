// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! Fixtures, scale, and the measurement helpers the eval suite shares with
//! the quick bench harness: the agent-context shapes from docs/nodusfs.md
//! section 8, the ambient-load snapshot, percentiles, and the process and
//! host helpers. The shapes are the bench's shapes on purpose, so an eval
//! row stays comparable with the same workload in bench/results/nodusfs.json.

use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunKind {
    Smoke,
    Full,
}

impl RunKind {
    pub fn as_str(self) -> &'static str {
        match self {
            RunKind::Smoke => "smoke",
            RunKind::Full => "full",
        }
    }
}

/// Per-run sizes. The full campaign is the publishable run; smoke exists so
/// the pipeline itself can be exercised in minutes. Smoke output is labeled
/// smoke end to end and is never a publication number.
#[derive(Debug, Clone)]
pub struct Scale {
    pub kind: RunKind,
    pub pairs: usize,
    pub boot_opens: usize,
    pub materialize_ops: usize,
    pub big_files: usize,
    pub small_writes: usize,
    pub append_files: usize,
    pub growing_appends: usize,
    pub ctx_iters: usize,
    pub transcripts: usize,
    pub dedup_sessions: usize,
    pub large_seq_bytes: u64,
    pub bus_rounds: usize,
    pub scaling_ns: Vec<usize>,
    pub scaling_msgs: usize,
    pub scaling_reps: usize,
    pub teardown_sessions: usize,
    pub crash_window_ms: u64,
}

impl Scale {
    pub fn full() -> Scale {
        Scale {
            kind: RunKind::Full,
            pairs: 5,
            boot_opens: 10,
            materialize_ops: 2,
            big_files: 2_000,
            small_writes: 5_000,
            append_files: 5_000,
            growing_appends: 2_400,
            ctx_iters: 400,
            transcripts: 200,
            dedup_sessions: 8,
            large_seq_bytes: 256 * 1024 * 1024,
            bus_rounds: 100,
            scaling_ns: vec![2, 4, 8, 16],
            scaling_msgs: 25,
            scaling_reps: 3,
            teardown_sessions: 8,
            crash_window_ms: 2_000,
        }
    }

    pub fn smoke() -> Scale {
        Scale {
            kind: RunKind::Smoke,
            pairs: 4,
            boot_opens: 10,
            materialize_ops: 2,
            big_files: 400,
            small_writes: 500,
            append_files: 500,
            growing_appends: 800,
            ctx_iters: 100,
            transcripts: 200,
            dedup_sessions: 8,
            large_seq_bytes: 64 * 1024 * 1024,
            bus_rounds: 30,
            scaling_ns: vec![2, 4, 8],
            scaling_msgs: 10,
            scaling_reps: 1,
            teardown_sessions: 8,
            crash_window_ms: 900,
        }
    }

    pub fn summary(&self) -> Value {
        json!({
            "kind": self.kind.as_str(),
            "pairs": self.pairs,
            "boot_opens_per_run": self.boot_opens,
            "materialize_ops_per_run": self.materialize_ops,
            "big_tree_files": self.big_files,
            "small_writes": self.small_writes,
            "append_files": self.append_files,
            "growing_appends": self.growing_appends,
            "ctx_iters": self.ctx_iters,
            "dedup_sessions": self.dedup_sessions,
            "transcripts_per_session": self.transcripts,
            "large_seq_bytes": self.large_seq_bytes,
            "bus_rounds_per_pair": self.bus_rounds,
            "publish_scaling_ns": self.scaling_ns,
            "scaling_msgs_per_writer": self.scaling_msgs,
            "scaling_reps": self.scaling_reps,
            "teardown_sessions_per_run": self.teardown_sessions,
            "crash_window_ms": self.crash_window_ms,
        })
    }
}

// Deterministic content. xorshift64 with the seed scrambled first: a raw
// `seed | 1` collapses even and odd seeds into one stream (the bench hit
// that the hard way and recorded it).
pub fn fill(seed: u64, len: usize) -> Vec<u8> {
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

/// Text-shaped bytes (values under 32 map to 'x') so zstd sees a realistic
/// transcript body rather than uniform noise.
pub fn body_text(seed: u64, len: usize) -> Vec<u8> {
    fill(seed, len)
        .iter()
        .map(|b| if *b < 32 { b'x' } else { *b })
        .collect()
}

// Namespaced content seeds. Every timed run draws its bodies from a
// pair-scoped seed space so a later pair can never dedup against an earlier
// one inside the store: cross-run dedup would inflate the NodusFS side and
// the baselines would see nothing comparable. The shared-body seed inside a
// pair is shared across sessions on purpose (that IS the dedup workload).
pub fn small_write_body(pair: usize, i: usize) -> Vec<u8> {
    body_text(1_000_000 + pair as u64 * 10_000_000 + i as u64, 2048)
}

pub fn append_base_body(pair: usize, i: usize) -> Vec<u8> {
    body_text(2_000_000 + pair as u64 * 10_000_000 + i as u64, 2048)
}

pub fn append_data_body(pair: usize, i: usize) -> Vec<u8> {
    body_text(3_000_000 + pair as u64 * 10_000_000 + i as u64, 512)
}

pub fn grow_base_body(pair: usize) -> Vec<u8> {
    body_text(4_000_000 + pair as u64 * 10_000_000, 2048)
}

pub fn grow_append_body(pair: usize, i: usize) -> Vec<u8> {
    body_text(5_000_000 + pair as u64 * 10_000_000 + i as u64, 512)
}

pub fn teardown_body(pair: usize, s: usize) -> Vec<u8> {
    body_text(6_000_000 + pair as u64 * 10_000_000 + s as u64, 4096)
}

/// The dedup shape: 1912 shared bytes (per t%20 inside a pair) + 128 unique
/// bytes per (session, file). 93.4% shared, the transcript shape the design
/// doc prices.
pub fn dedup_shared_body(pair: usize, t: usize) -> Vec<u8> {
    body_text(7_000_000 + pair as u64 * 10_000_000 + (t % 20) as u64 * 7_919, 1912)
}

pub fn dedup_unique_body(pair: usize, s: usize, t: usize) -> Vec<u8> {
    body_text(8_000_000 + pair as u64 * 10_000_000 + s as u64 * 1_000 + t as u64, 128)
}

pub fn dedup_body(pair: usize, s: usize, t: usize) -> Vec<u8> {
    let mut v = dedup_shared_body(pair, t);
    v.extend_from_slice(&dedup_unique_body(pair, s, t));
    v
}

pub fn bus_shared_prefix(pair: usize, writer: usize) -> Vec<u8> {
    body_text(9_000_000 + pair as u64 * 10_000_000 + writer as u64 * 7, 8192)
}

pub fn bus_message(pair: usize, i: usize, writer: usize) -> Vec<u8> {
    let mut v = bus_shared_prefix(pair, writer);
    v.extend_from_slice(&body_text(
        9_500_000 + pair as u64 * 10_000_000 + i as u64 * 100 + writer as u64,
        8192,
    ));
    v
}

pub fn scaling_message(pair: usize, i: usize, writer: usize) -> Vec<u8> {
    let mut v = bus_shared_prefix(pair, writer);
    v.extend_from_slice(&body_text(
        9_700_000 + pair as u64 * 10_000_000 + i as u64 * 100 + writer as u64,
        8192,
    ));
    v
}

pub fn crash_body(batch: u64, i: usize) -> Vec<u8> {
    body_text(77_000_000 + batch * 100 + i as u64, 4096)
}

pub fn crash_junk_body(batch: u64, i: usize) -> Vec<u8> {
    body_text(78_000_000 + batch * 100 + i as u64, 3072)
}

pub fn ctx_path(i: usize) -> String {
    format!("context/ctx-{i:02}.md")
}

// ---------------------------------------------------------------- fixtures

/// The agent-context fixture: 10 context files + `transcripts` transcript
/// files with the controlled 90%-shared dedup shape (docs/nodusfs.md section 8).
pub fn build_transcript_tree(tree: &Path, transcripts: usize) {
    std::fs::create_dir_all(tree.join("context")).unwrap();
    std::fs::create_dir_all(tree.join("transcript")).unwrap();
    for i in 0..10usize {
        let size = if i == 0 { 4096 } else { 2048 };
        std::fs::write(
            tree.join("context").join(format!("ctx-{i:02}.md")),
            body_text(1000 + i as u64, size),
        )
        .unwrap();
    }
    for t in 0..transcripts {
        let shared = body_text(5000 + (t % 20) as u64, 2048 - 128);
        let unique = body_text(90000 + t as u64, 128);
        let mut v = shared;
        v.extend_from_slice(&unique);
        std::fs::write(tree.join("transcript").join(format!("t{t:03}.md")), v).unwrap();
    }
}

/// The W2 fixture: `n` files of 6 KiB (the ~12 MB checkout shape at full scale).
pub fn build_big_tree(big: &Path, n: usize) {
    std::fs::create_dir_all(big).unwrap();
    for i in 0..n {
        std::fs::write(big.join(format!("f{i:05}.dat")), body_text(20000 + i as u64, 6144)).unwrap();
    }
}

// ---------------------------------------------------------------- helpers

pub fn time_ns<F: FnMut()>(mut f: F) -> u64 {
    let t = Instant::now();
    f();
    t.elapsed().as_nanos() as u64
}

/// Time a fallible op: the sample is the wall time of the call itself, the
/// error propagates without a panic (a failed baseline run becomes a stated
/// failed cell in the report, never a crash mid-campaign).
pub fn time_result<F: FnOnce() -> Result<(), String>>(f: F) -> Result<u64, String> {
    let t = Instant::now();
    let r = f();
    r.map(|_| t.elapsed().as_nanos() as u64)
}

pub fn time_ns_arg<T, F: FnOnce() -> T>(f: F) -> (u64, T) {
    let t = Instant::now();
    let out = f();
    (t.elapsed().as_nanos() as u64, out)
}

/// True median (the mean of the two middle values on an even count).
pub fn median(values: &[u64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut v = values.to_vec();
    v.sort_unstable();
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2] as f64
    } else {
        (v[n / 2 - 1] as f64 + v[n / 2] as f64) / 2.0
    }
}

pub fn median_f64(values: &[f64]) -> f64 {
    if values.is_empty() {
        return 0.0;
    }
    let mut v = values.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2.0
    }
}

pub fn percentile_f64(mut v: Vec<f64>, p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let idx = (((v.len() as f64) * p).ceil() as usize).saturating_sub(1).min(v.len() - 1);
    v[idx]
}

pub fn rss_kb() -> u64 {
    Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

pub fn hostname() -> String {
    std::fs::read_to_string("/etc/hostname")
        .ok()
        .or_else(|| {
            Command::new("hostname")
                .output()
                .ok()
                .map(|o| String::from_utf8(o.stdout).unwrap_or_default().trim().to_string())
        })
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".into())
}

/// ISO-8601 UTC stamp via the system `date` (macOS and Linux both carry it),
/// falling back to the epoch-ms form the bench uses.
pub fn iso_now() -> String {
    Command::new("date")
        .args(["-u", "+%Y-%m-%dT%H:%M:%SZ"])
        .output()
        .ok()
        .map(|o| String::from_utf8(o.stdout).unwrap_or_default().trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| {
            let d = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default();
            format!("epoch+{}ms", d.as_millis())
        })
}

pub fn epoch_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The ambient-load snapshot, per run: load averages, swap, and the eval
/// process's own RSS. Same inputs as the bench's ambient() so the numbers
/// stay comparable; the parsed load triples make gating on a noisy window
/// possible without hand-reading uptime output.
pub fn ambient_snapshot() -> Value {
    let raw = std::fs::read_to_string("/proc/loadavg").ok();
    let (l1, l5, l15, load_sample) = if let Some(txt) = raw {
        let mut it = txt.split_whitespace();
        let a = it.next().and_then(|x| x.parse().ok()).unwrap_or(0.0);
        let b = it.next().and_then(|x| x.parse().ok()).unwrap_or(0.0);
        let c = it.next().and_then(|x| x.parse().ok()).unwrap_or(0.0);
        (a, b, c, format!("loadavg: {txt}"))
    } else {
        let out = Command::new("sysctl")
            .arg("vm.loadavg")
            .output()
            .ok()
            .map(|o| String::from_utf8(o.stdout).unwrap_or_default())
            .unwrap_or_default();
        let nums: Vec<f64> = out
            .split(|c: char| !(c.is_ascii_digit() || c == '.'))
            .filter(|s| !s.is_empty())
            .filter_map(|s| s.parse().ok())
            .collect();
        let sample = format!("sysctl vm.loadavg: {}", out.trim());
        match nums.as_slice() {
            [a, b, c, ..] => (*a, *b, *c, sample),
            _ => (0.0, 0.0, 0.0, sample),
        }
    };
    let swap = if Path::new("/proc/meminfo").exists() {
        let mem = std::fs::read_to_string("/proc/meminfo").unwrap_or_default();
        let field = |k: &str| -> u64 {
            mem.lines()
                .find(|l| l.starts_with(k))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse().ok())
                .unwrap_or(0)
                * 1024
        };
        let (t, f) = (field("SwapTotal:"), field("SwapFree:"));
        format!("swap total {t} free {f}")
    } else {
        Command::new("sysctl")
            .arg("vm.swapusage")
            .output()
            .ok()
            .map(|o| String::from_utf8(o.stdout).unwrap_or_default())
            .unwrap_or_default()
    };
    json!({
        "load_1m": l1,
        "load_5m": l5,
        "load_15m": l15,
        "swap": swap.trim(),
        "load_sample": load_sample.trim(),
        "rss_kb": rss_kb(),
        "label": "measured",
    })
}

/// The device of record: what ran, where. Every field has a fallback so a
/// missing tool degrades to "unknown" instead of failing the run.
pub fn host_specs() -> Value {
    let os = if Path::new("/usr/bin/sw_vers").exists() || cfg!(target_os = "macos") {
        let v = Command::new("sw_vers")
            .arg("-productVersion")
            .output()
            .ok()
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .map(|s| s.trim().to_string())
            .unwrap_or_default();
        format!("macOS {v}")
    } else {
        std::fs::read_to_string("/etc/os-release")
            .ok()
            .and_then(|txt| {
                txt.lines()
                    .find(|l| l.starts_with("PRETTY_NAME="))
                    .map(|l| l.trim_start_matches("PRETTY_NAME=").trim_matches('"').to_string())
            })
            .unwrap_or_else(|| "linux (unknown release)".into())
    };
    let arch = Command::new("uname")
        .arg("-m")
        .output()
        .ok()
        .map(|o| String::from_utf8(o.stdout).unwrap_or_default().trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| std::env::consts::ARCH.to_string());
    let cpu = if cfg!(target_os = "macos") {
        Command::new("sysctl")
            .args(["-n", "machdep.cpu.brand_string"])
            .output()
            .ok()
            .map(|o| String::from_utf8(o.stdout).unwrap_or_default().trim().to_string())
            .unwrap_or_default()
    } else {
        std::fs::read_to_string("/proc/cpuinfo")
            .ok()
            .and_then(|txt| {
                txt.lines()
                    .find(|l| l.starts_with("model name"))
                    .and_then(|l| l.split(':').nth(1))
                    .map(|s| s.trim().to_string())
            })
            .unwrap_or_default()
    };
    let cores = if cfg!(target_os = "macos") {
        Command::new("sysctl")
            .args(["-n", "hw.ncpu"])
            .output()
            .ok()
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0)
    } else {
        std::fs::read_to_string("/proc/cpuinfo")
            .map(|txt| txt.lines().filter(|l| l.starts_with("processor")).count())
            .unwrap_or(0)
    };
    let mem_bytes = if cfg!(target_os = "macos") {
        Command::new("sysctl")
            .args(["-n", "hw.memsize"])
            .output()
            .ok()
            .and_then(|o| String::from_utf8(o.stdout).ok())
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(0)
    } else {
        std::fs::read_to_string("/proc/meminfo")
            .ok()
            .and_then(|txt| {
                txt.lines()
                    .find(|l| l.starts_with("MemTotal:"))
                    .and_then(|l| l.split_whitespace().nth(1))
                    .and_then(|v| v.parse::<u64>().ok())
                    .map(|kb| kb * 1024)
            })
            .unwrap_or(0)
    };
    json!({
        "hostname": hostname(),
        "os": os,
        "arch": arch,
        "cpu": cpu,
        "cores": cores,
        "mem_bytes": mem_bytes,
        "toolchain": rustc_version(),
        "label": "measured",
    })
}

pub fn git_commit_sha() -> (String, bool) {
    let sha = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".into());
    let dirty = Command::new("git")
        .args(["status", "--porcelain"])
        .output()
        .ok()
        .map(|o| !o.stdout.is_empty())
        .unwrap_or(false);
    (sha, dirty)
}

pub fn rustc_version() -> String {
    Command::new("rustc")
        .arg("--version")
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "unknown".into())
}

/// `du -sk` in bytes (the bench's block-apparent size convention).
pub fn du_bytes(path: &Path) -> u64 {
    Command::new("du")
        .args(["-sk", &path.display().to_string()])
        .output()
        .ok()
        .and_then(|o| String::from_utf8(o.stdout).ok())
        .and_then(|s| s.split_whitespace().next().and_then(|x| x.parse().ok()))
        .unwrap_or(0)
        * 1024
}

pub fn sh(cmd: &str, args: &[&str], cwd: &Path) -> bool {
    Command::new(cmd)
        .args(args)
        .current_dir(cwd)
        .output()
        .map(|o| o.status.success())
        .unwrap_or(false)
}

/// sh with the child's stderr carried into the error: a failed baseline
/// cell should say why, in its own words.
pub fn sh_checked(cmd: &str, args: &[&str], cwd: &Path) -> Result<(), String> {
    let out = Command::new(cmd)
        .args(args)
        .current_dir(cwd)
        .output()
        .map_err(|e| {
            format!(
                "{cmd} spawn failed: {e} (cwd={}, cwd_exists={}, args={:?})",
                cwd.display(),
                cwd.exists(),
                args
            )
        })?;
    if out.status.success() {
        return Ok(());
    }
    let mut err = String::from_utf8_lossy(&out.stderr).trim().to_string();
    if err.is_empty() {
        err = String::from_utf8_lossy(&out.stdout).trim().to_string();
    }
    let tail: String = err.chars().rev().take(300).collect::<Vec<char>>().into_iter().rev().collect();
    Err(format!("{cmd} exited {:?}: {}", out.status.code(), tail))
}

/// Remove a path if it exists, file or directory, ignoring absence.
pub fn rm_rf(path: impl AsRef<Path>) {
    let p = path.as_ref();
    if p.is_dir() {
        let _ = std::fs::remove_dir_all(p);
    } else if p.exists() {
        let _ = std::fs::remove_file(p);
    }
}

/// A fresh scratch root for one eval run.
pub fn new_work_root() -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "nodusfs-eval-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs()
    ));
    std::fs::create_dir_all(&root).unwrap();
    root
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn adjacent_seeds_produce_distinct_bodies() {
        let a = small_write_body(0, 0);
        let b = small_write_body(0, 1);
        assert_ne!(&a[..64], &b[..64], "adjacent seeds must not collide");
        let pairs: Vec<Vec<u8>> = (0..3).map(|p| small_write_body(p, 0)).collect();
        let mut seen = HashSet::new();
        for v in pairs {
            assert!(seen.insert(v[0] as u64 * 1_000_000 + v[1] as u64), "pair-scoped bodies must differ");
        }
    }

    #[test]
    fn dedup_bodies_share_their_prefix_inside_a_pair() {
        let a = dedup_body(3, 0, 5);
        let b = dedup_body(3, 1, 5);
        assert_eq!(&a[..1912], &b[..1912], "same t within a pair shares the 1912-byte body");
        assert_ne!(&a[1912..], &b[1912..], "unique tails differ per session");
        let c = dedup_body(4, 0, 5);
        assert_ne!(&a[..64], &c[..64], "bodies must not dedup across pairs");
    }

    #[test]
    fn median_and_percentile_are_honest() {
        assert_eq!(median(&[]), 0.0);
        assert_eq!(median(&[3, 1, 2]), 2.0);
        assert_eq!(median(&[4, 1, 2, 3]), 2.5);
        assert_eq!(percentile_f64(vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0], 0.95), 10.0);
        assert_eq!(percentile_f64(Vec::new(), 0.5), 0.0);
    }

    #[test]
    fn ambient_and_host_parse_without_a_toolchain() {
        let a = ambient_snapshot();
        assert!(a["label"] == "measured");
        let h = host_specs();
        assert!(!h["arch"].as_str().unwrap_or("").is_empty());
    }
}
