// Copyright (c) 2026 Pranav Varshney and Nodus Factory contributors
// SPDX-License-Identifier: Apache-2.0

//! The pluggable baseline registry. A baseline is a named, self-describing
//! backend that implements the ops the workload battery drives; the
//! registry is the extension point, and nothing above it changes to add a
//! row: a Linux machine implements `Backend` for ext4, overlayfs, ZFS or
//! btrfs snapshot/clone, or a FUSE mount, registers it in `default_registry`
//! (or passes it at runtime through `--dir-baseline name=/mount/point` for
//! any mounted POSIX filesystem), and the same workloads run against it into
//! the same schema.
//!
//! Scoping rule (the honest one): NodusFS v0/v1 is a purpose-shaped store,
//! not a drop-in mount, so every backend declares which ops it supports and
//! every unsupported cell carries a stated reason in the report rather than
//! a silent gap.

use crate::fixture::{
    append_base_body, append_data_body, body_text, ctx_path, dedup_body, du_bytes, grow_append_body,
    grow_base_body, rm_rf, sh, sh_checked, small_write_body, teardown_body, time_ns, time_result,
};
use nodusfs::store::open_session_on;
use nodusfs::{AgentFs, AgentView, LayerId, NodusStore, StoreConfig};
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex};

/// The ops a workload battery drives against a backend.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Op {
    /// Session boot, warm: open the prepared session working set.
    Boot,
    /// Session boot, cold first open (the one-time pack build). Subject-only
    /// context row; macOS cannot drop the page cache without root.
    BootCold,
    /// Checkout-equivalent: materialize the big tree.
    Materialize,
    /// First-token context reads over the 10 context files.
    CtxReads,
    /// Small-file writes, 2 KiB transcript shape.
    SmallWrites,
    /// N appends after N creates (one append per file).
    Appends,
    /// Growing-file appends: one file appended N times (the ledger shape
    /// the tail-only append path exists for).
    GrowingAppends,
    /// Dedup metric: bytes on disk for the 8-session 90%-shared shape.
    DedupBytes,
    /// Large-file sequential write throughput (the known general-FS win).
    LargeSeqWrite,
    /// Large-file sequential read throughput.
    LargeSeqRead,
    /// Discard one session (create + discard, timed as a lifecycle).
    Teardown,
    /// Swarm bus roundtrip: publish, wake on the bus, read at the head.
    BusRoundtrip,
}

#[derive(Debug, Clone)]
pub enum Support {
    Yes,
    No(String),
}

/// The run's shared fixture context.
pub struct SuiteCtx {
    pub root: PathBuf,
    pub small_tree: PathBuf,
    pub big_tree: PathBuf,
    pub scale: crate::fixture::Scale,
}

/// The one true per-backend scratch dir: prepare and every timed run must
/// land on the same path, so both go through this helper.
pub fn backend_dir(ctx: &SuiteCtx, id: &str) -> PathBuf {
    ctx.root.join(format!("backend-{id}"))
}

/// Per-op parameters for one timed run inside one A/B pair.
pub struct OpParams<'a> {
    pub ctx: &'a SuiteCtx,
    /// The backend's own scratch dir under the run root.
    pub dir: &'a Path,
    /// The pair index: content seeds are pair-scoped so a later pair never
    /// dedups against an earlier one (that would inflate the store side).
    pub pair_i: usize,
    /// The pair's unique large buffer (large-file sequential workloads).
    pub large_buf: &'a [u8],
}

/// What one timed run produced: per-op samples in nanoseconds for time
/// metrics, per-run values for metric workloads (bytes, rates), plus an
/// optional note and extra evidence values.
#[derive(Debug, Default)]
pub struct RunOut {
    pub samples_ns: Vec<u64>,
    pub values: Vec<f64>,
    pub note: Option<String>,
    pub extra: Option<Value>,
}

impl RunOut {
    pub fn timed(samples: Vec<u64>) -> RunOut {
        RunOut { samples_ns: samples, values: Vec::new(), note: None, extra: None }
    }

    pub fn valued(values: Vec<f64>, note: Option<String>, extra: Option<Value>) -> RunOut {
        RunOut { samples_ns: Vec::new(), values, note, extra }
    }

    pub fn with_note(mut self, note: impl Into<String>) -> RunOut {
        self.note = Some(note.into());
        self
    }

    pub fn with_extra(mut self, extra: Value) -> RunOut {
        self.extra = Some(extra);
        self
    }
}

/// A comparable backend: a baseline, an internal control, or the NodusFS
/// subject itself. Implementations describe their own ops, so a report row
/// never has to guess what was measured.
pub trait Backend {
    fn id(&self) -> String;
    fn title(&self) -> String;
    fn family(&self) -> &'static str;
    fn support(&self, op: Op) -> Support;
    /// Idempotent setup (mount a RAM disk, init the git repos, copy the
    /// fixture onto a mount). Untimed by definition and recorded as setup.
    fn prepare(&self, ctx: &SuiteCtx) -> Result<(), String>;
    fn cleanup(&self);
    fn run(&self, op: Op, p: &OpParams) -> Result<RunOut, String>;
}

fn no_mount() -> Support {
    Support::No(
        "no distinct op on a mounted filesystem for this workload; the copy and git rows carry it".into(),
    )
}

fn boot_cold_control() -> Support {
    Support::No(
        "cold-open control is a NodusFS row; macOS cannot drop the page cache without root, so the warm steady-state row is the paired comparison".into(),
    )
}

fn no_bus() -> Support {
    Support::No(
        "a filesystem has no publish/wake bus; the swarm row is NodusFS against a raw socket echo".into(),
    )
}

fn no_file_ops() -> Support {
    Support::No(
        "after the materialization lands, reads and writes are the underlying volume's rows (the apfs row carries them); this flow adds no distinct file-op path".into(),
    )
}

// ---------------------------------------------------------------- APFS

/// The device's root volume. Its materialization cells are the cp -R and
/// cp -c rows (a tree copy IS the materialization op on a plain FS), so the
/// APFS row itself carries reads, writes, appends, boot, teardown, dedup,
/// and the large-file rows where a general FS is known to win.
#[derive(Default)]
pub struct ApfsBackend;

impl ApfsBackend {
    pub fn new() -> Self {
        ApfsBackend
    }
}

impl Backend for ApfsBackend {
    fn id(&self) -> String {
        "apfs".into()
    }

    fn title(&self) -> String {
        "APFS: the device's root volume (the general-purpose filesystem row)".into()
    }

    fn family(&self) -> &'static str {
        "fs"
    }

    fn support(&self, op: Op) -> Support {
        match op {
            Op::Boot | Op::CtxReads | Op::SmallWrites | Op::Appends | Op::GrowingAppends
            | Op::DedupBytes | Op::LargeSeqWrite | Op::LargeSeqRead | Op::Teardown => Support::Yes,
            Op::BootCold => boot_cold_control(),
            Op::Materialize => no_mount(),
            Op::BusRoundtrip => no_bus(),
        }
    }

    fn prepare(&self, ctx: &SuiteCtx) -> Result<(), String> {
        let dir = backend_dir(ctx, "apfs");
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let tree = dir.join("prepared-tree");
        let ok = sh("cp", &["-R", &ctx.small_tree.display().to_string(), &tree.display().to_string()], &dir);
        if !ok {
            return Err("cp -R of the fixture tree failed".into());
        }
        Ok(())
    }

    fn cleanup(&self) {}

    fn run(&self, op: Op, p: &OpParams) -> Result<RunOut, String> {
        let dir = p.dir;
        match op {
            Op::Boot | Op::BootCold => {
                let tree = dir.join("prepared-tree");
                let ctx_paths: Vec<PathBuf> =
                    (0..10).map(|i| tree.join("context").join(format!("ctx-{i:02}.md"))).collect();
                let mut samples = Vec::new();
                for _ in 0..p.ctx.scale.boot_opens {
                    let t = time_ns(|| {
                        let _ = std::fs::read_dir(&tree);
                        for f in &ctx_paths {
                            let _ = std::fs::metadata(f);
                        }
                    });
                    samples.push(t);
                }
                Ok(RunOut::timed(samples).with_note(
                    "open the prepared session tree and stat its 10 context files (the session-open op on a plain FS)",
                ))
            }
            Op::CtxReads => {
                let tree = dir.join("prepared-tree");
                let ctx_paths: Vec<PathBuf> =
                    (0..10).map(|i| tree.join("context").join(format!("ctx-{i:02}.md"))).collect();
                let mut samples = Vec::new();
                for _ in 0..p.ctx.scale.ctx_iters {
                    for f in &ctx_paths {
                        let f = f.clone();
                        samples.push(time_ns(|| {
                            let _ = std::fs::read(&f);
                        }));
                    }
                }
                Ok(RunOut::timed(samples).with_note("std::fs::read of the 10 context files, warm page cache"))
            }
            Op::SmallWrites => {
                let w4 = dir.join(format!("w4-{}", p.pair_i));
                std::fs::create_dir_all(&w4).map_err(|e| e.to_string())?;
                let mut samples = Vec::new();
                let mut failures = 0usize;
                for i in 0..p.ctx.scale.small_writes {
                    let path = w4.join(format!("f{i:05}.md"));
                    let data = small_write_body(p.pair_i, i);
                    samples.push(time_ns(|| {
                        if std::fs::write(&path, &data).is_err() {
                            failures += 1;
                        }
                    }));
                }
                rm_rf(&w4);
                if failures > 0 {
                    return Err(format!("{failures} of {} small writes failed", p.ctx.scale.small_writes));
                }
                Ok(RunOut::timed(samples).with_note("std::fs::write, one 2 KiB file per op, fresh dir per run"))
            }
            Op::Appends => {
                let w4 = dir.join(format!("w4a-{}", p.pair_i));
                std::fs::create_dir_all(&w4).map_err(|e| e.to_string())?;
                for i in 0..p.ctx.scale.append_files {
                    let _ = std::fs::write(w4.join(format!("f{i:05}.md")), append_base_body(p.pair_i, i));
                }
                let mut samples = Vec::new();
                for i in 0..p.ctx.scale.append_files {
                    let path = w4.join(format!("f{i:05}.md"));
                    let data = append_data_body(p.pair_i, i);
                    samples.push(time_ns(|| {
                        if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&path) {
                            use std::io::Write;
                            let _ = f.write_all(&data);
                        }
                    }));
                }
                rm_rf(&w4);
                Ok(RunOut::timed(samples).with_note("open+append 512 B after N untimed creates"))
            }
            Op::GrowingAppends => {
                let path = dir.join(format!("grow-{}.log", p.pair_i));
                let _ = std::fs::write(&path, grow_base_body(p.pair_i));
                let mut samples = Vec::new();
                for i in 0..p.ctx.scale.growing_appends {
                    let data = grow_append_body(p.pair_i, i);
                    samples.push(time_ns(|| {
                        if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&path) {
                            use std::io::Write;
                            let _ = f.write_all(&data);
                        }
                    }));
                }
                rm_rf(&path);
                Ok(RunOut::timed(samples).with_note("one file appended N times; the syscall is O(append) by construction"))
            }
            Op::DedupBytes => {
                let mut total = 0f64;
                for s in 0..p.ctx.scale.dedup_sessions {
                    let tree = dir.join(format!("dedup-{}-{s}", p.pair_i));
                    std::fs::create_dir_all(&tree).map_err(|e| e.to_string())?;
                    std::fs::create_dir_all(tree.join("session")).map_err(|e| e.to_string())?;
                    for t in 0..p.ctx.scale.transcripts {
                        std::fs::write(
                            tree.join("session").join(format!("t{t:03}.md")),
                            dedup_body(p.pair_i, s, t),
                        )
                        .map_err(|e| e.to_string())?;
                    }
                    total += du_bytes(&tree) as f64;
                    rm_rf(&tree);
                }
                Ok(RunOut::valued(
                    vec![total],
                    Some("8 independent trees on the volume; du -sk sums apparent block usage (any block sharing a clonefile hides stays hidden)".into()),
                    None,
                ))
            }
            Op::LargeSeqWrite | Op::LargeSeqRead => {
                let path = dir.join(format!("seq-{}.bin", p.pair_i));
                let buf = p.large_buf.to_vec();
                if op == Op::LargeSeqWrite {
                    let t = time_result(|| {
                        std::fs::write(&path, &buf).map_err(|e| format!("large write failed: {e}"))
                    })?;
                    let _ = std::fs::remove_file(&path);
                    Ok(RunOut::timed(vec![t]).with_note("std::fs::write of the whole buffer, one call"))
                } else {
                    std::fs::write(&path, &buf).map_err(|e| format!("large write failed: {e}"))?;
                    let t = time_ns(|| {
                        let _ = std::fs::read(&path);
                    });
                    let _ = std::fs::remove_file(&path);
                    Ok(RunOut::timed(vec![t]).with_note("std::fs::read of the file written untimed in the same run"))
                }
            }
            Op::Teardown => {
                let mut samples = Vec::new();
                for s in 0..p.ctx.scale.teardown_sessions {
                    let td = dir.join(format!("td-{}-{s}", p.pair_i));
                    let data = teardown_body(p.pair_i, s);
                    samples.push(time_ns(|| {
                        let _ = std::fs::create_dir_all(&td);
                        let _ = std::fs::write(td.join("scratch.md"), &data);
                        let _ = std::fs::remove_dir_all(&td);
                    }));
                }
                Ok(RunOut::timed(samples).with_note("mkdir + write one 4 KiB file + rm -rf, per session (the discard lifecycle on a plain FS)"))
            }
            _ => Err(format!("{op:?} is not supported by apfs")),
        }
    }
}

// ---------------------------------------------------------------- tmpfs

/// The user-level RAM disk: hdiutil ram:// + HFS+ on macOS (no sudo, the
/// measured seam from docs/nodusfs.md section 7), /dev/shm on Linux. Fast,
/// volatile, not deduped: the honest raw-bandwidth ceiling row.
pub struct TmpfsBackend {
    dev: Mutex<Option<String>>,
    mount: Mutex<Option<PathBuf>>,
    /// Set in prepare when this machine cannot give the backend a real
    /// tmpfs: the row then measures a normal-directory path and says so
    /// instead of wearing the tmpfs label dishonestly.
    degraded: Mutex<Option<String>>,
}

/// The caveat marker the row note and the report both carry.
pub const TMPFS_DEGRADED_PREFIX: &str = "[not-a-tmpfs-row on this machine]";

fn fstype_of(path: &Path) -> Option<String> {
    // /proc/mounts: find the longest mount point that prefixes `path`.
    let mounts = std::fs::read_to_string("/proc/mounts").ok()?;
    let target = path.canonicalize().ok()?;
    let mut best: Option<(usize, String)> = None;
    for line in mounts.lines() {
        let mut it = line.split_whitespace();
        let mnt = it.nth(1)?;
        let fstype = it.next()?.to_string();
        let mnt = unescape_mount(mnt);
        let m = std::path::PathBuf::from(&mnt).canonicalize().ok()?;
        if target.starts_with(&m) {
            let len = m.as_os_str().len();
            if best.as_ref().map(|(l, _)| len > *l).unwrap_or(true) {
                best = Some((len, fstype));
            }
        }
    }
    best.map(|(_, fstype)| fstype)
}

fn unescape_mount(mnt: &str) -> String {
    // /proc/mounts escapes spaces as \040 and tabs as \011.
    mnt.replace("\\040", " ").replace("\\011", "\t")
}

impl TmpfsBackend {
    pub fn new() -> Self {
        TmpfsBackend {
            dev: Mutex::new(None),
            mount: Mutex::new(None),
            degraded: Mutex::new(None),
        }
    }

    fn mount(&self) -> Option<PathBuf> {
        self.mount.lock().unwrap().clone()
    }

    fn degraded_reason(&self) -> Option<String> {
        self.degraded.lock().unwrap().clone()
    }
}

impl Default for TmpfsBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl Backend for TmpfsBackend {
    fn id(&self) -> String {
        "tmpfs".into()
    }

    fn title(&self) -> String {
        let base = "tmpfs: a user-level RAM disk (hdiutil ram:// on macOS, /dev/shm on Linux); volatile, not durable, not deduped";
        match self.degraded_reason() {
            Some(reason) => format!("{base}; DEGRADED HERE: {reason}"),
            None => base.to_string(),
        }
    }

    fn family(&self) -> &'static str {
        "fs"
    }

    fn support(&self, op: Op) -> Support {
        match op {
            Op::Boot | Op::CtxReads | Op::SmallWrites | Op::Appends | Op::GrowingAppends
            | Op::DedupBytes | Op::Materialize | Op::LargeSeqWrite | Op::LargeSeqRead
            | Op::Teardown => Support::Yes,
            Op::BootCold => boot_cold_control(),
            Op::BusRoundtrip => no_bus(),
        }
    }

    fn prepare(&self, ctx: &SuiteCtx) -> Result<(), String> {
        let (mount, dev) = if cfg!(target_os = "macos") {
            let _ = Command::new("hdiutil").args(["detach", "/Volumes/noduseval", "-force"]).output();
            let sectors = ((ctx.scale.large_seq_bytes * 2 + 64 * 1024 * 1024) / 512).max(262_144);
            let out = Command::new("hdiutil")
                .args(["attach", &format!("ram://{sectors}"), "-nomount", "-nobrowse"])
                .output()
                .map_err(|e| format!("hdiutil attach failed: {e}"))?;
            let line = String::from_utf8_lossy(&out.stdout).to_string();
            let dev = line
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().next().map(String::from))
                .ok_or("hdiutil produced no device line")?;
            let ok = sh("diskutil", &["eraseVolume", "HFS+", "noduseval", &dev], &ctx.root);
            if !ok {
                let _ = Command::new("hdiutil").args(["detach", &dev]).output();
                return Err("diskutil eraseVolume failed".into());
            }
            (PathBuf::from("/Volumes/noduseval"), Some(dev))
        } else {
            // Linux: /dev/shm is the honest tmpfs row when the machine
            // actually mounts tmpfs there; otherwise the backend degrades
            // to a normal directory and every row it produces says so.
            let shm = PathBuf::from("/dev/shm");
            let real = if shm.is_dir() && fstype_of(&shm).as_deref() == Some("tmpfs") {
                true
            } else {
                *self.degraded.lock().unwrap() = Some(
                    "no tmpfs mount available (checked /dev/shm); the row measures the TMPDIR path below on its real filesystem".to_string(),
                );
                false
            };
            let mount = if real {
                shm.join("nodusfs-eval")
            } else {
                std::env::temp_dir().join("nodusfs-eval-dir")
            };
            std::fs::create_dir_all(&mount).map_err(|e| e.to_string())?;
            (mount, None)
        };
        let work = mount.join("work");
        std::fs::create_dir_all(&work).map_err(|e| e.to_string())?;
        let tree = work.join("prepared-tree");
        let ok = sh("cp", &["-R", &ctx.small_tree.display().to_string(), &tree.display().to_string()], &mount);
        if !ok {
            return Err("cp -R of the fixture tree onto the RAM disk failed".into());
        }
        *self.mount.lock().unwrap() = Some(mount);
        *self.dev.lock().unwrap() = dev;
        Ok(())
    }

    fn cleanup(&self) {
        if let Some(dev) = self.dev.lock().unwrap().take() {
            let _ = Command::new("hdiutil").args(["detach", &dev]).output();
        }
        if let Some(mount) = self.mount.lock().unwrap().take() {
            rm_rf(&mount);
        }
    }

    fn run(&self, op: Op, p: &OpParams) -> Result<RunOut, String> {
        let mut out = self.run_inner(op, p)?;
        if let Some(reason) = self.degraded_reason() {
            let prefix = format!("{TMPFS_DEGRADED_PREFIX} ({reason}) ");
            out.note = Some(match out.note.take() {
                Some(n) => format!("{prefix}{n}"),
                None => prefix.trim_end().to_string(),
            });
        }
        Ok(out)
    }
}

impl TmpfsBackend {
    fn run_inner(&self, op: Op, p: &OpParams) -> Result<RunOut, String> {
        let mount = self.mount().ok_or("backend not prepared")?;
        let dir = mount.join("work");
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        match op {
            Op::Boot | Op::BootCold => {
                let tree = dir.join("prepared-tree");
                let ctx_paths: Vec<PathBuf> =
                    (0..10).map(|i| tree.join("context").join(format!("ctx-{i:02}.md"))).collect();
                let mut samples = Vec::new();
                for _ in 0..p.ctx.scale.boot_opens {
                    let t = time_ns(|| {
                        let _ = std::fs::read_dir(&tree);
                        for f in &ctx_paths {
                            let _ = std::fs::metadata(f);
                        }
                    });
                    samples.push(t);
                }
                Ok(RunOut::timed(samples).with_note(
                    "open the prepared session tree and stat its 10 context files (the session-open op on a plain FS)",
                ))
            }
            Op::CtxReads => {
                let tree = dir.join("prepared-tree");
                let ctx_paths: Vec<PathBuf> =
                    (0..10).map(|i| tree.join("context").join(format!("ctx-{i:02}.md"))).collect();
                let mut samples = Vec::new();
                for _ in 0..p.ctx.scale.ctx_iters {
                    for f in &ctx_paths {
                        let f = f.clone();
                        samples.push(time_ns(|| {
                            let _ = std::fs::read(&f);
                        }));
                    }
                }
                Ok(RunOut::timed(samples).with_note("std::fs::read of the 10 context files from the RAM disk"))
            }
            Op::SmallWrites => {
                let w4 = dir.join(format!("w4-{}", p.pair_i));
                std::fs::create_dir_all(&w4).map_err(|e| e.to_string())?;
                let mut samples = Vec::new();
                for i in 0..p.ctx.scale.small_writes {
                    let path = w4.join(format!("f{i:05}.md"));
                    let data = small_write_body(p.pair_i, i);
                    samples.push(time_ns(|| {
                        let _ = std::fs::write(&path, &data);
                    }));
                }
                rm_rf(&w4);
                Ok(RunOut::timed(samples).with_note("std::fs::write on the RAM disk, one 2 KiB file per op"))
            }
            Op::Appends => {
                let w4 = dir.join(format!("w4a-{}", p.pair_i));
                std::fs::create_dir_all(&w4).map_err(|e| e.to_string())?;
                for i in 0..p.ctx.scale.append_files {
                    let _ = std::fs::write(w4.join(format!("f{i:05}.md")), append_base_body(p.pair_i, i));
                }
                let mut samples = Vec::new();
                for i in 0..p.ctx.scale.append_files {
                    let path = w4.join(format!("f{i:05}.md"));
                    let data = append_data_body(p.pair_i, i);
                    samples.push(time_ns(|| {
                        if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&path) {
                            use std::io::Write;
                            let _ = f.write_all(&data);
                        }
                    }));
                }
                rm_rf(&w4);
                Ok(RunOut::timed(samples).with_note("open+append 512 B after N untimed creates, on the RAM disk"))
            }
            Op::GrowingAppends => {
                let path = dir.join(format!("grow-{}.log", p.pair_i));
                let _ = std::fs::write(&path, grow_base_body(p.pair_i));
                let mut samples = Vec::new();
                for i in 0..p.ctx.scale.growing_appends {
                    let data = grow_append_body(p.pair_i, i);
                    samples.push(time_ns(|| {
                        if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&path) {
                            use std::io::Write;
                            let _ = f.write_all(&data);
                        }
                    }));
                }
                rm_rf(&path);
                Ok(RunOut::timed(samples).with_note("one file appended N times on the RAM disk"))
            }
            Op::DedupBytes => {
                let mut total = 0f64;
                for s in 0..p.ctx.scale.dedup_sessions {
                    let tree = dir.join(format!("dedup-{}-{s}", p.pair_i));
                    std::fs::create_dir_all(&tree).map_err(|e| e.to_string())?;
                    std::fs::create_dir_all(tree.join("session")).map_err(|e| e.to_string())?;
                    for t in 0..p.ctx.scale.transcripts {
                        std::fs::write(
                            tree.join("session").join(format!("t{t:03}.md")),
                            dedup_body(p.pair_i, s, t),
                        )
                        .map_err(|e| e.to_string())?;
                    }
                    total += du_bytes(&tree) as f64;
                    rm_rf(&tree);
                }
                Ok(RunOut::valued(
                    vec![total],
                    Some("8 independent trees on the RAM disk; du -sk sums apparent block usage".into()),
                    None,
                ))
            }
            Op::Materialize => {
                let mut samples = Vec::new();
                for k in 0..p.ctx.scale.materialize_ops {
                    let dst = dir.join(format!("mat-{}-{k}", p.pair_i));
                    let src = p.ctx.big_tree.display().to_string();
                    let d = dst.display().to_string();
                    let t = time_result(|| {
                        if sh("cp", &["-R", &src, &d], &dir) {
                            Ok(())
                        } else {
                            Err("cp -R onto the RAM disk failed".into())
                        }
                    })?;
                    samples.push(t);
                    rm_rf(&dst);
                }
                Ok(RunOut::timed(samples).with_note("cp -R of the big tree onto the RAM disk (the mounted-volume materialization row)"))
            }
            Op::LargeSeqWrite | Op::LargeSeqRead => {
                let path = dir.join(format!("seq-{}.bin", p.pair_i));
                let buf = p.large_buf.to_vec();
                if op == Op::LargeSeqWrite {
                    let t = time_result(|| {
                        std::fs::write(&path, &buf).map_err(|e| format!("large write failed: {e}"))
                    })?;
                    let _ = std::fs::remove_file(&path);
                    Ok(RunOut::timed(vec![t]).with_note("std::fs::write of the whole buffer onto the RAM disk"))
                } else {
                    std::fs::write(&path, &buf).map_err(|e| format!("large write failed: {e}"))?;
                    let t = time_ns(|| {
                        let _ = std::fs::read(&path);
                    });
                    let _ = std::fs::remove_file(&path);
                    Ok(RunOut::timed(vec![t]).with_note("std::fs::read from the RAM disk"))
                }
            }
            Op::Teardown => {
                let mut samples = Vec::new();
                for s in 0..p.ctx.scale.teardown_sessions {
                    let td = dir.join(format!("td-{}-{s}", p.pair_i));
                    let data = teardown_body(p.pair_i, s);
                    samples.push(time_ns(|| {
                        let _ = std::fs::create_dir_all(&td);
                        let _ = std::fs::write(td.join("scratch.md"), &data);
                        let _ = std::fs::remove_dir_all(&td);
                    }));
                }
                Ok(RunOut::timed(samples).with_note("mkdir + write + rm -rf per session, on the RAM disk"))
            }
            _ => Err(format!("{op:?} is not supported by tmpfs")),
        }
    }
}

// ---------------------------------------------------------------- git rows

fn git_available() -> Result<(), String> {
    let ok = Command::new("git").arg("--version").output().map(|o| o.status.success()).unwrap_or(false);
    if ok {
        Ok(())
    } else {
        Err("git is not on PATH".into())
    }
}

fn git_ident() -> [&'static str; 4] {
    ["-c", "user.email=bench@nodus-fs", "-c", "user.name=bench"]
}

fn init_repo(repo: &Path, fixture: &Path, name: &str) -> Result<(), String> {
    let _ = std::fs::remove_dir_all(repo);
    std::fs::create_dir_all(repo).map_err(|e| e.to_string())?;
    let dst = repo.join(name);
    let ok = sh("cp", &["-R", &fixture.display().to_string(), &dst.display().to_string()], repo);
    if !ok {
        return Err("cp -R of the fixture into the repo failed".into());
    }
    let ident = git_ident();
    if !sh("git", &["init", "-q", "."], repo)
        || !sh("git", &["add", "-A"], repo)
        || !sh(
            "git",
            &[ident[0], ident[1], ident[2], ident[3], "commit", "-q", "-m", "fixture"],
            repo,
        )
    {
        return Err("git init/add/commit of the fixture repo failed".into());
    }
    Ok(())
}

fn worktree_add(repo: &Path, dst: &Path) -> Result<(), String> {
    sh_checked(
        "git",
        &["worktree", "add", "-q", &dst.display().to_string(), "HEAD"],
        repo,
    )
}

fn worktree_remove(repo: &Path, dst: &Path) {
    let _ = Command::new("git")
        .args(["worktree", "remove", "--force", &dst.display().to_string()])
        .current_dir(repo)
        .output();
}

fn clone_shared(repo: &Path, dst: &Path, cwd: &Path) -> Result<(), String> {
    sh_checked(
        "git",
        &["clone", "-q", "--shared", &repo.display().to_string(), &dst.display().to_string()],
        cwd,
    )
}

/// The worktree row: `git worktree add` IS session boot in git's world; the
/// .git dir stays shared behind the worktrees, which is git's dedup model.
#[derive(Default)]
pub struct GitWorktreeBackend;

impl GitWorktreeBackend {
    pub fn new() -> Self {
        GitWorktreeBackend
    }
}

impl Backend for GitWorktreeBackend {
    fn id(&self) -> String {
        "git_worktree".into()
    }

    fn title(&self) -> String {
        "git worktree add: the agent session-boot flow today (repo + shared .git, checked-out tree per worktree)".into()
    }

    fn family(&self) -> &'static str {
        "git"
    }

    fn support(&self, op: Op) -> Support {
        match op {
            Op::Boot | Op::Materialize | Op::DedupBytes | Op::Teardown => Support::Yes,
            Op::BootCold => boot_cold_control(),
            Op::CtxReads | Op::SmallWrites | Op::Appends | Op::GrowingAppends | Op::LargeSeqWrite
            | Op::LargeSeqRead => no_file_ops(),
            Op::BusRoundtrip => no_bus(),
        }
    }

    fn prepare(&self, ctx: &SuiteCtx) -> Result<(), String> {
        git_available()?;
        let dir = backend_dir(ctx, "git_worktree");
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        init_repo(&dir.join("small-repo"), &ctx.small_tree, "fixture")?;
        init_repo(&dir.join("big-repo"), &ctx.big_tree, "big")?;
        Ok(())
    }

    fn cleanup(&self) {}

    fn run(&self, op: Op, p: &OpParams) -> Result<RunOut, String> {
        let dir = p.dir;
        match op {
            Op::Boot => {
                let repo = dir.join("small-repo");
                let mut samples = Vec::new();
                for k in 0..p.ctx.scale.boot_opens {
                    let dst = dir.join(format!("wt-{}-{k}", p.pair_i));
                    let t = time_result(|| worktree_add(&repo, &dst))?;
                    samples.push(t);
                    worktree_remove(&repo, &dst);
                }
                Ok(RunOut::timed(samples).with_note("git worktree add of the committed fixture tree, then an untimed worktree remove"))
            }
            Op::Materialize => {
                let repo = dir.join("big-repo");
                let mut samples = Vec::new();
                for k in 0..p.ctx.scale.materialize_ops {
                    let dst = dir.join(format!("mat-{}-{k}", p.pair_i));
                    let t = time_result(|| worktree_add(&repo, &dst))?;
                    samples.push(t);
                    worktree_remove(&repo, &dst);
                }
                Ok(RunOut::timed(samples).with_note("git worktree add of the big tree's repo (the checkout-equivalent row)"))
            }
            Op::DedupBytes => {
                let repo = dir.join("small-repo");
                let mut total = du_bytes(&repo) as f64;
                let mut worktrees = Vec::new();
                for s in 0..p.ctx.scale.dedup_sessions {
                    let dst = dir.join(format!("dwt-{}-{s}", p.pair_i));
                    worktree_add(&repo, &dst)?;
                    worktrees.push(dst.clone());
                    total += du_bytes(&dst) as f64;
                }
                for dst in &worktrees {
                    worktree_remove(&repo, dst);
                }
                Ok(RunOut::valued(
                    vec![total],
                    Some("repo (with the shared .git) plus 8 worktrees, du -sk summed; the .git sharing is git's dedup model and is counted once".into()),
                    None,
                ))
            }
            Op::Teardown => {
                let repo = dir.join("small-repo");
                let mut samples = Vec::new();
                for s in 0..p.ctx.scale.teardown_sessions {
                    let dst = dir.join(format!("td-{}-{s}", p.pair_i));
                    let repo2 = repo.clone();
                    let dst2 = dst.clone();
                    samples.push(time_result(move || {
                        worktree_add(&repo2, &dst2)?;
                        worktree_remove(&repo2, &dst2);
                        Ok(())
                    })?);
                }
                Ok(RunOut::timed(samples).with_note("git worktree add + git worktree remove --force per session (the discard lifecycle)"))
            }
            _ => Err(format!("{op:?} is not supported by git_worktree")),
        }
    }
}

/// The shared-clone row: `git clone --shared` reuses the source repo's
/// objects; each clone still checks out a full working tree.
#[derive(Default)]
pub struct GitCloneBackend;

impl GitCloneBackend {
    pub fn new() -> Self {
        GitCloneBackend
    }
}

impl Backend for GitCloneBackend {
    fn id(&self) -> String {
        "git_clone_shared".into()
    }

    fn title(&self) -> String {
        "git clone --shared: checkout flow with object sharing (each clone still writes a full working tree)".into()
    }

    fn family(&self) -> &'static str {
        "git"
    }

    fn support(&self, op: Op) -> Support {
        match op {
            Op::Boot | Op::Materialize | Op::DedupBytes | Op::Teardown => Support::Yes,
            Op::BootCold => boot_cold_control(),
            Op::CtxReads | Op::SmallWrites | Op::Appends | Op::GrowingAppends | Op::LargeSeqWrite
            | Op::LargeSeqRead => no_file_ops(),
            Op::BusRoundtrip => no_bus(),
        }
    }

    fn prepare(&self, ctx: &SuiteCtx) -> Result<(), String> {
        git_available()?;
        let dir = backend_dir(ctx, "git_clone_shared");
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        init_repo(&dir.join("small-repo"), &ctx.small_tree, "fixture")?;
        init_repo(&dir.join("big-repo"), &ctx.big_tree, "big")?;
        Ok(())
    }

    fn cleanup(&self) {}

    fn run(&self, op: Op, p: &OpParams) -> Result<RunOut, String> {
        let dir = p.dir;
        match op {
            Op::Boot => {
                let repo = dir.join("small-repo");
                let mut samples = Vec::new();
                for k in 0..p.ctx.scale.boot_opens {
                    let dst = dir.join(format!("cl-{}-{k}", p.pair_i));
                    let t = time_result(|| clone_shared(&repo, &dst, dir))?;
                    samples.push(t);
                    let _ = std::fs::remove_dir_all(&dst);
                }
                Ok(RunOut::timed(samples).with_note("git clone --shared of the committed fixture tree, then an untimed rm -rf"))
            }
            Op::Materialize => {
                let repo = dir.join("big-repo");
                let mut samples = Vec::new();
                for k in 0..p.ctx.scale.materialize_ops {
                    let dst = dir.join(format!("mat-{}-{k}", p.pair_i));
                    let t = time_result(|| clone_shared(&repo, &dst, dir))?;
                    samples.push(t);
                    let _ = std::fs::remove_dir_all(&dst);
                }
                Ok(RunOut::timed(samples).with_note("git clone --shared of the big tree's repo (the checkout-equivalent row)"))
            }
            Op::DedupBytes => {
                let repo = dir.join("small-repo");
                let mut total = du_bytes(&repo) as f64;
                let mut clones = Vec::new();
                for s in 0..p.ctx.scale.dedup_sessions {
                    let dst = dir.join(format!("dcl-{}-{s}", p.pair_i));
                    clone_shared(&repo, &dst, dir)?;
                    clones.push(dst.clone());
                    total += du_bytes(&dst) as f64;
                }
                for dst in &clones {
                    let _ = std::fs::remove_dir_all(dst);
                }
                Ok(RunOut::valued(
                    vec![total],
                    Some("source repo (with the shared objects) plus 8 shared clones, du -sk summed".into()),
                    None,
                ))
            }
            Op::Teardown => {
                let repo = dir.join("small-repo");
                let mut samples = Vec::new();
                for s in 0..p.ctx.scale.teardown_sessions {
                    let dst = dir.join(format!("td-{}-{s}", p.pair_i));
                    let repo2 = repo.clone();
                    let dst2 = dst.clone();
                    let dir2 = dir.to_path_buf();
                    samples.push(time_result(move || {
                        clone_shared(&repo2, &dst2, &dir2)?;
                        let _ = std::fs::remove_dir_all(&dst2);
                        Ok(())
                    })?);
                }
                Ok(RunOut::timed(samples).with_note("git clone --shared + rm -rf per session (the discard lifecycle)"))
            }
            _ => Err(format!("{op:?} is not supported by git_clone_shared")),
        }
    }
}

// ---------------------------------------------------------------- copy rows

fn cp_clone_args() -> Vec<&'static str> {
    if cfg!(target_os = "macos") {
        vec!["-cR"]
    } else {
        vec!["--reflink=auto", "-R"]
    }
}

fn cp_label() -> &'static str {
    if cfg!(target_os = "macos") {
        "cp -c"
    } else {
        "cp --reflink"
    }
}

/// One shared implementation for the two copy rows (they differ only in the
/// cp flags: full copy vs clone/reflink).
fn run_copy_backend(
    args: &[&str],
    op: Op,
    p: &OpParams,
    dir: &Path,
    label: &'static str,
    note_suffix: &str,
) -> Result<RunOut, String> {
    match op {
        Op::Boot => {
            let mut samples = Vec::new();
            for k in 0..p.ctx.scale.boot_opens {
                let dst = dir.join(format!("boot-{}-{k}", p.pair_i));
                let src = p.ctx.small_tree.display().to_string();
                let d = dst.display().to_string();
                let mut cargs: Vec<&str> = args.to_vec();
                cargs.push(&src);
                cargs.push(&d);
                let t = time_result(|| sh_checked("cp", &cargs, dir))?;
                samples.push(t);
                let _ = std::fs::remove_dir_all(&dst);
            }
            Ok(RunOut::timed(samples).with_note(format!(
                "{label} of the small session tree (the session-open equivalent in a copy-flow world){note_suffix}"
            )))
        }
        Op::Materialize => {
            let mut samples = Vec::new();
            for k in 0..p.ctx.scale.materialize_ops {
                let dst = dir.join(format!("mat-{}-{k}", p.pair_i));
                let src = p.ctx.big_tree.display().to_string();
                let d = dst.display().to_string();
                let mut cargs: Vec<&str> = args.to_vec();
                cargs.push(&src);
                cargs.push(&d);
                let t = time_result(|| sh_checked("cp", &cargs, dir))?;
                samples.push(t);
                let _ = std::fs::remove_dir_all(&dst);
            }
            Ok(RunOut::timed(samples).with_note(format!("{label} of the big tree (the checkout-equivalent row){note_suffix}")))
        }
        Op::DedupBytes => {
            let mut total = 0f64;
            for s in 0..p.ctx.scale.dedup_sessions {
                let dst = dir.join(format!("ddup-{}-{s}", p.pair_i));
                let src = p.ctx.small_tree.display().to_string();
                let d = dst.display().to_string();
                let mut cargs: Vec<&str> = args.to_vec();
                cargs.push(&src);
                cargs.push(&d);
                sh_checked("cp", &cargs, dir)?;
                total += du_bytes(&dst) as f64;
                let _ = std::fs::remove_dir_all(&dst);
            }
            Ok(RunOut::valued(
                vec![total],
                Some("8 copies of the same session trees, du -sk summed; apparent block usage (a clone's shared blocks may or may not show once, so this row is an upper bound on the copies' disk use)".into()),
                None,
            ))
        }
        Op::Teardown => {
            let mut samples = Vec::new();
            for s in 0..p.ctx.scale.teardown_sessions {
                let dst = dir.join(format!("td-{}-{s}", p.pair_i));
                let src = p.ctx.small_tree.display().to_string();
                let d = dst.display().to_string();
                let mut cargs: Vec<&str> = args.to_vec();
                cargs.push(&src);
                cargs.push(&d);
                let t = time_result(|| {
                    sh_checked("cp", &cargs, dir)?;
                    let _ = std::fs::remove_dir_all(&dst);
                    Ok(())
                })?;
                samples.push(t);
            }
            Ok(RunOut::timed(samples).with_note(format!("{label} + rm -rf per session (the discard lifecycle)")))
        }
        _ => Err(format!("{op:?} is not supported by {label}")),
    }
}

/// cp -R: the full-copy materialization row.
#[derive(Default)]
pub struct CopyRBackend;

impl CopyRBackend {
    pub fn new() -> Self {
        CopyRBackend
    }
}

impl Backend for CopyRBackend {
    fn id(&self) -> String {
        "cp_r".into()
    }

    fn title(&self) -> String {
        "cp -R: full tree copy (every byte rewritten)".into()
    }

    fn family(&self) -> &'static str {
        "copy"
    }

    fn support(&self, op: Op) -> Support {
        match op {
            Op::Boot | Op::Materialize | Op::DedupBytes | Op::Teardown => Support::Yes,
            Op::BootCold => boot_cold_control(),
            Op::CtxReads | Op::SmallWrites | Op::Appends | Op::GrowingAppends | Op::LargeSeqWrite
            | Op::LargeSeqRead => no_file_ops(),
            Op::BusRoundtrip => no_bus(),
        }
    }

    fn prepare(&self, ctx: &SuiteCtx) -> Result<(), String> {
        let dir = backend_dir(ctx, "cp_r");
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        Ok(())
    }

    fn cleanup(&self) {}

    fn run(&self, op: Op, p: &OpParams) -> Result<RunOut, String> {
        run_copy_backend(&["-R"], op, p, p.dir, "cp -R", "")
    }
}

/// cp -c (APFS clonefile on macOS; GNU cp --reflink on Linux, where btrfs
/// and XFS support it): the COW-clone materialization row a general FS
/// offers natively.
#[derive(Default)]
pub struct CopyCBackend;

impl CopyCBackend {
    pub fn new() -> Self {
        CopyCBackend
    }
}

impl Backend for CopyCBackend {
    fn id(&self) -> String {
        "cp_c".into()
    }

    fn title(&self) -> String {
        if cfg!(target_os = "macos") {
            "cp -c: APFS clonefile (block-level COW clone, same volume)".into()
        } else {
            "cp --reflink: block-level COW clone where the filesystem supports it (btrfs, XFS)".into()
        }
    }

    fn family(&self) -> &'static str {
        "copy"
    }

    fn support(&self, op: Op) -> Support {
        match op {
            Op::Boot | Op::Materialize | Op::DedupBytes | Op::Teardown => Support::Yes,
            Op::BootCold => boot_cold_control(),
            Op::CtxReads | Op::SmallWrites | Op::Appends | Op::GrowingAppends | Op::LargeSeqWrite
            | Op::LargeSeqRead => no_file_ops(),
            Op::BusRoundtrip => no_bus(),
        }
    }

    fn prepare(&self, ctx: &SuiteCtx) -> Result<(), String> {
        let dir = backend_dir(ctx, "cp_c");
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        Ok(())
    }

    fn cleanup(&self) {}

    fn run(&self, op: Op, p: &OpParams) -> Result<RunOut, String> {
        let args = cp_clone_args();
        run_copy_backend(&args, op, p, p.dir, cp_label(), "")
    }
}

// ---------------------------------------------------------------- mounted FS

/// Any mounted POSIX filesystem passed at runtime: the zero-code Linux lane
/// (ext4, overlayfs, JuiceFS, NFS, btrfs or ZFS mounts all work through
/// `--dir-baseline name=/mount/point`). The fixture is copied onto the
/// target untimed first, so rows measure the target FS, not the fixture's
/// source device.
pub struct DirBaseline {
    name: String,
    mount: PathBuf,
}

impl DirBaseline {
    pub fn new(name: String, mount: PathBuf) -> Self {
        DirBaseline { name, mount }
    }

    fn work(&self) -> PathBuf {
        self.mount.join("nodusfs-eval-work")
    }
}

impl Backend for DirBaseline {
    fn id(&self) -> String {
        self.name.clone()
    }

    fn title(&self) -> String {
        format!(
            "POSIX directory baseline on {} (configured via --dir-baseline; the mounted-FS row set)",
            self.mount.display()
        )
    }

    fn family(&self) -> &'static str {
        "mounted_fs"
    }

    fn support(&self, op: Op) -> Support {
        match op {
            Op::Boot | Op::CtxReads | Op::SmallWrites | Op::Appends | Op::GrowingAppends
            | Op::DedupBytes | Op::Materialize | Op::LargeSeqWrite | Op::LargeSeqRead
            | Op::Teardown => Support::Yes,
            Op::BootCold => boot_cold_control(),
            Op::BusRoundtrip => no_bus(),
        }
    }

    fn prepare(&self, _ctx: &SuiteCtx) -> Result<(), String> {
        if !self.mount.exists() {
            return Err(format!("mount point {} does not exist", self.mount.display()));
        }
        let work = self.work();
        let _ = std::fs::remove_dir_all(&work);
        std::fs::create_dir_all(&work).map_err(|e| e.to_string())?;
        Ok(())
    }

    fn cleanup(&self) {
        let _ = std::fs::remove_dir_all(self.work());
    }

    fn run(&self, op: Op, p: &OpParams) -> Result<RunOut, String> {
        let dir = self.work();
        match op {
            Op::Boot | Op::BootCold => {
                let mount_tree = self.ensure_tree(&dir, &p.ctx.small_tree)?;
                let ctx_paths: Vec<PathBuf> =
                    (0..10).map(|i| mount_tree.join("context").join(format!("ctx-{i:02}.md"))).collect();
                let mut samples = Vec::new();
                for _ in 0..p.ctx.scale.boot_opens {
                    let t = time_ns(|| {
                        let _ = std::fs::read_dir(&mount_tree);
                        for f in &ctx_paths {
                            let _ = std::fs::metadata(f);
                        }
                    });
                    samples.push(t);
                }
                Ok(RunOut::timed(samples).with_note("open + stat walk over the fixture copied onto the mount (the session-open op)"))
            }
            Op::CtxReads => {
                let mount_tree = self.ensure_tree(&dir, &p.ctx.small_tree)?;
                let ctx_paths: Vec<PathBuf> =
                    (0..10).map(|i| mount_tree.join("context").join(format!("ctx-{i:02}.md"))).collect();
                let mut samples = Vec::new();
                for _ in 0..p.ctx.scale.ctx_iters {
                    for f in &ctx_paths {
                        let f = f.clone();
                        samples.push(time_ns(|| {
                            let _ = std::fs::read(&f);
                        }));
                    }
                }
                Ok(RunOut::timed(samples).with_note("std::fs::read of the 10 context files on the mount"))
            }
            Op::SmallWrites => {
                let w4 = dir.join(format!("w4-{}", p.pair_i));
                std::fs::create_dir_all(&w4).map_err(|e| e.to_string())?;
                let mut samples = Vec::new();
                for i in 0..p.ctx.scale.small_writes {
                    let path = w4.join(format!("f{i:05}.md"));
                    let data = small_write_body(p.pair_i, i);
                    samples.push(time_ns(|| {
                        let _ = std::fs::write(&path, &data);
                    }));
                }
                rm_rf(&w4);
                Ok(RunOut::timed(samples).with_note("std::fs::write on the mount, one 2 KiB file per op"))
            }
            Op::Appends => {
                let w4 = dir.join(format!("w4a-{}", p.pair_i));
                std::fs::create_dir_all(&w4).map_err(|e| e.to_string())?;
                for i in 0..p.ctx.scale.append_files {
                    let _ = std::fs::write(w4.join(format!("f{i:05}.md")), append_base_body(p.pair_i, i));
                }
                let mut samples = Vec::new();
                for i in 0..p.ctx.scale.append_files {
                    let path = w4.join(format!("f{i:05}.md"));
                    let data = append_data_body(p.pair_i, i);
                    samples.push(time_ns(|| {
                        if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&path) {
                            use std::io::Write;
                            let _ = f.write_all(&data);
                        }
                    }));
                }
                rm_rf(&w4);
                Ok(RunOut::timed(samples).with_note("open+append 512 B after N untimed creates, on the mount"))
            }
            Op::GrowingAppends => {
                let path = dir.join(format!("grow-{}.log", p.pair_i));
                let _ = std::fs::write(&path, grow_base_body(p.pair_i));
                let mut samples = Vec::new();
                for i in 0..p.ctx.scale.growing_appends {
                    let data = grow_append_body(p.pair_i, i);
                    samples.push(time_ns(|| {
                        if let Ok(mut f) = std::fs::OpenOptions::new().append(true).open(&path) {
                            use std::io::Write;
                            let _ = f.write_all(&data);
                        }
                    }));
                }
                rm_rf(&path);
                Ok(RunOut::timed(samples).with_note("one file appended N times on the mount"))
            }
            Op::DedupBytes => {
                let mut total = 0f64;
                for s in 0..p.ctx.scale.dedup_sessions {
                    let tree = dir.join(format!("dedup-{}-{s}", p.pair_i));
                    std::fs::create_dir_all(&tree).map_err(|e| e.to_string())?;
                    std::fs::create_dir_all(tree.join("session")).map_err(|e| e.to_string())?;
                    for t in 0..p.ctx.scale.transcripts {
                        std::fs::write(
                            tree.join("session").join(format!("t{t:03}.md")),
                            dedup_body(p.pair_i, s, t),
                        )
                        .map_err(|e| e.to_string())?;
                    }
                    total += du_bytes(&tree) as f64;
                    rm_rf(&tree);
                }
                Ok(RunOut::valued(
                    vec![total],
                    Some("8 independent trees on the mount; du -sk sums apparent block usage (block sharing a clone or reflink hides stays hidden)".into()),
                    None,
                ))
            }
            Op::Materialize => {
                let mut samples = Vec::new();
                for k in 0..p.ctx.scale.materialize_ops {
                    let dst = dir.join(format!("mat-{}-{k}", p.pair_i));
                    let src = p.ctx.big_tree.display().to_string();
                    let d = dst.display().to_string();
                    let t = time_result(|| {
                        if sh("cp", &["-R", &src, &d], &dir) {
                            Ok(())
                        } else {
                            Err("cp -R onto the mount failed".into())
                        }
                    })?;
                    samples.push(t);
                    rm_rf(&dst);
                }
                Ok(RunOut::timed(samples).with_note("cp -R of the big tree onto the mount (the mounted-volume materialization row)"))
            }
            Op::LargeSeqWrite | Op::LargeSeqRead => {
                let path = dir.join(format!("seq-{}.bin", p.pair_i));
                let buf = p.large_buf.to_vec();
                if op == Op::LargeSeqWrite {
                    let t = time_result(|| {
                        std::fs::write(&path, &buf).map_err(|e| format!("large write failed: {e}"))
                    })?;
                    let _ = std::fs::remove_file(&path);
                    Ok(RunOut::timed(vec![t]).with_note("std::fs::write of the whole buffer on the mount"))
                } else {
                    std::fs::write(&path, &buf).map_err(|e| format!("large write failed: {e}"))?;
                    let t = time_ns(|| {
                        let _ = std::fs::read(&path);
                    });
                    let _ = std::fs::remove_file(&path);
                    Ok(RunOut::timed(vec![t]).with_note("std::fs::read on the mount"))
                }
            }
            Op::Teardown => {
                let mut samples = Vec::new();
                for s in 0..p.ctx.scale.teardown_sessions {
                    let td = dir.join(format!("td-{}-{s}", p.pair_i));
                    let data = teardown_body(p.pair_i, s);
                    samples.push(time_ns(|| {
                        let _ = std::fs::create_dir_all(&td);
                        let _ = std::fs::write(td.join("scratch.md"), &data);
                        let _ = std::fs::remove_dir_all(&td);
                    }));
                }
                Ok(RunOut::timed(samples).with_note("mkdir + write + rm -rf per session, on the mount"))
            }
            _ => Err(format!("{op:?} is not supported by {}", self.name)),
        }
    }
}

// ---------------------------------------------------------------- controls

/// Internal control: the SAME NodusFS write path with the provenance
/// journal disabled. The W_JOURNAL pair is this control against the
/// subject, so the journal's cost is measured, not asserted.
pub struct JournalOffControl {
    driver: NodusDriver,
}

impl JournalOffControl {
    pub fn new() -> Self {
        JournalOffControl { driver: NodusDriver::new_control() }
    }
}

impl Default for JournalOffControl {
    fn default() -> Self {
        Self::new()
    }
}

impl Backend for JournalOffControl {
    fn id(&self) -> String {
        "journal_off".into()
    }

    fn title(&self) -> String {
        "NodusFS with the provenance journal disabled (internal control: the store's own write path, journal off)".into()
    }

    fn family(&self) -> &'static str {
        "control"
    }

    fn support(&self, op: Op) -> Support {
        match op {
            Op::SmallWrites | Op::Appends | Op::GrowingAppends => Support::Yes,
            _ => Support::No(
                "this control exists to isolate the journal's cost on the write paths; the other rows are the apfs/tmpfs/copy/git set".into(),
            ),
        }
    }

    fn prepare(&self, ctx: &SuiteCtx) -> Result<(), String> {
        self.driver.prepare(ctx)
    }

    fn cleanup(&self) {
        self.driver.cleanup()
    }

    fn run(&self, op: Op, p: &OpParams) -> Result<RunOut, String> {
        self.driver.run(op, p)
    }
}

/// Internal control: the SAME fresh-store shape as the journal_off control
/// but with the provenance journal enabled. W_JOURNAL pairs these two so the
/// journal's cost is measured between two stores whose only difference is
/// the journal flag (fresh store, same sealed layers, same idle history).
pub struct JournalOnControl {
    driver: NodusDriver,
}

impl JournalOnControl {
    pub fn new() -> Self {
        JournalOnControl { driver: NodusDriver::new_journal_on_control() }
    }
}

impl Default for JournalOnControl {
    fn default() -> Self {
        Self::new()
    }
}

impl Backend for JournalOnControl {
    fn id(&self) -> String {
        "journal_on".into()
    }

    fn title(&self) -> String {
        "NodusFS, journal enabled (internal control: a fresh store identical to the journal_off control except the journal flag)".into()
    }

    fn family(&self) -> &'static str {
        "control"
    }

    fn support(&self, op: Op) -> Support {
        match op {
            Op::SmallWrites | Op::Appends | Op::GrowingAppends => Support::Yes,
            _ => Support::No(
                "this control exists to isolate the journal's cost on the write paths; the other rows are the apfs/tmpfs/copy/git set".into(),
            ),
        }
    }

    fn prepare(&self, ctx: &SuiteCtx) -> Result<(), String> {
        self.driver.prepare(ctx)
    }

    fn cleanup(&self) {
        self.driver.cleanup()
    }

    fn run(&self, op: Op, p: &OpParams) -> Result<RunOut, String> {
        self.driver.run(op, p)
    }
}

/// Internal control for the bus row: the same payload over a raw Unix
/// socket echo. None of what the FS adds (durable publish, content
/// addressing, rebase, journal) is present here; that gap IS the product
/// being priced, and the row says so.
pub struct UdsEchoControl;

impl Backend for UdsEchoControl {
    fn id(&self) -> String {
        "uds_echo".into()
    }

    fn title(&self) -> String {
        "raw Unix-socket echo: same 16 KiB payload, length-prefixed pingpong; no durability, no dedup, no journal, no wake bus".into()
    }

    fn family(&self) -> &'static str {
        "control"
    }

    fn support(&self, op: Op) -> Support {
        match op {
            Op::BusRoundtrip => Support::Yes,
            _ => Support::No(
                "this control exists to price the bus row's transport floor; every other op is carried by the filesystem rows".into(),
            ),
        }
    }

    fn prepare(&self, _ctx: &SuiteCtx) -> Result<(), String> {
        Ok(())
    }

    fn cleanup(&self) {}

    fn run(&self, op: Op, p: &OpParams) -> Result<RunOut, String> {
        if op != Op::BusRoundtrip {
            return Err(format!("{op:?} is not supported by uds_echo"));
        }
        use std::io::{Read, Write};
        let (sock_a, sock_b) = std::os::unix::net::UnixStream::pair().map_err(|e| e.to_string())?;
        let echo_rx = sock_b.try_clone().map_err(|e| e.to_string())?;
        let mut echo_tx = sock_b.try_clone().map_err(|e| e.to_string())?;
        let echo = std::thread::spawn(move || {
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
        let payload = crate::fixture::bus_message(p.pair_i, 0, 1);
        let mut samples = Vec::new();
        for _ in 0..p.ctx.scale.bus_rounds {
            let payload = payload.clone();
            let mut w = sock_a.try_clone().map_err(|e| e.to_string())?;
            let mut r = sock_a.try_clone().map_err(|e| e.to_string())?;
            let t = time_ns(|| {
                let _ = w.write_all(&(payload.len() as u32).to_le_bytes());
                let _ = w.write_all(&payload);
                let _ = w.flush();
                let mut hdr = [0u8; 4];
                let _ = r.read_exact(&mut hdr);
                let n = u32::from_le_bytes(hdr) as usize;
                let mut buf = vec![0u8; n];
                let _ = r.read_exact(&mut buf);
            });
            samples.push(t);
        }
        drop(sock_a);
        let _ = echo.join();
        Ok(RunOut::timed(samples).with_note("length-prefixed 16 KiB echo over a socketpair, one round per sample"))
    }
}

// ---------------------------------------------------------------- subject

/// The NodusFS subject: one store per driver instance (the subject carries
/// the journal, the journal_off control does not). All ops go through the
/// frozen AgentFs/AgentView/SwarmView traits; the eval suite is a consumer,
/// not a fork of the internals.
pub struct NodusDriver {
    id: &'static str,
    journal: bool,
    control: bool,
    dir: Mutex<Option<PathBuf>>,
    main: Mutex<Option<Arc<NodusStore>>>,
    small_layer: Mutex<Option<LayerId>>,
    big_layer: Mutex<Option<LayerId>>,
    cold_taken: Mutex<bool>,
}

impl NodusDriver {
    pub fn new_subject() -> Self {
        NodusDriver {
            id: "nodusfs",
            journal: true,
            control: false,
            dir: Mutex::new(None),
            main: Mutex::new(None),
            small_layer: Mutex::new(None),
            big_layer: Mutex::new(None),
            cold_taken: Mutex::new(false),
        }
    }

    fn new_control() -> Self {
        Self::new_control_inner("journal_off", false)
    }

    fn new_journal_on_control() -> Self {
        Self::new_control_inner("journal_on", true)
    }

    fn new_control_inner(id: &'static str, journal: bool) -> Self {
        NodusDriver {
            id,
            journal,
            control: true,
            dir: Mutex::new(None),
            main: Mutex::new(None),
            small_layer: Mutex::new(None),
            big_layer: Mutex::new(None),
            cold_taken: Mutex::new(false),
        }
    }

    /// The subject's live store handle (the ours-only curves reuse it).
    pub fn store(&self) -> Arc<NodusStore> {
        self.main.lock().unwrap().clone().expect("subject not prepared")
    }

    pub fn small_layer(&self) -> LayerId {
        self.small_layer.lock().unwrap().clone().expect("subject not prepared")
    }

    pub fn big_layer(&self) -> LayerId {
        self.big_layer.lock().unwrap().clone().expect("subject not prepared")
    }

    pub fn dir(&self) -> PathBuf {
        self.dir.lock().unwrap().clone().expect("subject not prepared")
    }
}

impl Backend for NodusDriver {
    fn id(&self) -> String {
        self.id.into()
    }

    fn title(&self) -> String {
        if self.control {
            "NodusFS, journal disabled (internal control)".into()
        } else {
            "NodusFS v0 store + v1.1 write path: COW sessions over shared immutable layers, RAM-first tiering, packed segments, provenance journal, swarm bus".into()
        }
    }

    fn family(&self) -> &'static str {
        if self.control {
            "control"
        } else {
            "subject"
        }
    }

    fn support(&self, op: Op) -> Support {
        if self.control {
            return match op {
                Op::SmallWrites | Op::Appends | Op::GrowingAppends => Support::Yes,
                _ => Support::No(
                    "this control exists to isolate the journal's cost on the write paths".into(),
                ),
            };
        }
        match op {
            Op::Boot | Op::BootCold | Op::Materialize | Op::CtxReads | Op::SmallWrites
            | Op::Appends | Op::GrowingAppends | Op::DedupBytes | Op::LargeSeqWrite
            | Op::LargeSeqRead | Op::Teardown | Op::BusRoundtrip => Support::Yes,
        }
    }

    fn prepare(&self, ctx: &SuiteCtx) -> Result<(), String> {
        let dir = backend_dir(ctx, self.id);
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let cfg = StoreConfig {
            root: dir.join("store"),
            ram_budget_bytes: 256 * 1024 * 1024,
            journal_enabled: self.journal,
            use_pack: true,
            compression_level: 3,
        };
        let store = NodusStore::open(cfg).map_err(|e| e.to_string())?;
        let small = store.seal_snapshot(&ctx.small_tree).map_err(|e| e.to_string())?;
        let big = store.seal_snapshot(&ctx.big_tree).map_err(|e| e.to_string())?;
        *self.main.lock().unwrap() = Some(store);
        *self.small_layer.lock().unwrap() = Some(small);
        *self.big_layer.lock().unwrap() = Some(big);
        *self.dir.lock().unwrap() = Some(dir);
        Ok(())
    }

    fn cleanup(&self) {
        if let Some(dir) = self.dir.lock().unwrap().take() {
            rm_rf(&dir);
        }
        *self.main.lock().unwrap() = None;
    }

    fn run(&self, op: Op, p: &OpParams) -> Result<RunOut, String> {
        let store = self.main.lock().unwrap().clone().ok_or("backend not prepared")?;
        let fe = |e: nodusfs::FsError| -> String { format!("nodusfs: {e}") };
        match op {
            Op::BootCold => {
                {
                    let mut taken = self.cold_taken.lock().unwrap();
                    if *taken {
                        return Ok(RunOut::timed(Vec::new()).with_note("cold-open control already taken this run"));
                    }
                    *taken = true;
                }
                let base = self.small_layer();
                let t = time_result(move || {
                    let held = open_session_on(&store, Some(base)).map_err(fe)?;
                    std::mem::forget(held);
                    Ok(())
                })?;
                Ok(RunOut::timed(vec![t]).with_note(
                    "first open of the layer in a fresh store: includes the one-time pack build; the handle is leaked (the pack build is the cold cost, teardown is the teardown row)",
                ))
            }
            Op::Boot => {
                let base = self.small_layer();
                let mut samples = Vec::new();
                let mut held: Vec<nodusfs::session::Session> = Vec::new();
                for _ in 0..p.ctx.scale.boot_opens {
                    let t = time_result(|| {
                        held.push(open_session_on(&store, Some(base.clone())).map_err(fe)?);
                        Ok(())
                    })?;
                    samples.push(t);
                }
                drop(held);
                Ok(RunOut::timed(samples).with_note(
                    "open_session over the sealed fixture layer (COW view open; the handles' drop is untimed and priced by the teardown row)",
                ))
            }
            Op::Materialize => {
                let big = self.big_layer();
                let dest = self.dir().join(format!("materialize-{}", p.pair_i));
                let mut samples = Vec::new();
                for _ in 0..p.ctx.scale.materialize_ops {
                    let t = time_result(|| {
                        store.materialize(&big, &dest).map_err(fe)?;
                        Ok(())
                    })?;
                    samples.push(t);
                    let _ = std::fs::remove_dir_all(&dest);
                }
                Ok(RunOut::timed(samples).with_note(
                    "materialize the sealed big-tree layer into a real directory (the checkout-equivalent row)",
                ))
            }
            Op::CtxReads => {
                let base = self.small_layer();
                let view = open_session_on(&store, Some(base)).map_err(fe)?;
                let paths: Vec<String> = (0..10).map(ctx_path).collect();
                for path in &paths {
                    let _ = AgentView::read(&view, path);
                }
                let mut samples = Vec::new();
                for _ in 0..p.ctx.scale.ctx_iters {
                    for path in &paths {
                        let path = path.clone();
                        samples.push(time_ns(|| {
                            let _ = AgentView::read(&view, &path);
                        }));
                    }
                }
                let pack_hits = view.stats().pack_hits;
                drop(view);
                Ok(RunOut::timed(samples)
                    .with_note("AgentView::read of the 10 context files after one untimed warm pass (the steady-state agent regime)")
                    .with_extra(json!({ "pack_hits": pack_hits })))
            }
            Op::SmallWrites => {
                let mut view = open_session_on(&store, None).map_err(fe)?;
                let mut samples = Vec::new();
                for i in 0..p.ctx.scale.small_writes {
                    let path = format!("scratch/f{i:05}.md");
                    let data = small_write_body(p.pair_i, i);
                    let t = time_result(|| {
                        AgentView::write(&mut view, &path, &data).map_err(fe)?;
                        Ok(())
                    })?;
                    samples.push(t);
                }
                let vs = view.stats();
                drop(view);
                Ok(RunOut::timed(samples)
                    .with_note("AgentView::write, one 2 KiB file per op, fresh session per run")
                    .with_extra(json!({ "bytes_written": vs.bytes_written })))
            }
            Op::Appends => {
                let mut view = open_session_on(&store, None).map_err(fe)?;
                for i in 0..p.ctx.scale.append_files {
                    AgentView::write(
                        &mut view,
                        &format!("scratch/f{i:05}.md"),
                        &append_base_body(p.pair_i, i),
                    )
                    .map_err(fe)?;
                }
                let mut samples = Vec::new();
                for i in 0..p.ctx.scale.append_files {
                    let path = format!("scratch/f{i:05}.md");
                    let data = append_data_body(p.pair_i, i);
                    let t = time_result(|| {
                        AgentView::append(&mut view, &path, &data).map_err(fe)?;
                        Ok(())
                    })?;
                    samples.push(t);
                }
                drop(view);
                Ok(RunOut::timed(samples).with_note(
                    "AgentView::append 512 B after N untimed creates (tail-only path: O(append) per op)",
                ))
            }
            Op::GrowingAppends => {
                let mut view = open_session_on(&store, None).map_err(fe)?;
                AgentView::write(&mut view, "ledger/main.log", &grow_base_body(p.pair_i)).map_err(fe)?;
                let mut samples = Vec::new();
                for i in 0..p.ctx.scale.growing_appends {
                    let data = grow_append_body(p.pair_i, i);
                    let t = time_result(|| {
                        AgentView::append(&mut view, "ledger/main.log", &data).map_err(fe)?;
                        Ok(())
                    })?;
                    samples.push(t);
                }
                drop(view);
                Ok(RunOut::timed(samples).with_note(
                    "one file appended N times through AgentView::append (the tail-only path's headline regime)",
                ))
            }
            Op::DedupBytes => {
                let dedup_dir = self.dir().join(format!("dedup-{}", p.pair_i));
                let _ = std::fs::remove_dir_all(&dedup_dir);
                let cfg = StoreConfig {
                    root: dedup_dir.join("store"),
                    ram_budget_bytes: 256 * 1024 * 1024,
                    journal_enabled: true,
                    use_pack: false,
                    compression_level: 3,
                };
                let ds = NodusStore::open(cfg).map_err(|e| e.to_string())?;
                for s in 0..p.ctx.scale.dedup_sessions {
                    let mut view = open_session_on(&ds, None).map_err(fe)?;
                    for t in 0..p.ctx.scale.transcripts {
                        let body = dedup_body(p.pair_i, s, t);
                        AgentView::write(&mut view, &format!("session-{s}/t{t:03}.md"), &body).map_err(fe)?;
                    }
                    AgentView::commit(&mut view).map_err(fe)?;
                    drop(view);
                }
                let st = ds.stats();
                let du = du_bytes(&dedup_dir.join("store").join("segments"));
                drop(ds);
                rm_rf(&dedup_dir);
                Ok(RunOut::valued(
                    vec![st.disk_bytes as f64],
                    Some("8 sessions x 200 transcript files (93.4% shared bodies) through one fresh store; the value is physical bytes stored (compressed, deduped); du of the segments dir is in the extras".into()),
                    Some(json!({
                        "logical_bytes": st.logical_bytes,
                        "dedup_saved_bytes": st.dedup_saved_bytes,
                        "chunks": st.chunks,
                        "segments_du_bytes": du,
                    })),
                ))
            }
            Op::LargeSeqWrite | Op::LargeSeqRead => {
                let seq_dir = self.dir().join(format!("seq-{}", p.pair_i));
                let _ = std::fs::remove_dir_all(&seq_dir);
                let cfg = StoreConfig {
                    root: seq_dir.join("store"),
                    ram_budget_bytes: 512 * 1024 * 1024,
                    journal_enabled: false,
                    use_pack: false,
                    compression_level: 3,
                };
                let ds = NodusStore::open(cfg).map_err(|e| e.to_string())?;
                let mut view = open_session_on(&ds, None).map_err(fe)?;
                let buf = p.large_buf;
                if op == Op::LargeSeqWrite {
                    let t = time_result(|| {
                        AgentView::write(&mut view, "large/blob.bin", buf).map_err(fe)?;
                        Ok(())
                    })?;
                    drop(view);
                    drop(ds);
                    rm_rf(&seq_dir);
                    Ok(RunOut::timed(vec![t]).with_note(
                        "AgentView::write of the whole buffer through the content-addressed store (chunked, compressed, deduped; journal off for this row so the FS cost is isolated)",
                    ))
                } else {
                    AgentView::write(&mut view, "large/blob.bin", buf).map_err(fe)?;
                    let t = time_ns(|| {
                        let _ = AgentView::read(&view, "large/blob.bin");
                    });
                    drop(view);
                    drop(ds);
                    rm_rf(&seq_dir);
                    Ok(RunOut::timed(vec![t]).with_note(
                        "AgentView::read of the file written untimed in the same run (the write filled the RAM tier, eviction proceeds as the read sweeps)",
                    ))
                }
            }
            Op::Teardown => {
                let base = self.small_layer();
                let mut samples = Vec::new();
                for s in 0..p.ctx.scale.teardown_sessions {
                    let data = teardown_body(p.pair_i, s);
                    let path = format!("teardown/{s}.md");
                    let t = time_result(|| {
                        let mut view = open_session_on(&store, Some(base.clone())).map_err(fe)?;
                        AgentView::write(&mut view, &path, &data).map_err(fe)?;
                        drop(view);
                        Ok(())
                    })?;
                    samples.push(t);
                }
                Ok(RunOut::timed(samples).with_note(
                    "open + one 4 KiB write + drop, per session (drop IS teardown: journal record, overlay released, references released)",
                ))
            }
            Op::BusRoundtrip => {
                let ns = format!("eval-crew-{}", p.pair_i);
                let seed_dir = self.dir().join(format!("swarm-seed-{}", p.pair_i));
                let _ = std::fs::remove_dir_all(&seed_dir);
                std::fs::create_dir_all(seed_dir.join("shared")).map_err(|e| e.to_string())?;
                std::fs::write(
                    seed_dir.join("shared/prompt.md"),
                    body_text(777 + p.pair_i as u64 * 1_000_000, 8192),
                )
                .map_err(|e| e.to_string())?;
                let seed_layer = store.seal_snapshot(&seed_dir).map_err(fe)?;
                let seed_manifest = store.manifest_for(&seed_layer).map_err(fe)?;
                store.swarm_commit(&ns, (*seed_manifest).clone(), None).map_err(fe)?;
                let mut writer = store.swarm_open(&ns).map_err(fe)?;
                let reader = store.swarm_open(&ns).map_err(fe)?;
                let mut samples = Vec::new();
                for i in 0..p.ctx.scale.bus_rounds {
                    let gen = store.swarm_generation();
                    let data = crate::fixture::bus_message(p.pair_i, i, 1);
                    let path = format!("bus/msg-{i:03}.bin");
                    let ns2 = ns.clone();
                    let t = time_result(|| -> Result<(), String> {
                        writer.write(&path, &data).map_err(fe)?;
                        writer.commit_to_swarm().map_err(fe)?;
                        let g = reader.swarm_wait(gen, std::time::Duration::from_secs(5));
                        if g <= gen {
                            return Err("the bus must wake the reader".into());
                        }
                        let head = store.swarm_head(&ns2).map_err(fe)?;
                        let head = head.ok_or("swarm head missing after publish")?;
                        let m = store.manifest_for(&head).map_err(fe)?;
                        let last = m.entries.last().ok_or("empty swarm head manifest")?.path.clone();
                        let _ = reader.read(&last).map_err(fe)?;
                        Ok(())
                    })?;
                    samples.push(t);
                }
                drop(writer);
                drop(reader);
                Ok(RunOut::timed(samples).with_note(
                    "writer publishes 16 KiB onto the namespace head, reader wakes on the bus generation and reads at the new head, per round",
                ))
            }
        }
    }
}

/// The default registry on this platform, in report order. A new baseline
/// (ext4, overlayfs, ZFS, btrfs snapshot/clone, FUSE) lands here as one
/// impl plus one line; nothing above the trait changes.
pub fn default_registry() -> Registry {
    Registry {
        backends: vec![
            Box::new(ApfsBackend::new()),
            Box::new(TmpfsBackend::new()),
            Box::new(GitWorktreeBackend::new()),
            Box::new(GitCloneBackend::new()),
            Box::new(CopyRBackend::new()),
            Box::new(CopyCBackend::new()),
            Box::new(JournalOnControl::new()),
            Box::new(JournalOffControl::new()),
            Box::new(UdsEchoControl),
        ],
    }
}

impl DirBaseline {
    fn ensure_tree(&self, dir: &Path, small_tree: &Path) -> Result<PathBuf, String> {
        let mount_tree = dir.join("prepared-tree");
        if !mount_tree.exists() {
            let ok = sh(
                "cp",
                &["-R", &small_tree.display().to_string(), &mount_tree.display().to_string()],
                dir,
            );
            if !ok {
                return Err("cp -R of the fixture onto the mount failed".into());
            }
        }
        Ok(mount_tree)
    }
}

/// The registry: baselines in report order, subject excluded (the engine
/// carries the subject separately).
pub struct Registry {
    pub backends: Vec<Box<dyn Backend>>,
}
