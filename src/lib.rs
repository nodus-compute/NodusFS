// Copyright (c) 2026 Pranav Varshney and NodusFS contributors
// SPDX-License-Identifier: Apache-2.0

//! NodusFS — a content-addressed, RAM-first, COW-per-session filesystem for
//! agent workloads. Design + frozen v0 interface: `docs/nodusfs.md`.
//!
//! The two traits below ARE the frozen v0 interface; everything else is
//! implementation. Consumers code against
//! `AgentFs`/`AgentView` so the prototype can be swapped for the FUSE-backed
//! mini-lane build without touching call sites.

pub use store::{NodusStore, open_session_on};
pub use gc_floating::{GcCandidate, GcMarker, GcMode, GcReport};

/// `eprintln!` that gives up quietly when nothing is reading: a run must outlive its terminal to save the work.
#[cfg(unix)]
macro_rules! say {
    ($($arg:tt)*) => {{
        use std::io::Write as _;
        let _ = writeln!(std::io::stderr(), $($arg)*);
    }};
}

#[cfg(unix)]
pub mod apply;
pub mod chunk;
#[cfg(target_os = "linux")]
pub mod fork;
pub mod gc;
pub mod gc_floating;
pub mod journal;
pub mod layer;
#[cfg(all(target_os = "linux", feature = "mount"))]
pub mod mount;
pub mod net;
pub mod pack;
pub mod pack_net;
pub mod posix;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod run;
pub mod segments;
pub mod session;
pub mod store;
pub mod svc;

use serde::{Deserialize, Serialize};
use std::fmt;
use std::path::PathBuf;

/// A content-addressed layer id: SHA-256 of the canonical manifest bytes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct LayerId(pub String);

impl fmt::Display for LayerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A chunk address: hex SHA-256 of the uncompressed chunk bytes.
pub type Addr = String;

#[derive(Debug)]
pub enum FsError {
    NotFound(String),
    Io(std::io::Error),
    Corrupt(String),
    BadLayer(String),
    /// Paths another writer changed since the publisher's base.
    Conflict(String),
}

impl fmt::Display for FsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FsError::NotFound(p) => write!(f, "not found: {p}"),
            FsError::Io(e) => write!(f, "io: {e}"),
            FsError::Corrupt(m) => write!(f, "corrupt: {m}"),
            FsError::BadLayer(m) => write!(f, "bad layer: {m}"),
            FsError::Conflict(m) => write!(f, "conflict: {m}"),
        }
    }
}

impl std::error::Error for FsError {}

impl From<std::io::Error> for FsError {
    fn from(e: std::io::Error) -> Self {
        FsError::Io(e)
    }
}

/// One entry's stat, the subset agent code asks for.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntryStat {
    pub size: u64,
    pub chunk_count: usize,
    /// Where the entry currently resolves: the session overlay or the base
    /// layer (the provenance journal separately records every mutation).
    pub source: &'static str,
}

/// Per-session accounting, the cache story at view granularity.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct ViewStats {
    pub reads: u64,
    pub writes: u64,
    /// Append ops this session ran (one per append; the appended bytes land
    /// in bytes_written).
    #[serde(default)]
    pub appends: u64,
    pub deletes: u64,
    pub bytes_read: u64,
    pub bytes_written: u64,
    /// Chunk fetches this session served from the mmap'd base pack (the
    /// zero-decompression path). The authoritative RAM-tier hit/miss
    /// accounting lives in `StoreStats`, which is store-global by design.
    pub pack_hits: u64,
    pub commits: u64,
    pub journal_ops: u64,
    /// Publish-path phase accounting (the publish-path pass attribution):
    /// cumulative per-session time blocked in the group sync before a
    /// swarm publish, inside the publish call (lock wait + merge + head
    /// move), and in the post-publish adoption (reference transfer, base
    /// manifest load), plus the optimistic loop's CAS attempts.
    #[serde(default)]
    pub swarm_sync_wait_us: u64,
    #[serde(default)]
    pub swarm_publish_us: u64,
    #[serde(default)]
    pub swarm_adopt_us: u64,
    #[serde(default)]
    pub swarm_cas_attempts: u64,
}

/// Store-wide accounting — hit rate per GB of RAM is a first-class output.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct StoreStats {
    /// Chunk reads served from the RAM tier.
    pub ram_hits: u64,
    /// Chunk reads that went to disk.
    pub ram_misses: u64,
    /// Bytes currently resident in the RAM tier.
    pub ram_bytes: u64,
    pub ram_evictions: u64,
    /// Logical bytes stored minus physical bytes stored (dedup + compression).
    pub dedup_saved_bytes: u64,
    /// Logical bytes across all stored content.
    pub logical_bytes: u64,
    /// Physical bytes in the object store (compressed, deduped).
    pub disk_bytes: u64,
    /// Distinct chunks stored.
    pub chunks: u64,
    /// Sessions currently open.
    pub sessions_open: u64,
    /// Diagnostic (the publish-path pass attribution): batched fdatasyncs
    /// run and their total wall time. The aggregate publish ceiling
    /// decomposes against these two numbers.
    #[serde(default)]
    pub group_syncs: u64,
    #[serde(default)]
    pub group_sync_total_us: u64,
    /// Diagnostic (the publish-path pass attribution): publish-lock
    /// acquisitions, their total held time, and the fast/rebase split of
    /// the speculative publish.
    #[serde(default)]
    pub publish_lock_holds: u64,
    #[serde(default)]
    pub publish_lock_hold_us: u64,
    /// GC runs completed (reap mode only; report runs change nothing).
    pub gc_runs: u64,
    /// Chunks physically reclaimed by gc (kept honest: disk_bytes and
    /// logical_bytes drop by exactly what a reap removed).
    pub gc_reaped_chunks: u64,
    pub gc_reaped_stored_bytes: u64,
    pub gc_reaped_logical_bytes: u64,
    /// The checkpoint epoch the last reap marked across.
    pub gc_last_epoch: u64,
}

/// Store configuration. `ram_budget_bytes` defaults to 256 MiB (§6).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoreConfig {
    pub root: PathBuf,
    pub ram_budget_bytes: u64,
    pub journal_enabled: bool,
    /// Serve base-layer reads through the mmap'd pack when present.
    pub use_pack: bool,
    /// zstd level for object compression (default 3; the bench measures the
    /// write-throughput tradeoff at level 1 vs 3).
    pub compression_level: i32,
}

impl StoreConfig {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        StoreConfig {
            root: root.into(),
            ram_budget_bytes: 256 * 1024 * 1024,
            journal_enabled: true,
            use_pack: true,
            compression_level: 3,
        }
    }
}

/// v1 swarm extension (ADDITIVE — the v0 interface stays frozen): the
/// swarm bus + blackboard operations. Agents communicate by committing to
/// a namespace head and waking on the bus; they claim work atomically.
pub trait SwarmView: AgentView {
    /// Atomic work-claim: move `from` to `to` in the session's swarm
    /// namespace head. `Ok(true)` = claimed (this agent owns it);
    /// `Ok(false)` = someone else claimed it or the target name is taken.
    /// Racing claims resolve serially in the store — the loser is told,
    /// never duplicated.
    fn try_claim(&mut self, from: &str, to: &str) -> Result<bool, FsError>;
    /// The namespace this session was opened on (None for plain sessions).
    fn swarm_ns(&self) -> Option<String>;
    /// Block until the swarm's bus generation exceeds `after` (or timeout).
    fn swarm_wait(&self, after: u64, timeout: std::time::Duration) -> u64;
    /// Publish this session's overlay onto the namespace head — the FS
    /// bus's send side. Rebases on conflict (the merge is against the
    /// CURRENT head, so concurrent writers converge instead of failing);
    /// every waiter wakes via the bus when the head moves.
    fn commit_to_swarm(&mut self) -> Result<LayerId, FsError>;
}

/// Scoped worker-pool size for the parallel pipeline: one worker per core,
/// capped by the work (never more workers than items).
pub(crate) fn worker_count(work: usize) -> usize {
    let cores = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4);
    cores.min(work).max(1)
}

/// The frozen v0 store facade.
pub trait AgentFs: Send + Sync {
    fn open_session(&self, base: Option<LayerId>) -> Result<Box<dyn AgentView + Send>, FsError>;
    /// Open a session on a swarm namespace's current head (the swarm's shared state).
    fn swarm_open(&self, ns: &str) -> Result<Box<dyn SwarmView + Send>, FsError>;
    fn seal_snapshot(&self, root: &std::path::Path) -> Result<LayerId, FsError>;
    fn materialize(&self, layer: &LayerId, dest: &std::path::Path) -> Result<(), FsError>;
    fn stats(&self) -> StoreStats;
}

/// The frozen v0 per-session COW view. Drop of the handle = teardown.
pub trait AgentView: Send {
    fn read(&self, path: &str) -> Result<Vec<u8>, FsError>;
    fn write(&mut self, path: &str, data: &[u8]) -> Result<(), FsError>;
    /// Appends are the transcript/ledger shape. The v1.1 write path is
    /// tail-only: the file's shared prefix chunks stay intact and only the
    /// appended bytes are chunked and stored, so an append costs
    /// O(append), not O(file). The pre-tail read+re-chunk path stays
    /// available behind the NODUSFS_APPEND_TAIL=0 measurement toggle.
    fn append(&mut self, path: &str, data: &[u8]) -> Result<(), FsError>;
    fn delete(&mut self, path: &str) -> Result<(), FsError>;
    fn stat(&self, path: &str) -> Option<EntryStat>;
    fn list(&self, prefix: &str) -> Vec<String>;
    fn commit(&mut self) -> Result<LayerId, FsError>;
    fn stats(&self) -> ViewStats;
}
