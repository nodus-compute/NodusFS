# NodusFS

**A filesystem designed for agent swarms** — shared immutable layers, COW
session views over them, RAM-first tiering, content-addressed dedup, a
provenance journal, and an FS-shaped communication bus.

Status: prototype (v0 store + v1 write path), interface frozen, 24 tests
green, a measured head-to-head suite against APFS, a user-level RAM disk, and
git's worktree/clone flows. Clean-room original code, Apache-2.0.

## The problem it works on

Agent sessions today each materialize a real checkout: `git worktree add` /
clone + install + build — seconds to minutes of boot, hundreds of MB of
`node_modules` and (once built) ~1.5 GB of `target` per checkout that builds.
Agent context reads (system prompt, memory records, ledger tail, transcripts)
are many small reads against files the last N sessions also touched. Sessions
are discarded constantly, leaving disk garbage and duplicated RAM caches
behind.

A general-purpose filesystem treats every session as a first-class tenant
forever. Agent workloads want the opposite: **cheap instant views over shared
immutable content, RAM-hot, discardable by reference drop, with every
operation receipted.**

## What it is

- **Sessions are COW views.** A `Session` is a base `LayerId` plus an in-RAM
  overlay. Reads resolve overlay-first, then base; writes land in the overlay
  only. Dropping the session handle is teardown: journal record, overlay
  released, base-layer references released. No explicit close call.
- **Shared immutable layers.** A layer is a content-addressed snapshot — a
  manifest (sorted path → chunk list, per-entry size/mode) whose hash is the
  `LayerId`. Committing a session seals its overlay into a new layer; nothing
  inside a layer ever mutates. Sessions over the same base share it.
- **RAM-first tiering.** An LRU over decompressed chunks with a byte budget
  (default 256 MiB, `NODUSFS_RAM_BUDGET_BYTES`); hot layer packs are mmap'd so
  reads inside the pack are zero-copy slices. Eviction is demotion to disk,
  never loss — everything is durable the moment it is written.
- **Content-addressed dedup.** Files split into 64 KiB chunks (fixed cut in
  v0; CDC is a v1 candidate), each addressed by SHA-256 of its *uncompressed*
  bytes, stored zstd-compressed in packed segment files. Identical chunks
  across every session and layer dedup by construction.
- **A provenance journal.** Append-only JSONL per store: one record per
  session op (open/write/delete/commit/drop) with timestamps, chunk
  addresses, byte counts, and an optional `receipt_seq` back-reference into
  the relay receipt log. Replay of (open + ops) reconstructs a session's
  overlay — the replayable-sessions / second-brain seam.
- **FS as a communication bus.** Sessions share layers and publish commits;
  the journal carries the receipt seq, so a swarm's work is auditable from
  the filesystem itself. Swarm read/write paths ship in v1: a `SwarmView`
  (`try_claim` / `swarm_ns` / `swarm_wait` / `commit_to_swarm`), swarm
  namespaces with CAS heads, a condvar bus (zero polling), atomic-rename
  work claiming — measured rows below and the design in
  [docs/nodusfs.md](docs/nodusfs.md) §11.

The frozen v0 interface is two traits, `AgentFs` and `AgentView`; consumers
code against the traits, so the prototype can be swapped for the FUSE-backed
Linux build without touching call sites. v0 also ships `nodusfsd` — a UDS
service, line-delimited JSON, one request/response per line — the same
sidecar seam shape as the Nodus Factory engine, plus a thin Rust client.

## Measured numbers

Every number carries its honesty label — **measured** (this suite, this
device), **replayed** (counterfactual from measured inputs), **published**
(external, sourced), **estimated** (assumption, stated). Paid spend: none.
Device of record: MacBook Pro (arm64, 10 cores, 16 GB), ambient load recorded
per number; the numbers below are the two-run measured range at the v1 head.
Machine-readable results: [bench/results/nodusfs.json](bench/results/nodusfs.json)
(the latest single recorded run, same labels).

| workload | NodusFS | best baseline | verdict | label |
|---|---|---|---|---|
| session boot (open COW view) | **2-4 µs** p50 (cold first open 15-25 ms incl. the one-time pack build) | `git worktree add` 38-40 ms · `cp -c` 22-23 ms | ~10,000× / ~7,000× | measured |
| checkout-equivalent (materialize) | **58-66 ms** | `cp -c` 101-108 ms · `cp -R` 176-208 ms · `git clone --shared` 142-168 ms | 1.6-2.4× | measured |
| first-token context read | **417 ns** p50 | APFS 8-9 µs · RAM disk 5-6 µs | 13-21× | measured (RAM-resident chunks + mmap pack) |
| small-file writes (2 KiB transcript shape) | **22,195-23,541 ops/s at zstd-1 = 1.26-1.32× APFS; 18,428 at zstd-3 = 1.10× APFS** | APFS 17-22k ops/s | at parity to ahead | measured |
| appends (5,000 appends after 5,000 creates) | **exact APFS parity** (44,780 vs 44,747 ops/s) | APFS | parity | measured |
| dedup (8 concurrent sessions, 90% shared) | **4.45×** by bytes (3.28 MB logical → 736 KB stored) | 8 independent APFS trees = 6.88 MB | stores ~11% of the copies | measured |
| RAM tier | caps exactly at budget (unit-proven); hot-set hit rate 100% steady-state after one warm pass, 0% under cyclic sweeps (honest LRU worst case) | n/a (ours-only curve) | — | measured |
| teardown | 10 ms/session (journal fsync) | — | — | measured |
| provenance journal overhead | single-digit % of write throughput | — | — | measured |
| swarm bus roundtrip (publish → wake → read, 16 KiB msg) | **13.9 ms p50** — durable (fsync before publish), content-addressed, rebased, journaled | raw UDS echo 49 µs (no durability, no versioning, no dedup) | the gap buys the FS semantics; the alternative words-in-prompt channel costs ~4,096 tokens *estimated* (4 chars/token) plus the published ~2.5 s/turn orchestration median | measured; tokens row arithmetic; words row estimated |
| concurrent publish scaling (one namespace) | **91 → 126 msgs/s aggregate** at N=2 → 16 writers (fsync-bound saturation; per-writer rate falls, aggregate flat) | n/a (ours-only curve) | the store serializes head CAS by design | measured |
| cross-agent dedup under the swarm (8 KiB shared prefix per writer) | **4.04×** (stored/logical, every N) | n/a (ours-only) | shared prefixes cost ~25% of their bytes once | measured |

### The honest loss history

Small-file writes **LOST ~10× at v0** — APFS 17-22k ops/s vs NodusFS
1.8-2.0k ops/s (per-chunk hashing + object I/O dominated; compression level
1 vs 3 made no difference, so the cost was chunking granularity, not zstd).
**Won in v1**, re-measured after each change: segment packing
(self-describing frames in append-only 4 MiB segment files, one batch append
per session write instead of four-plus syscalls per chunk) moved 1,768 →
15,977 ops/s (8.5×); per-write batching added +6% → 16,963; the
compression-level tune landed 22,195-23,541 ops/s at zstd-1 = 1.26-1.32×
APFS. Storage block-waste is gone with it: v0's 512 B-object-in-4 KiB-block
inflation (~10× `du`) is fixed by packing, which tracks true stored size up
to the segment tail. Async/background zstd was evaluated and **declined with
the measured reason**: once syscalls are cheap, level 1 already clears
parity, and a background compressor couples commit latency for headroom we
did not need.

### Where a general FS still wins (stated plainly)

- APFS wins raw large-file sequential throughput and any syscall-complete
  POSIX surface; NodusFS v0/v1 is a purpose-shaped store, not a drop-in
  mount.
- A RAM disk still wins raw writes (~31-33k ops/s, measured) — but is neither
  durable nor deduped; that trade is the point.
- **overlayfs, ZFS/btrfs snapshots/clones, and other Linux-class baselines —
  including JuiceFS — are REQUIREMENTS, not measurements, on this device** (no
  FUSE, no Docker): the Factory Mac mini's queue owns those rows, and the
  same `nodusfs-bench` harness runs there unmodified. Until they land,
  cross-platform superiority claims stay scoped to this device's measured
  set.
- Fixed-boundary chunking dedups worse than CDC on shifted-insert edits; the
  len/8 sub-chunk regime recovers the transcript/ledger shapes (the measured
  4.45×). CDC is a v1 candidate with its own bench.
- The RAM tier costs real RSS; on a memory-starved box the hit rate per GB
  can be a bad trade — that is why the budget sweep exists, so the trade is
  measured, not assumed.
- Single-host scope: no cross-device dedup, no replication.

## Quickstart

```sh
git clone https://github.com/pvarshh/nodus-fs
cd nodus-fs
make verify   # the gate: clippy + tests (29 green at the v1 swarm head)
make bench    # the quick head-to-head: boot, checkout-equivalent, context
              # reads, writes, appends, dedup, RAM-budget sweep, teardown,
              # journal overhead, swarm bus rows (S1-S3) — writes
              # bench/results/nodusfs.json with honesty labels and the
              # device's ambient-load snapshot
```

As a library:

```rust
use nodusfs::{AgentFs, AgentView, NodusStore, StoreConfig};
use std::path::Path;

let store = NodusStore::open(StoreConfig::new("/tmp/nodusfs"))?;
// Import a real tree (e.g. a git worktree) as a shared base layer.
let base = store.seal_snapshot(Path::new("./my-checkout"))?;
// A session is a COW view over it — open is microseconds warm.
let mut session = store.open_session(Some(base.clone()))?;
session.write("notes/scratch.md", b"hello")?;
let layer = session.commit()?;   // seals the overlay into a new layer
```

(Drop the session handle — or the `Box<dyn AgentView + Send>` — and the
teardown is the drop: journal record, overlay released, references released.)

### Mount seam status

v0 runs as an in-process library plus a UDS service (`nodusfsd`) and a thin
Rust client — deliberately **not a mount**. The macOS mount seams were
measured and declined (macFUSE needs a kext/system-extension approval plus
likely a reboot and a person; loopback NFS needs nfsd enabled plus sudo per
mount; Docker-in-VM overlayfs costs a VM's RAM). The Linux lane gets a real
FUSE3 mount (`fusermount` is unprivileged there) as the next seam; the mount
sits behind the same `AgentFs`/`AgentView` traits, so nothing above them
changes. Full seam decision table: [docs/nodusfs.md](docs/nodusfs.md) §7.

## Design doc

[docs/nodusfs.md](docs/nodusfs.md) is the full design: architecture, the
frozen v0 interface, on-disk formats (segments, manifests, journal), the
tiering policy and its accounting, the macOS seam decision table, the
benchmark plan, the integration sketch (behind the trait — engine sessions,
orchestrator worktrees, the memory substrate), and the honest limits.

## Roadmap

- **v1 swarm primitives — shipped** (this repo): `SwarmView`
  (`try_claim`/`swarm_ns`/`swarm_wait`/`commit_to_swarm`), swarm namespaces
  with CAS heads and rebase-on-conflict, the condvar bus, atomic-rename
  work claiming — measured rows above, design in
  [docs/nodusfs.md](docs/nodusfs.md) §11 (including the KHBLK01/khipu
  block carrier integration and the JuiceFS positioning). Remaining: the
  `--posix-dir` baselines for arbitrary mounted POSIX filesystems (JuiceFS,
  NFS, btrfs) on the Linux lane.
- **Linux-lane comparisons** — overlayfs, ZFS/btrfs snapshot/clone rows on
  the Factory Mac mini (the same harness runs there unmodified); the rows
  stay honest gaps until measured.
- **CDC chunking** — content-defined chunking for shifted-insert edits, with
  its own bench.
- **FUSE3 mount** — the Linux mount seam behind the same trait.
- **`nodusfs-gc`** — content-addressed garbage collection of uncommitted
  floating chunks (v0 reports zero-reference chunks; it does not reap them).
- **Crates.io + git dependency** — the monorepo consumes NodusFS via a path
  dependency today; a git dependency or crates.io comes later.

## CI: local-first

No GitHub Actions by design: `make verify` gates every push — the pre-push
hook runs it (`make hooks` installs it), so a push only leaves a clone after
a green verify at the pushed content — and benches run on a quiet machine,
one at a time. This is the Nodus Factory crew's standing rule: local-first
CI, $0.

## Provenance

Clean-room original code: not a fork of, and containing no code derived from,
any third-party filesystem. The design and implementation were written inside
the Nodus Factory monorepo and are published here as the standalone home.
NodusFS is part of the Nodus Factory ecosystem; the monorepo (engine, relay,
orchestrator, interface) remains AGPL-3.0-only at
[pvarshh/nodus-factory](https://github.com/pvarshh/nodus-factory).

## License

Apache-2.0 — the standard license for infrastructure, and the one that
includes the patent grant. Competing filesystems (JuiceFS, SeaweedFS) are
Apache-2.0. Full text: [LICENSE](LICENSE). Attribution: [NOTICE](NOTICE).

## Contributing

Issues and pull requests welcome. `make verify` green is the gate for every
change (the pre-push hook enforces it). Benches run on a quiet machine, one
campaign at a time — concurrent bench runs inflate medians — and every
benchmark number carries its honesty label (measured / replayed / published
/ estimated). Zero paid API spend; if an external baseline beats us, the
table says so.
