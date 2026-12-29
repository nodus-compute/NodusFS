# NodusFS

**A filesystem designed for agent swarms**: shared immutable layers, COW
session views over them, RAM-first tiering, content-addressed dedup, a
provenance journal, and an FS-shaped communication bus.

Status: prototype (v0 store + v1 write path + the Dec 28 write-path pass:
tail-only appends and group commit), interface frozen, 36 tests green, a
measured head-to-head suite against APFS, a user-level RAM disk, and git's
worktree/clone flows, plus measured swarm-bus rows. Clean-room original code,
Apache-2.0.

## The problem it works on

Agent sessions today each materialize a real checkout: `git worktree add` /
clone + install + build. That is seconds to minutes of boot, hundreds of MB
of `node_modules`, and (once built) ~1.5 GB of `target` per checkout that
builds. Agent context reads (system prompt, memory records, ledger tail,
transcripts) are many small reads against files the last N sessions also
touched. Sessions are discarded constantly, leaving disk garbage and
duplicated RAM caches behind.

A general-purpose filesystem treats every session as a first-class tenant
forever. Agent workloads want the opposite: **cheap instant views over shared
immutable content, RAM-hot, discardable by reference drop, with every
operation receipted.**

## What it is

- **Sessions are COW views.** A `Session` is a base `LayerId` plus an in-RAM
  overlay. Reads resolve overlay-first, then base; writes land in the overlay
  only. Dropping the session handle is teardown: journal record, overlay
  released, base-layer references released. No explicit close call.
- **Shared immutable layers.** A layer is a content-addressed snapshot: a
  manifest (sorted path → chunk list, per-entry size/mode) whose hash is the
  `LayerId`. Committing a session seals its overlay into a new layer; nothing
  inside a layer ever mutates. Sessions over the same base share it.
- **RAM-first tiering.** An LRU over decompressed chunks with a byte budget
  (default 256 MiB, `NODUSFS_RAM_BUDGET_BYTES`); hot layer packs are mmap'd so
  reads inside the pack are zero-copy slices. Eviction is demotion to disk,
  never loss: everything is durable the moment it is written.
- **Content-addressed dedup.** Files split into 64 KiB chunks (fixed cut in
  v0; CDC is a v1 candidate), each addressed by SHA-256 of its *uncompressed*
  bytes, stored zstd-compressed in packed segment files. Identical chunks
  across every session and layer dedup by construction.
- **A provenance journal.** Append-only JSONL per store: one record per
  session op (open/write/delete/commit/drop) with timestamps, chunk
  addresses, byte counts, and an optional `receipt_seq` back-reference into
  the relay receipt log. Replay of (open + ops) reconstructs a session's
  overlay: the replayable-sessions / second-brain seam.
- **FS as a communication bus.** Sessions share layers and publish commits;
  the journal carries the receipt seq, so a swarm's work is auditable from
  the filesystem itself. Swarm read/write paths (a `SwarmView`) are the v1
  roadmap.

The frozen v0 interface is two traits, `AgentFs` and `AgentView`; consumers
code against the traits, so the prototype can be swapped for the FUSE-backed
Linux build without touching call sites. v0 also ships `nodusfsd`, a UDS
service with line-delimited JSON, one request/response per line: the same
sidecar seam shape as the Nodus Factory engine, plus a thin Rust client.

## Measured numbers

Every number carries its honesty label: **measured** (this suite, this
device), **replayed** (counterfactual from measured inputs), **published**
(external, sourced), **estimated** (assumption, stated), **arithmetic**
(derived, no new measurement). Paid spend: none. Device of record: MacBook
Pro (arm64, 10 cores, 16 GB), ambient load recorded per number. The rows
below carry each head's runs in place (recorded run, fresh rerun, and the
write-path pass), each labeled; same-window A/B pairs live in the two pass
sections. Machine-readable results:
[bench/results/nodusfs.json](bench/results/nodusfs.json) (one full-scale
recorded run at the write-path-pass head, same labels).

| workload | NodusFS | best baseline | verdict | label |
|---|---|---|---|---|
| session boot (open COW view) | **2-4 µs** p50 (cold first open 15-25 ms incl. the one-time pack build) | `git worktree add` 38-40 ms · `cp -c` 22-23 ms | ~10,000× / ~7,000× | measured |
| checkout-equivalent (materialize) | **58-66 ms** | `cp -c` 101-108 ms · `cp -R` 176-208 ms · `git clone --shared` 142-168 ms | 1.6-2.4× | measured |
| first-token context read | **417 ns** p50 | APFS 8-9 µs · RAM disk 5-6 µs | 13-21× | measured (RAM-resident chunks + mmap pack) |
| small-file writes (2 KiB transcript shape) | recorded runs: **22,195-23,541 ops/s at zstd-1 = 1.26-1.32× APFS**; 18,428 at zstd-3 = 1.10× APFS · fresh rerun (ambient 5.1): **27,378 ops/s at zstd-1 = 1.11× APFS** | APFS same-run 16,758-24,702 ops/s | at parity to ahead; the ratio moves with ambient (both sides measured in the same run) | measured |
| appends, one per file (5,000 appends after 5,000 creates) | recorded run: exact APFS parity (44,780 vs 44,747) · fresh rerun (ambient 5.1): 53,088 = 0.86× · **write-path pass: 114,182-126,084 ops/s = 1.86-1.97× APFS same-run** (8 same-window baseline pairs: the tail-only path beat the rechunk path 1.86× median) | APFS same-run 43,096-65,437 ops/s | ahead everywhere now; the append stores only the appended bytes' chunks and never re-reads the file | measured |
| appends, growing file (one ledger file, N appends of 512 B) | **55,947-82,147 ops/s** (tail-only) vs the rechunk path 945-1,119 ops/s = **50-81× same-binary A/B, median 69×** · 1.06-1.28× APFS same-run (median 1.10×) | APFS same-run 40,852-72,997 ops/s (open+write per append) | the transcript/ledger shape: an O(file) rechunk per append collapses to O(append); the rechunk path also bloated RSS ~250 MB on this lane | measured |
| dedup (8 concurrent sessions, 90% shared) | **4.45×** by bytes (3.28 MB logical → 736 KB stored) | 8 independent APFS trees = 6.88 MB | stores ~11% of the copies | measured |
| swarm bus roundtrip (publish → wake → read, 16 KiB) | recorded: **13.9 ms** p50 / 16.6 ms p95 · fresh rerun (ambient 5.1): **10.9 ms** p50 / 12.3 ms p95 · write-path pass: **5.9-6.8 ms p50 / 7.7-8.7 ms p95 = 0.45-0.62× same-window (median 0.51×)** | raw UDS socket echo 19-49 µs p50 | the gap is the product: durable (one batched fdatasync before publish now; the duplicate post-publish sync is gone), content-addressed, rebased, journaled | measured |
| swarm publish scaling | recorded: **91 → 126 msgs/s aggregate** at N=2 → 16 · fresh rerun: 113-147 (fsync-bound) · write-path pass: **169-186 → 227-238 msgs/s at N=16 = 1.23-1.37× same-window (median 1.32×)**; N=2 parity (0.85-1.22×, median 1.01), N=4 median 1.10×, N=8 median 1.19× | n/a (ours-only curve) | no longer fsync-bound: the batched sync prices at one sync per batch of concurrent publishers; the remaining cost at N=16 is the head-contention CAS retry storm (rebase rebuild + backoff), the next lever | measured |
| tokens per 16 KiB bus message | **0** (payload never enters a prompt) | words-in-prompt ~4,096 tokens (estimated at 4 chars/token) | the bus moves payload without prompt tokens | arithmetic / estimated |
| RAM tier | caps exactly at budget (unit-proven); hot-set hit rate 100% steady-state after one warm pass, 0% under cyclic sweeps (honest LRU worst case) | n/a (ours-only curve) | n/a | measured |
| teardown | 10 ms/session (journal fsync) | n/a | n/a | measured |
| provenance journal overhead | single-digit % of write throughput | n/a | n/a | measured |

### The honest loss history

Small-file writes **LOST ~10× at v0**: APFS 17-22k ops/s vs NodusFS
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

### Perf pass (Dec 28, same-window alternating A/B)

Eight alternating baseline/optimized pairs on this device (ambient load
5-14 recorded per run; the ratio is same-window, so both sides see the
same ambient):

| path | change | same-window A/B (optimized / baseline) | label |
|---|---|---|---|
| swarm bus publish | the per-segment index is written at segment roll instead of being rebuilt from the whole store index at every sync (a JSON serialize + write + rename on every commit and every drop); fdatasync instead of fsync; commit ordering now matches the documented contract (segment sync before the manifest publish) | bus roundtrip p50 **0.70-0.84×** (10.0 vs 11.9-14.2 ms), p95 0.74×; publish aggregate 129-132 vs 116-130 msgs/s at N=16 | measured (same-window A/B) |
| appends | zero-copy RAM-tier hits (`Arc<[u8]>`), the table codec, one lock per batch | **1.19-1.32×** (median 1.28×) | measured (same-window A/B) |
| small-file writes | the same changes | median ~1.10× (0.98-1.21 across pairs) | measured (same-window A/B) |
| teardown | fdatasync durability points | 0.78-0.93× (median 0.86×) | measured (same-window A/B) |
| context reads / warm boot / dedup | pack-served reads and the dedup ratio are untouched by the pass | 417 ns both sides; 4.45× both sides; 2-4 µs both sides | measured (same-window A/B) |

Evaluated and **declined with the measured reason**: fdatasync'ing the
manifest and swarm-head tmp files (closing their page-cache window) cost
~8 ms per publish on this device (the bus roundtrip went 11-12 → 17-21 ms,
a 60-70% regression across four A/B pairs). The durability contract
centers the segment data, which syncs before publish, so the metadata
page-cache window is a documented known gap (docs/nodusfs.md §5) rather
than a cost paid on the hot path.

### Write-path pass (Dec 28, same-window alternating A/B)

The two levers the perf pass named next, both landed and measured with the
same protocol: alternating baseline/optimized runs on this device, the
device's ambient load recorded per run (3.1-4.8 across the campaign),
quick-scale harness, every number below same-window.

| path | change | same-window A/B (optimized / baseline) | label |
|---|---|---|---|
| appends, one per file | tail-only append: the entry's shared prefix chunks stay intact, only the appended bytes are chunked and stored, and the file is never re-read (the old path read + re-chunked + rewrote the whole file per append) | **1.86× median over the rechunk path** (8 head-to-head pairs, 114,182-126,084 vs 59,290-67,774 ops/s); **1.86-1.97× APFS same-run** (was 0.86×) | measured (same-window A/B) |
| appends, growing file (new W4b lane: one ledger file, 800 x 512 B appends) | the same change at its target shape: O(append) vs O(file) | **50-81× over the rechunk path, median 69×** (4 same-binary attribution pairs, 55,947-82,147 vs 945-1,119 ops/s); 1.06-1.28× APFS same-run (median 1.10×); the rechunk path also bloated RSS to ~250 MB on this lane | measured (same-window A/B) |
| swarm bus roundtrip | group commit: one batched fdatasync covers every writer whose frames are already in the segment (epoch-ticket batching, the leader dups the fd so appends keep landing during the sync); the CAS publish runs sync-free because a rebase adds no new frames; the duplicate post-publish fdatasync is gone | **p50 0.45-0.62× (median 0.51×), p95 median 0.66×** over the per-publish shape (12 pairs); 10.9-11.6 → 5.9-6.8 ms p50 | measured (same-window A/B) |
| swarm publish scaling | the same change, aggregate throughput | **N=16: 1.23-1.37× (median 1.32×, 169-186 → 227-238 msgs/s)**; N=4 median 1.10×; N=8 median 1.19×; **N=2 parity (median 1.01×)**: with two writers the sync chain prices at one sync per publish either way, so there is no batch to join | measured (same-window A/B) |
| writes / context reads / teardown / dedup | untouched by the pass (the write path, the pack, and the LRU are unchanged); same-window pairs confirm no regression | writes 1.02× median, context reads 1.00×, teardown 1.03×, dedup 1.00× | measured (same-window A/B) |

Attribution toggles (the bench records which path ran in every JSON row):
`NODUSFS_APPEND_TAIL=0` runs the rechunk append, `NODUSFS_GROUP_COMMIT=0`
runs the per-publish sync shape. Durability ordering is unchanged: the
segment still fdatasyncs before the manifest publishes and the journal
records the commit. Nothing new was declined this pass; the
metadata-fdatasync gap stays declined as measured above. The measured next
lever on the publish path is the **head-contention CAS retry storm**: at
N=16 the per-writer publish interval is still ~69 ms against a ~6 ms solo
publish, and the delta is rebase rebuilds plus backoff under head moves,
not fsync (arithmetic from the measured rows above).

### Where a general FS still wins (stated plainly)

- APFS wins raw large-file sequential throughput and any syscall-complete
  POSIX surface; NodusFS v0/v1 is a purpose-shaped store, not a drop-in
  mount.
- A RAM disk still wins raw writes (~31-33k ops/s, measured) but is neither
  durable nor deduped; that trade is the point.
- **overlayfs, ZFS/btrfs snapshots/clones, and other Linux-class baselines,
  including JuiceFS, are REQUIREMENTS, not measurements, on this device** (no
  FUSE, no Docker): the Factory Mac mini's queue owns those rows, and the
  same `nodusfs-bench` harness runs there unmodified. Until they land,
  cross-platform superiority claims stay scoped to this device's measured
  set.
- Fixed-boundary chunking dedups worse than CDC on shifted-insert edits; the
  len/8 sub-chunk regime recovers the transcript/ledger shapes (the measured
  4.45×). CDC is a v1 candidate with its own bench.
- The RAM tier costs real RSS; on a memory-starved box the hit rate per GB
  can be a bad trade. That is why the budget sweep exists, so the trade is
  measured, not assumed.
- Single-host scope: no cross-device dedup, no replication.

## Quickstart

```sh
git clone https://github.com/pvarshh/nodus-fs
cd nodus-fs
make verify   # the gate: clippy + tests (36 green at the write-path-pass head)
make bench    # the quick head-to-head: boot, checkout-equivalent, context
              # reads, writes, appends (per-file and growing-file), dedup,
              # RAM-budget sweep, teardown, journal overhead, swarm bus
              # roundtrip + publish scaling. Writes bench/results/nodusfs.json
              # with honesty labels, the device's ambient-load snapshot, and
              # the append-path / group-commit attribution labels
```

As a library:

```rust
use nodusfs::{AgentFs, AgentView, NodusStore, StoreConfig};
use std::path::Path;

let store = NodusStore::open(StoreConfig::new("/tmp/nodusfs"))?;
// Import a real tree (e.g. a git worktree) as a shared base layer.
let base = store.seal_snapshot(Path::new("./my-checkout"))?;
// A session is a COW view over it; open is microseconds warm.
let mut session = store.open_session(Some(base.clone()))?;
session.write("notes/scratch.md", b"hello")?;
let layer = session.commit()?;   // seals the overlay into a new layer
```

(Drop the session handle, or the `Box<dyn AgentView + Send>`, and the
teardown is the drop: journal record, overlay released, references released.)

## Eval suite: `make eval`

`nodusfs-bench` (above) is the quick head-to-head. `nodusfs-eval` is the full
publishable benchmark AND evaluation suite: five correctness and durability
checks (content equality, journal replay, drop release, crash consistency,
RAM budget cap) run first and gate the timing rows, then the workload
battery runs as alternating same-window A/B pairs against every registered
baseline, and the report is generated from a schema-versioned JSON that
refuses to omit any advertised row. Run it with `make eval` (full campaign)
or `make eval-smoke` (short pipeline smoke, labeled smoke). Full protocol,
workload list, schema, and receipts: [docs/eval.md](docs/eval.md).

Contributors on Linux: the baselines are pluggable, and the same suite runs
unmodified. For any mounted filesystem (ext4, overlayfs, JuiceFS, NFS, a
btrfs or ZFS mount) the zero-code path is
`nodusfs-eval --dir-baseline ext4=/mnt/ext4`; filesystem-native rows (ZFS or
btrfs snapshot/clone materialization, a FUSE mount's session boot) are one
`Backend` impl in `src/bin/nodusfs-eval/registry.rs` plus one line in the
registry. Same workloads, same schema, same report. Row receipts land as
`bench/results/eval.json` + the generated `eval-report.md` on your machine;
open a PR with the JSON attached and the table carries it with your host
specs and ambient load recorded per pair.

### Mount seam status

v0 runs as an in-process library plus a UDS service (`nodusfsd`) and a thin
Rust client, deliberately **not a mount**. The macOS mount seams were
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
benchmark plan, the honest limits, and the v1 swarm design (§11: swarm
namespaces, CAS-rebase publish, the generation-counter bus, work claiming,
the khipu KHBLK01 dense-payload carrier, and the measured swarm rows). The
engine/memory-substrate integration sketch lives in the Nodus Factory
monorepo's docs.

## Roadmap

- **v1 swarm primitives**: the design and the measured bus rows are in
  (§11); the `SwarmView` implementation is in flight on the monorepo's
  wave-B lane and lands here.
- **De-contenting the publish path**: group commit removed the fsync bind;
  the measured remainder at N=16 is the head-contention CAS retry storm
  (rebase rebuild + backoff), the next publish lever.
- **Linux-lane comparisons**: overlayfs, ZFS/btrfs snapshot/clone rows, and
  JuiceFS on the Factory Mac mini (the same harness runs there unmodified
  via `--posix-dir` baselines); the rows stay honest gaps until measured.
- **CDC chunking**: content-defined chunking for shifted-insert edits, with
  its own bench.
- **FUSE3 mount**: the Linux mount seam behind the same trait.
- **`nodusfs-gc`**: content-addressed garbage collection of uncommitted
  floating chunks (v0 reports zero-reference chunks; it does not reap them).
- **Crates.io + git dependency**: the monorepo consumes NodusFS via a path
  dependency today; a git dependency or crates.io comes later.

## CI: local-first

No GitHub Actions by design: `make verify` gates every push. The pre-push
hook runs it (`make hooks` installs it), so a push only leaves a clone after
a green verify at the pushed content, and benches run on a quiet machine,
one at a time. This is the Nodus Factory crew's standing rule: local-first
CI, $0.

## Provenance

Clean-room original code: not a fork of, and containing no code derived
from, any third-party filesystem. The design and implementation were written
inside the Nodus Factory monorepo and are published here as the standalone
home. NodusFS is part of the Nodus Factory ecosystem; the monorepo (engine,
relay, orchestrator, interface) remains AGPL-3.0-only at
[pvarshh/nodus-factory](https://github.com/pvarshh/nodus-factory).

## License

Apache-2.0: the standard license for infrastructure, and the one that
includes the patent grant. Competing filesystems (JuiceFS, SeaweedFS) are
Apache-2.0. Full text: [LICENSE](LICENSE). Attribution: [NOTICE](NOTICE).

## Contributing

Issues and pull requests welcome. `make verify` green is the gate for every
change (the pre-push hook enforces it). Benches run on a quiet machine, one
campaign at a time (concurrent bench runs inflate medians), and every
benchmark number carries its honesty label (measured / replayed / published
/ estimated / arithmetic). Zero paid API spend; if an external baseline
beats us, the table says so.
