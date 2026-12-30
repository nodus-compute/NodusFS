<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/nodus-fs-banner-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/nodus-fs-banner-light.svg">
  <img src="docs/assets/nodus-fs-banner-light.svg" alt="NodusFS, by Nodus Compute">
</picture>

# NodusFS

**A filesystem designed for agent swarms**: shared immutable layers, COW
session views over them, RAM-first tiering, content-addressed dedup, a
provenance journal, and an FS-shaped communication bus.

Status: prototype (v0 store + v1 write path + the Dec 28 write-path pass:
tail-only appends and group commit + the Dec 29 publish-path pass: the
cohort-gated group commit and publish-scoped rebase + content-addressed
garbage collection + the Dec 29-30 loss-lane pass: hardware SHA-256, the
parallel hash+compress pipeline, the large-file chunk regime, and the
concurrent drop path), interface frozen, 65 tests green, a measured
head-to-head suite against APFS, a user-level RAM disk, and git's
worktree/clone flows, plus measured swarm-bus rows. Clean-room original
code, Apache-2.0.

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

Charts from the committed receipts, plotted directly: the device of record
is the MacBook Pro (arm64, Apple M5, 10 cores, 16 GB); the Linux-lane and
smolvm rows are measured in VMs on the Factory Mac mini and labeled per
machine, never merged into the MacBook Pro rows. The large-file and
small-write rows come from the loss-lane pass's receipts
(bench/results/loss-lanes/): the attribution ladder and the fresh full
battery. Nothing unmeasured is plotted as a point; pending baselines are
named in the captions, not drawn.

![Measured. Device of record: MacBook Pro. Session boot (log) vs checkout-equivalent materialization (log): NodusFS is the blue point in the fast corner, every measured baseline is gray, and the ext4, overlayfs, JuiceFS, and smolvm rows are VM lanes on the Factory Mac mini, labeled per machine. Boot is the op that opens a session: COW view open, the checkout op for the git and cp rows, open plus stat for plain filesystems.](docs/assets/hero-boot-vs-materialization.svg)

*Wins both axes at the refreshed eval window: 3.47x faster to open a session than tmpfs, 10,883x faster than git worktree add, and 1.65x faster to materialize than `cp -c`.*

![Measured. Device of record: MacBook Pro; the ext4, overlayfs, and JuiceFS rows are the Mac mini's colima lane, labeled per machine. Context read p50, log scale.](docs/assets/context-read-latency.svg)

*Context reads: 460 ns p50 at the refreshed window, 13.5x faster than tmpfs and 18.5x faster than APFS; the colima lane's own pair reads 3.44x over ext4 and 204x over JuiceFS 1.4.2.*

![Measured rows; ratios arithmetic. Eleven measured workload ratios, each against its best measured baseline on the device of record; losses plot left of parity in gray, and the large-file rows carry the loss-lane pass's attribution ladder.](docs/assets/speedup-ratio-strip.svg)

*Seven of eleven measured ratios favor NodusFS; the four honest losses stay visible in gray (growing-file ingest, small writes, the journal-overhead control, and teardown). The large-file rows closed their losses this pass: sequential write is parity-to-ahead (0.993x ladder compound, 1.267x in the fresh full battery, dual-window labeled) and sequential read is 3.17x on the RAM tier and the parallel fetch.*

![Measured. Device of record: MacBook Pro. Bus roundtrip p50 and p95 against a raw UDS socket echo, log scale.](docs/assets/bus-roundtrip.svg)

*The bus roundtrip is the honest cost of durability: 6.72 ms p50 and 8.48 ms p95 against 36 µs and 85 µs for a raw socket echo; the gap is the product (durable, deduped, journaled, wake bus).*

![Measured points and per-writer rows; ratios arithmetic. The publish-path pass's same-window A/B: eight alternating baseline/optimized pairs on the device of record, medians of 8.](docs/assets/publish-scaling.svg)

*Past the flat curve: 3.30x at N=16 (208.6 to 687.9 msgs/s), N=8 3.05x, N=4 2.12x, N=2 honest parity (1.04x); per-writer publish p95 drops 186.0 to 30.7 ms (0.17x).*

![Measured. Device of record: MacBook Pro. Bytes on disk for the same 8-session tree: the content-addressed store against the du of 8 independent APFS trees, bars to scale.](docs/assets/dedup-bytes.svg)

*The content-addressed store holds the same tree in 860 KB where 8 independent trees take 6.55 MB on disk: 7.62x fewer bytes; the recorded-run window measured the same shape at 4.45x by bytes (3.28 MB logical to 736 KB stored).*

![Measured, ours-only by design. RAM-budget sweep on the device of record: hot-set hit rate and exact budget capping across three budgets.](docs/assets/ram-tier-sweep.svg)

*The RAM tier caps exactly at budget across the sweep; the 100-file hot set starts hitting at a 1 MiB budget (0% at 256 KiB, 75% at 1 MiB and 4 MiB), and the cyclic full-set sweep stays 0%: the honest LRU worst case.*

Charts regenerate from the receipts: `node scripts/render-charts.mjs`
(self-contained, no dependencies). Pending baselines: Archil and ZFS/btrfs
snapshot rows have no measured receipts on any device yet, so they are
named here and never plotted.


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
| swarm publish scaling | recorded: **91 → 126 msgs/s aggregate** at N=2 → 16 · fresh rerun: 113-147 (fsync-bound) · write-path pass: **169-186 → 227-238 msgs/s at N=16 = 1.23-1.37× same-window (median 1.32×)** · publish-path pass: **208.6 → 687.9 msgs/s at N=16 = 3.30× same-window** (N=8 3.05×, N=4 2.12×, N=2 parity 1.04×), per-writer publish p50 28.6 → 18.7 ms | n/a (ours-only curve) | the flat 227-238 curve was the segment fdatasync serializing with a batch of 1 per sync (measured: 84% of wall was sync wait); the cohort gate lets one sync carry the whole publishing cohort and gives its head moves a quiet I/O window | measured |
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
lever on the publish path was the **head-contention CAS retry storm** (at
N=16 the per-writer publish interval was still ~69 ms against a ~6 ms solo
publish, arithmetic from the measured rows above); it landed in the
publish-path pass below.

### Publish-path pass (Dec 28-29, same-window alternating A/B)

The lever the write-path pass named: the head-contention CAS retry storm.
Two measured iterations, honestly recorded:

- **Iteration 1, evaluated and declined with the measured reason**:
  publish-scoped rebase alone (the overlay merge against the current head
  inside the publish critical section, replacing the optimistic CAS loop)
  measured WORSE at high N: N=16 aggregate 0.82× and per-writer publish
  p50 2.87× the baseline across 12 same-window pairs. The decomposition
  (per-lane sync counters and per-writer phase timers, both now harness
  rows) showed why: every publish's manifest write and head rename sat in
  the publish critical section while a segment fdatasync ran, and on this
  device an APFS write+rename stalls ~20 ms p50 behind concurrent
  segment-sync churn (probe measured: 0.115 ms quiet, 20.1 ms under 4-way
  sync churn). The old optimistic shape dodged the stall by accident: its
  backoff slept most writers away, which serialized everything into a
  batch-of-one pipeline.
- **The instrumented facts the fix is built on**: the aggregate ceiling was
  the segment fdatasync serializing (batch 1.0 per sync, sync wait 84% of
  the N=16 wall, ~4.2 ms per sync); the CAS retry storm (7.0 attempts per
  publish, each an O(n) manifest rebuild) throttled covered writers from
  re-ticketing, which held the batch at 1; and the reference transfer in
  the publish adoption took the shared refs mutex twice per chunk
  (~1.8 ms per publish under contention).
- **Iteration 2, the fix**: a **cohort gate** in the group committer plus
  publish-scoped rebase. A sync leader parks while covered publishers are
  still moving the head, so one batched fdatasync carries the whole
  publishing cohort AND the cohort's publishes run in a quiet window with
  no sync in flight (no metadata stalls). The publish path merges the
  overlay against the CURRENT head inside the namespace publish lock: one
  merge, one build, one head move, no retries. The adoption's reference
  transfer takes the refs mutex once per manifest instead of twice per
  chunk. The head is served from a per-namespace in-memory registry
  seeded from the head file (the file stays the durable artifact), and
  each namespace owns its publish lock. The rebase still adds no new
  frames, so the durability point stays the single pre-publish group sync
  and the ordering contract (segment sync before manifest publish) is
  unchanged; the CAS-with-expect path (claims, seeds) keeps bounded
  exponential backoff with jitter.

Eight alternating baseline/optimized pairs on this device (ambient load
0.97-2.31 recorded per run, one campaign at a time; the ratio is
same-window, so both sides see the same ambient). Baseline: the pre-pass
shape (NODUSFS_PUBLISH_REBASE=0 NODUSFS_HEAD_REGISTRY=0); optimized: the
shipped defaults.

| path | change | same-window A/B (optimized / baseline) | label |
|---|---|---|---|
| swarm bus roundtrip | untouched durability shape; the solo path pays nothing new (a solo writer leads its own batch and skips the gate) | p50 6.46 → 6.20 ms = **0.96×** (5.82-6.62 vs 6.01-6.46), p95 8.17 → 8.01 ms = 0.98× | measured (same-window A/B) |
| per-writer publish latency, N=16 | the cohort gate + publish-scoped rebase: the per-writer median of the write+publish op | **28.6 → 18.7 ms = 0.65×** (24.8-32.0 vs 17.3-19.9); p95 **186.0 → 30.7 ms = 0.17×** | measured (same-window A/B) |
| per-writer publish latency, N=8 / N=4 | the same change | N=8 **21.1 → 10.5 ms = 0.50×**; N=4 **12.3 → 9.0 ms = 0.73×** | measured |
| per-writer publish latency, N=2 | the same change | 12.2 → 11.4 ms = **0.94×, parity within noise**: with two writers the sync chain prices at one sync per publish either way (the gate found no batch to form at 2, batch/sync 0.96 measured); stated plainly, the pass changes nothing at N=2 | measured |
| publish aggregate | the same change, throughput at the same Ns | N=16 **208.6 → 687.9 msgs/s = 3.30×** (202.9-217.4 vs 655.7-726.2), past the flat 227-238 curve; N=8 **3.05×**; N=4 **2.12×**; N=2 **1.04× parity**; the batch went from 1.0 to 12.5 publishers per fdatasync | measured |
| writes / context reads / teardown / dedup | untouched by the pass (the write path, the pack, and the LRU are unchanged) | same-window pairs confirm no regression (the full-scale recorded run's rows carry them) | measured |

Attribution toggles (the bench records every path in every JSON row):
`NODUSFS_PUBLISH_REBASE=0` runs the optimistic build-then-CAS loop (the
pre-pass shape, no gate), `NODUSFS_HEAD_REGISTRY=0` runs the shared global
publish lock plus a head-file read per look, and `NODUSFS_SYNC_LINGER_US`
sets the cohort-linger window (evaluated with the gate and **declined with
the measured reason**: parity to slightly negative across the same-window
pairs, because once the gate un-throttles ticket arrivals the batches form
on their own; default 0, the knob stays for attribution). The declined
metadata-fdatasync decision is untouched. Diagnostic counters (group-sync
count and time per lane, publish-lock held time, per-writer sync/publish/
adopt phases) land in the results JSON beside every row.

### Garbage collection (nodusfs-gc, Dec 29)

A discarded session leaves its overlay chunks stored but referenced by
nothing; v0 reported zero-reference chunks and reaped nothing, so a churn of
discarded sessions piled up as reachable-from-nothing bytes. `nodusfs-gc`
closes that loop. The default is **report-only**: an inventory of
zero-reference chunks with counts and bytes, and it touches nothing. Actual
reaping runs behind an explicit flag and is receipted into the provenance
journal.

What counts as live (a chunk outside all of these is a candidate):

- a committed layer's manifest, read fresh from `layers/` every run (swarm
  heads included; in-memory state is never trusted for layers),
- a live session's overlay,
- the provenance journal, including replay-needed records: every chunk named
  by a session that has not yet recorded `drop` stays, so a crashed session
  remains reconstructable,
- in-flight publishes are covered by the two above (publish chunks are the
  committing session's live refs until the commit lands).

The crash-consistency design, stated plainly:

- Marks are recomputed from durable state every run; no mutable marking state
  is stored anywhere that can go stale silently. The one persisted artifact
  is a checkpoint marker (`gc/marker.json`), written between mark pass 1 and
  pass 2, embedding the journal's prefix at the boundary (byte length, line
  count, SHA-256). Journal replay confirms it: the journal is append-only, so
  a marker whose prefix no longer hashes true is stale or tampered, the run
  reports the detection, and marking is recomputed from durable state. A
  confirmation failure on the run's own marker aborts the run before a single
  byte is touched.
- A candidate is reaped only after it has been unreferenced across that
  checkpoint boundary: unreferenced at mark pass 1, marker written, then the
  pass-2 zero-reference verify nested inside the segments lock that removes
  frames. A commit racing the reaper cancels the candidate under the
  reference lock, and the write path re-verifies presence under that same
  lock before taking references, so commit-during-gc cannot lose a referenced
  chunk.
- Reclaim is whole-segment compaction: surviving frames are rewritten into a
  fresh segment file (fdatasynced, published by rename), then the old segment
  is retired, so a crash mid-reap can only resurrect garbage (the next run
  re-reaps it), never lose a survivor. The open tail segment is rolled first.
  Reclaimed bytes and counts go back into the accounting, and the run is
  receipted as an auditable journal record: what was reaped, when, and the
  checkpoint epoch it was a candidate across.

```sh
nodusfs-gc --root /tmp/nodusfs            # report-only inventory
nodusfs-gc --root /tmp/nodusfs --reap     # checkpointed, journal-audited reap
make gc-eval                              # the gc eval battery (cargo test gc_eval)
```

Measured gc rows (one campaign, quiet device, ambient load 2.63 recorded at
run time, honesty label: measured; `nodusfs-bench --gc-only`, the W9 lane):

| row | number | note |
|---|---|---|
| gc report p50 over a 400-chunk store | **4.8 ms** | mark pass + inventory, no mutation |
| gc reap of 400 garbage chunks (~1.9 MB stored) | **30 ms wall, 100% reclaimed** | 50 discarded sessions x 8 chunks; every seeded byte came back |
| reap-loop write cost | **0.67x solo** (81 vs 121 ops/s, 4 KiB writes) | writer loop alone vs the same loop while a reaper loops, same-window interleaved A/B, medians |

A reap costs ~30 ms and the write path keeps ~2/3 of its rate while gc runs
in-process; both are prices paid explicitly, behind `--reap`, never on the
hot path (report mode is pure).

Limits, stated: gc is single-runner per store (the store's own sidecar
process; concurrent in-process commits are fully protected and tested), and
its liveness protection across processes comes from the manifests and the
journal, not from other processes' live sessions.

### Where a general FS still wins (stated plainly)

- APFS keeps the syscall-complete POSIX surface and any workload outside
  the RAM tier's hot set; NodusFS v0/v1 is a purpose-shaped store, not a
  drop-in mount. The large-file sequential WRITE row now measures
  parity-to-ahead in the same window (0.99-1.27× APFS), with the honest
  scoping that our side hashes, compresses, and fsyncs while the APFS
  baseline is one fs::write; the RAM tier carries the READ row (3.2-3.3×).
- A RAM disk still wins raw writes (~31-33k ops/s, measured) but is neither
  durable nor deduped; that trade is the point. Small writes reach
  0.89-0.95x of it after the loss-lane pass; the residual is the journal
  flush, declined with the measured reason.
- **The Linux-class rows are now measured where a VM lane could run them**:
  ext4, overlayfs, and JuiceFS 1.4.2 (FUSE) in a colima VM on the Factory
  Mac mini, plus smolvm branchable-disk and virtiofs host-mount rows, all
  labeled per machine and never merged into the MacBook Pro rows. ZFS/btrfs
  snapshots/clones, Archil, and native-device Linux runs remain
  REQUIREMENTS, not measurements: no receipts on any device yet, so they
  are named, never plotted. Cross-platform claims stay scoped to the
  measured set.
- Fixed-boundary chunking dedups worse than CDC on shifted-insert edits; the
  len/8 sub-chunk regime recovers the transcript/ledger shapes (the measured
  4.45×). CDC is a v1 candidate with its own bench.
- The RAM tier costs real RSS; on a memory-starved box the hit rate per GB
  can be a bad trade. That is why the budget sweep exists, so the trade is
  measured, not assumed.
- Single-host scope: no cross-device dedup, no replication.

### Loss-lane pass (Dec 29-30, same-window alternating A/B)

The measured losses got their own pass: one attribution ladder per lane,
every run a separate harness invocation with its toggles recorded, all
nine runs inside one quiet window (ambient load 2.2-5.4 recorded per
pair), N=6 pairs per row, all five eval gates green before the timing
rows of every run. Baseline = all levers off (`NODUSFS_HW_SHA=0`,
`NODUSFS_PAR_PIPELINE=0`, `NODUSFS_LARGE_CHUNK_REGIME=0`,
`NODUSFS_LEGACY_STAT=1`); compound = shipped defaults.

| lane | all-off | each lever alone (hw / par / regime) | compound | compound vs all-off | label |
|---|---|---|---|---|---|
| large-file sequential write, 256 MiB vs APFS | 0.518× | 0.843× / 0.821× / 0.558× | **0.993×** (write parity; the fresh full battery reads 1.267×) | 1.9× | measured (same-window A/B) |
| large-file sequential read, 256 MiB vs APFS | 1.056× | 0.507× / 1.945× / 1.329× | **3.298×** | 3.1× | measured (same-window A/B) |
| teardown (open + 4 KiB write + drop) | 7.97 ms | 7.96 / 7.94 / 6.99 ms | 7.92 ms | the drop's two fdatasyncs overlap where APFS batches them: one ~4 ms barrier instead of two (4.1 ms wall measured in the probe runs; window-dependent) | measured (same-window A/B) |
| small writes vs the tmpfs RAM disk | 0.744× | 0.765 / 0.717 / 0.712 | **0.949×** | 1.3× | measured (same-window A/B) |
| dedup (8 sessions, 90% shared) | 0.131× bytes (1660 chunks) | identical every shape | identical (1660 chunks, 0.86 MB stored) | 0 (the compound preserves dedup byte for byte on the standard lane) | measured |

The levers, and what each one is: hardware SHA-256 through CommonCrypto
(the aarch64 crypto extensions; ~5× the portable sha2 path, digests
byte-identical, unit-tested), a parallel hash+compress pipeline for large
batches (the pipeline already parallelizes the hash, so the hardware path
adds less inside it than alone: they overlap, they do not multiply), the
1 MiB large-file chunk regime at or above 8 MiB (write-time cut only,
readers assemble any chunk list, appends keep the tail-only path), the
zero-concat segment frames (per-frame appends instead of one whole-batch
copy), the legacy-stat skip on fresh stores, and the concurrent drop
syncs. The 10× claim was tested the same way and **does not land**: the
write lane's remaining floor is the segment write itself, which moves the
same bytes APFS moves (measured: our segment write+sync ≈ APFS's own
fs::write of the same 256 MiB), so a 10× on the write would require
skipping hashing (the dedup contract) or durability (the ordering
contract). The read lane's honest win comes from the RAM-first design:
the file the session just wrote is served from the RAM tier through the
parallel fetch (5.1 ms for 256 MiB vs APFS's 16.5 ms page-cache read in
the fresh battery). Teardown stays behind `rm -rf` by durability: two
fdatasyncs are the price of the journal record and the segment tail,
evaluated and **declined with the measured reason** (rm -rf is not
durable; the concurrent shape is kept for the windows where APFS batches
the barriers). The tmpfs small-write residual (~5%) is the journal
record's write+flush per op, the provenance contract, also **declined
with the measured reason**.

### The second 10x hunt (Dec 30, floors re-probed, same-window A/B + interleaved pools)

The first pass declined the 10x on the write lane with the arithmetic
"the floor is the segment write, which moves the same bytes APFS's own
fs::write moves." This pass re-probed that floor on both devices and
shipped what the re-probe justified, behind the same attribution
discipline (every lever is a runtime toggle the receipts record:
`NODUSFS_SEG_MMAP`, `NODUSFS_READ_PAR_COPY`,
`NODUSFS_MATERIALIZE_PAR`; dedup bytes stay identical in every shape;
the durability ordering is unchanged).

The floor, re-measured (MacBook + Factory Mac mini; honesty label:
measured):

- The cost inside a large buffered `fs::write` is dominated by macOS's
  dirty-page writeback pacing, which is position- and pressure-shaped,
  not a constant: the same 256 MiB measured 16-330 ms across windows on
  the mini (fs::write 4 GiB: 0.9-4.3 GiB/s across reps in one window),
  and a burst of ten 256 MiB writes settles from 9,559 to 611 MB/s and
  back. A pwrite loop of 1 MiB frames (the store's actual frame shape)
  matches fs::write parity to within a few percent in the same window.
  The first pass's probe (segment write+sync equals fs::write) holds;
  what it missed is that both shapes pace, and the pacing moves.
- Sustained-throughput arithmetic (8 GiB continuous, mini, one run
  each, label measured with the throttle caveat): fs::write with no
  explicit sync (kernel-paced) 5.5-6.3 GiB/s until the volume's
  sustained-write throttle clamps it (reruns minutes later: 0.4-0.5
  GiB/s, both shapes); fs::write with an explicit fdatasync per 256 MiB
  cohort 2.5-3.2 GiB/s; a mapped tail with the same cohort fdatasync
  2.1-2.2 GiB/s; a mapped tail with one final sync throttles to 0.7
  GiB/s and takes a 50-100 ms-per-256-MiB writeback bill at the sync.
  An explicit-durability userspace store cannot ride the kernel's
  internal pacing, so the store's floor under the durability contract
  is the cohort-sync shape's 2.1-2.5 GiB/s, and the gap to fs::write's
  best observed 6.3 GiB/s belongs to the kernel's own deferred
  writeback, which any fsync-bearing consumer pays eventually.

The levers, and what each one measured:

| lane (mini, same-window) | all-off | compound | verdict | label |
|---|---|---|---|---|
| large-file seq write, 256 MiB vs APFS | 0.36x (0.44x in its own window) | 0.33x run / settled-phase pool 40.4 vs 39.8-40.7 ms | pacing-parity: the compound removes the buffered shape's tail (cold medians 95 to 75 ms pooled) but the settled phase is parity; the row's ratio is window-shaped, carried as spreads, not medians | measured |
| large-file seq read, 256 MiB vs APFS | 0.64-2.6x | 3.2-4.6x pooled (4.39 ms vs fs::read 14.0 ms, n=36 interleaved) | the RAM tier carries it; the parallel final copy adds ~20% at the median and removes the copy's q3 tail (17.8 to 6.65 ms) | measured |
| checkout-equivalent materialize vs cp -c | 2.05x | 3.4x (parallel writer; 3.28-3.46 across three runs) | the parallel entry writer pays ~1.6x over the serial path on the full tree | measured |
| warm-session delta materialize | n/a (new additive API) | 30 of 2,000 files written: 3.3-6.0 ms vs 57-61 ms full | **10x on the warm-session checkout lane** (10-18x, the common agent shape: a small overlay on a big base); content addressing makes the kept-files test exact; receipts as `DeltaStats` | measured |
| teardown | 5.9-6.0 ms | 5.0 ms | the drop's two fdatasyncs dominate; the new levers do not touch it | measured |
| small writes vs APFS | 1.29-1.66x | 1.80-1.93x | untouched lane confirms no regression | measured |
| dedup bytes | 0.131x | 0.131x (1660 chunks, byte-identical) | 0 impact, byte for byte, in every shape | measured |

The mapped segment tail (`NODUSFS_SEG_MMAP`, shipped default): frames
memcpy into a shared mapping of the tail segment instead of a write
syscall per batch. The durability point is unchanged and it pays the
conserved bill: the segment's fdatasync flushes mapped dirty pages
exactly as it flushed buffered-write page cache, the frame scan at
open recovers a reserved-but-unwritten tail (zero-length frames
truncate; unit-tested), the roll truncates the reserve before its
sync, and the on-disk segment bytes are identical to the buffered
shape's (unit-tested against the buffered writer byte for byte).

Optimistic fast-path routing (xxh3-class non-crypto routing into a
staging frame, SHA-256 completed lazily at the durability point,
shadow dedup index with re-verification) was **evaluated and declined
with the arithmetic**: the hash floor it attacks is 13-15 ms per 256
MiB at 8 threads (hardware SHA-256, ~20 GB/s), which is 2-5% of the
write op it would complicate, and the crash/dedup contract cases it
must add (reaper vs staging frame, concurrent dedup hit on an
unverified chunk, crash mid-window) are exactly the cases the first
decline named. The floor arithmetic did not move; the complexity would.

Producer-attested digest elision shipped as the additive, opt-in
`put_attested`: a producer that already hashed content supplies each
chunk's address under the store's cut rule; the store verifies a
sample (1 in 256 chunks hashed for real), byte-verifies every chunk it
dedups against (memcmp with the stored content, no hashing), repairs
any lying claim to the content's true address, and distrusts the whole
batch on a failed sample (full re-hash). `NODUSFS_ATTEST_VERIFY=full`
hashes everything. Arithmetic on the ingest lane (256 MiB, 8 threads,
mini): the hash pass is 14.9 ms of a 76.4 ms op, so full elision is
1.24x where a producer pays it; the dedup contract holds where it
matters (address correctness), which is the checksum-carrying-archive
trade, opt-in and never the default.

The warm-session checkout shipped as the additive
`materialize_delta(layer, base, dest)`: entries whose chunk list or
size differ from base are rewritten, dropped base entries are removed,
byte-identical entries are left exactly on disk (same chunk list = same
bytes, no re-hashing), and the receipt is `DeltaStats { files_written,
bytes_written, files_kept, files_removed }`. Measured on the W2 shape
(2,000 x 6 KiB base, 20 new + 10 changed): 3.3-6.0 ms against 57-61 ms
full - the 10x lands here, on the shape the swarm actually produces.
A no-op delta keeps everything and touches nothing (unit-tested).

The write-lane 10x verdict stands declined, now with the deeper
arithmetic: the store's floor under the durability contract is the
cohort-sync writeback shape (2.1-2.5 GiB/s measured on this volume),
fs::write's apparent 6.3 GiB/s is the kernel deferring writeback that
every fsync-bearing consumer pays, and the residual user-space costs
(hash+compress+frames ~28 ms of the ~60 ms settled op) are already
parallel to the storage. The 10x on this lane cannot come from syscall
shape or hash deferral; it would require giving up durability ordering
or dedup-by-content, both contract. The 10x that exists landed on the
warm-session checkout lane instead, where the store does strictly less
work than the general-purpose row because content addressing lets it
skip rewriting what did not change.

Next levers named by this pass: (1) cohort-fdatasync durability at the
publish boundary (WAL-style pre-sync buffer at 256 MiB-1 GiB cohorts;
the 8 GiB arithmetic prices it at 2.1 vs 0.7 GiB/s for single-final
sync, and the contract only needs data durable before the manifest
publish); (2) a paced-writeback shape for the write row's cold phase
(cold medians 95 ms vs settled 40 ms; msync(MS_ASYNC) cadence on the
mapped tail measured 128-397 ms per cohort under load, so the cadence
needs its own campaign); (3) delta materialization through the swarm
publish path (publish the overlay diff, not the merged tree).

## Quickstart

```sh
git clone https://github.com/pvarshh/nodus-fs
cd nodus-fs
make verify   # the gate: clippy + tests (65 green at the loss-lane-pass head)
make bench    # the quick head-to-head: boot, checkout-equivalent, context
              # reads, writes, appends (per-file and growing-file), dedup,
              # RAM-budget sweep, teardown, journal overhead, swarm bus
              # roundtrip + publish scaling (with per-writer publish
              # latency). Writes bench/results/nodusfs.json with honesty
              # labels, the device's ambient-load snapshot, and the
              # attribution labels for the append-path (NODUSFS_APPEND_TAIL),
              # group-commit (NODUSFS_GROUP_COMMIT), head-registry
              # (NODUSFS_HEAD_REGISTRY) and publish-rebase
              # (NODUSFS_PUBLISH_REBASE) paths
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

## POSIX trees and the network service

Nodus Compute's sandbox snapshots and CI dependency caches are moving onto NodusFS. This pass brings in what they need:

- **POSIX trees** (`src/posix.rs`): a directory tree with the executable bit, symlinks and empty directories,
  sealed into an ordinary layer. Like git, a tree keeps no owners, other mode bits or times. Attributes ride in the
  layer as reserved entries (`.nodusfs/x/<path>` executable, `.nodusfs/l/<path>` symlink whose content is the
  target, `.nodusfs/d/<path>` empty directory), so merge, dedup, transfer and rebase carry them per path and the
  frozen manifest format is unchanged. Tree files are cut at fixed 64 KiB boundaries so a client without a store
  computes the same addresses. `seal_tree_checked` bounds entries and bytes before reading any data and returns
  each file's SHA-256. `materialize` refuses to pass through an existing symlink or non-directory, opens files with
  `O_NOFOLLOW`, and creates symlinks only after every file, so no write goes through a link.
- **Merges that stay valid**: a publish's upserts win per path; base entries that conflict with them (the same path
  as another kind, a file or symlink above an upserted path, anything below an upserted file or symlink) are dropped,
  and the result must validate before the head moves.
- **Network service** (`src/net.rs`, `nodusfs serve`): POSIX trees on namespace heads over HTTP/1.1 for machines
  that do not share a disk. A token (`v1.<ns>.<r|rw>.<HMAC>`) names one namespace and a permission. A namespace
  reads chunks only from its own recent heads, can publish only chunks that are in its head or that it uploaded,
  and the "which chunks are missing" answer never depends on another namespace's content. Uploads are checked
  against their addresses. The client (`nodusfs pull` / `nodusfs push`) restores a head, remembers what it wrote,
  and later publishes only what changed, uploading only chunks the namespace cannot already use.

```sh
nodusfs serve --store /var/lib/nodusfs --listen 0.0.0.0:8098 --secret-file /etc/nodusfs.secret
nodusfs token --secret-file /etc/nodusfs.secret --ns repo-1234 --perm rw > token
nodusfs pull --url http://HOST:8098 --token-file token --root / --index /run/nodusfs.index --owner 1001:1001
#   ... the job fills caches ...
nodusfs push --url http://HOST:8098 --token-file token --root / --index /run/nodusfs.index home/runner/.cache
nodusfs seal STORE_DIR SRC_DIR            # local: print the layer id
nodusfs materialize STORE_DIR LAYER DEST  # local: write it back
```

`proofs/prove_tree_and_net.py` (needs `z3-solver`) proves the authorization table, chunk visibility, and, over a
bounded path universe, that resolving a merge yields a valid tree, keeps every upsert and drops only conflicting
base entries, and that base plus a diff equals the desired tree inside the pushed prefixes. Its source anchors fail
if the code they describe changes.

## The Linux mount

`nodusfs mount` (Linux, `cargo build --release --features mount`) serves a tree layer as a read-write
directory through FUSE, with no copy up front:

```sh
nodusfs mount --store /var/lib/nodusfs --upper /tmp/upper --ns my-workspace \
  --layer-out /tmp/new-layer --publish-ns my-workspace /mnt/ws
# ... use /mnt/ws ...
fusermount3 -u /mnt/ws        # seals the tree into a new layer and publishes the diff
```

- Mounting is instant: the namespace (directories, names, hard links, symlinks, the executable bit)
  is an in-memory table built from the manifest. Files nobody writes are read from their chunks, which
  every mount of the layer shares.
- The first write, truncate or `O_TRUNC` open copies the file up into the upper directory on local
  disk. Unlinked files stay readable through open handles until the last one closes.
- Unmount commits: the tree is sealed (unchanged files keep their chunks, so only written files are
  hashed), checked with the same validation as every tree layer, and optionally published as a diff
  against the base onto a namespace head.
- Like every tree layer it keeps no owners, other mode bits or times. Inodes belong to the mounting user.

Measured in a Linux 6.8 container (arm64, colima) against the same container's native disk:

| Workload | Mount | Native |
|---|---|---|
| `cargo build` of a fresh crate | 0.09 s | 0.07 s |
| Read 5,061 files (550 MB) | 0.45 s | 0.08 s |
| `cp -a` of the same 5,061 files into the mount | 1.26 s | 0.14 s |
| `rm -rf` of them | 0.48 s | 0.05 s |
| Unmount and commit | 0.06 s | n/a |

Per-file metadata work pays the FUSE round trip on kernels without passthrough (before 6.9), so a job
that writes thousands of small files is faster on a materialized tree (`nodusfs materialize` or `pull`).
The mount fits workspaces that are read far more than written, and forks that should start instantly.
`proofs/prove_mount.py` checks the namespace rules (link counts, no directory cycles, no data deleted
under an open handle, the base layer is never written, every commit is a valid tree) over every
sequence of up to 7 operations.

## Garbage collection

`nodusfs gc --store DIR [--keep-heads 16] [--keep-layers ID,ID] [--dry-run]` reclaims what nothing uses.
It keeps:

- every namespace head;
- the last `--keep-heads` heads of each namespace's network history (16 is the window the service still
  serves reads from);
- every pinned layer (`nodusfs pin --store DIR LAYER`, undone with `unpin`);
- any layers named with `--keep-layers`.

Every other layer manifest, its pack, and every segment frame or loose object no kept layer uses are deleted.
Live frames in partly dead segments are verified against their address and copied into new segments, which
are synced before anything is deleted. Dead manifests go before dead chunks, so a crash at any point leaves
every kept layer readable, and the next run finishes the job. Every command that opens a store holds its
exclusive lock (`DIR/LOCK`), so gc refuses to run while `serve` or `mount` has the store open.

In a run with 20 one-megabyte generations of one namespace, a second namespace and a pinned layer, keeping
3 heads took the segments from 21.2 MB to 4.0 MB in 0.02 s. The kept heads, the pinned layer and the other
namespace restored byte for byte. `proofs/prove_gc.py` checks the plan and every crash point exhaustively
over a bounded store, each crash followed by a full rerun.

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
  the publish-path pass then removed the head-contention CAS retry storm
  itself (publish-scoped rebase: the merge against the current head runs
  inside the publish critical section, so a publisher never races a head
  move and never retries; per-namespace head registry + publish-lock
  sharding). The same-window A/B rows land in the publish-path pass
  section.
- **Linux-lane comparisons**: measured for ext4, overlayfs, and JuiceFS 1.4.2
  (the colima VM lane) plus smolvm branchable-disk and virtiofs host-mount
  rows on the Factory Mac mini (receipts: bench/results/linux-lane.json,
  bench/results/smolvm-lane.json); ZFS/btrfs snapshot/clone rows and Archil
  remain honest gaps until measured.
- **CDC chunking**: content-defined chunking for shifted-insert edits, with
  its own bench.
- **FUSE3 mount**: the Linux mount seam behind the same trait.
- **`nodusfs-gc` for floating chunks**: shipped Dec 29: content-addressed
  gc of uncommitted floating chunks with a report-only default, a
  checkpointed reap, and its own eval battery (see the garbage collection
  section). The hub port's offline layer-level reaper is `nodusfs gc`.
 git dependency**: the monorepo consumes NodusFS via a path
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
