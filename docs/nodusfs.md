# NodusFS: a filesystem built for agent workloads

**Status:** v0 design, interface FROZEN for the prototype. 2026-12-28, perf
wave A of the Nodus Factory monorepo, followed the same day by the
write-path pass (tail-only appends + group commit, same-window A/B
receipts in the README). Device of record: MacBook Pro (arm64,
10 cores, 16 GB) for the prototype + quick benches; the Factory Mac mini is the
full-bench lane (queue-held tonight; no mini launches from this wave).

Directive (Pranav, Dec 28): *"we want a CUSTOM filesystem that is SUPERIOR to all
other file systems"*, scoped honestly here to **superior for agent workloads**,
proven by measured head-to-head runs on the workloads that matter (§8), with
plainly stated places where a general-purpose FS still wins (§10).

---

## 1. The problem

Agent sessions today each materialize a real checkout. The measured shape of
that on this device (perf-wave audit, Dec 28):

- 92 Capy worktree slots on the machine; a fresh slice costs ~0.76 s of bun
  install but ~207 MB of `node_modules` and (once built) ~1.5 GB of
  `engine/target` per checkout that builds.
- Session boot = git worktree/clone + install + build: seconds to minutes.
- Agent context reads (system prompt, memory records, ledger tail, transcripts)
  are many small reads against files the last N sessions also touched.
- Sessions are discarded constantly, leaving disk garbage and duplicated RAM
  caches behind.

A general-purpose FS treats every session as a first-class tenant forever.
Agents want the opposite: **cheap instant views over shared immutable
content, RAM-hot, discardable by reference drop, with every operation
receipted.**

## 2. Goals and non-goals

Goals (v0):
1. Session boot measured in microseconds-to-milliseconds (open a COW view),
   not seconds-to-minutes (clone + install).
2. Global content-addressed dedup across every session on a device.
3. RAM-first tiering: hot chunks live in RAM (fill-RAM-with-cache: high
   memory use is the healthy state), warm chunks on disk, cold prunable.
4. Zero-copy reads for hot layers (mmap of the pack file).
5. Tear-down by reference drop: dropping the last session reference reclaims
   its overlay cost; the store keeps only still-referenced layers.
6. A journaled provenance log per file op, replayable into the session state,
   and carrying the relay receipt seq when one exists (the receipts seam).

Non-goals (v0): POSIX mount semantics on macOS (see §7), network/multi-host
sharing, arbitrary syscall surface, ACLs, crash-consistency beyond the journal
replay contract. (Content-addressed garbage collection of uncommitted floating
chunks was listed here at v0 and has since landed: §13.)

## 3. Architecture

```
                 ┌───────────────────────────────┐
                 │ NodusStore (one per device)   │
                 │  objects/  chunk store        │
                 │  pack/     hot layer packs    │
                 │  layers/   layer manifests    │
                 │  journal/  provenance JSONL   │
                 │  RamTier (LRU, byte budget)   │
                 └──────────┬────────────────────┘
        seal_snapshot ▲     │ open_session(base)
   (import a real     │     ▼
    dir / git tree) ┌──────────────┐   ┌──────────────┐
                    │ Session COW  │   │ Session COW  │  … N sessions
                    │ overlay view │   │ overlay view │
                    └──────────────┘   └──────────────┘
```

- **Chunk store.** Files split into 64 KiB chunks (fixed cut in v0; CDC is a
  v1 note), each addressed by SHA-256 of its *uncompressed* bytes, stored
  zstd-3 compressed at `objects/<ab>/<addr>.nkz`. Identical chunks across
  every session and layer dedup by construction. **Large-file regime (Dec
  29 loss-lane pass):** files at or above 8 MiB cut at 1 MiB
  (`NODUSFS_LARGE_CHUNK_REGIME=0` restores the old rule for attribution).
  Boundaries are a write-time cut only: a reader assembles whatever chunk
  list a manifest or journal record carries, so files written under any
  prior rule read back unchanged, and an appended file's chunk list
  legitimately mixes boundary sizes (1 MiB prefix chunks + len/8 tail
  chunks). SHA-256 runs through CommonCrypto on Apple Silicon
  (`NODUSFS_HW_SHA=0` forces the portable path): the crypto-extension
  dispatch measures ~5x the portable sha2 path on this device and the two
  agree byte for byte (unit-tested), so content addressing is identical
  whichever way a build runs.
- **Layers.** An immutable snapshot: a manifest object (sorted
  path → chunk list + per-entry size/mtime) whose hash is the `LayerId`.
  Committing a session seals its overlay into a new layer; nothing inside a
  layer ever mutates.
- **Sessions.** A `Session` = base `LayerId` + an in-RAM overlay
  (`BTreeMap<Path, OverlayEntry>`). Reads resolve overlay-first, then base;
  writes land in the overlay only (chunked + stored as floating chunks
  immediately, so RAM pressure stays bounded and commits are cheap).
- **RAM-first tier.** `RamTier` is an LRU keyed by chunk address with a byte
  budget (default 256 MiB, env `NODUSFS_RAM_BUDGET_BYTES`). Every chunk read
  goes through it; hits/misses/evictions/bytes are counted per store and per
  session. Hot layer packs are additionally **mmap'd** so reads inside the
  pack are zero-copy slices; the LRU tracks what is *served hot* either way.
- **Journal.** Append-only JSONL per store: one record per session op
  (open/read-aggregate/write/delete/commit/drop) with timestamps, chunk
  addresses, byte counts, and an optional `receipt_seq` back-reference into
  the relay receipt log. Replay of (open + ops) reconstructs a session's
  overlay, the replayable-sessions / second-brain seam.

## 4. Interface: FROZEN for v0 (the engine codes against this)

```rust
/// A per-session COW view. The only surface agent-side code touches.
pub trait AgentView {
    fn read(&self, path: &str) -> Result<Vec<u8>, FsError>;
    fn write(&mut self, path: &str, data: &[u8]) -> Result<WriteReceipt, FsError>;
    /// Appends are the transcript/ledger shape; the v1.1 write path is
    /// tail-only: the shared prefix chunks stay intact and only the
    /// appended bytes are chunked and stored (O(append), not O(file);
    /// the rechunk path stays behind NODUSFS_APPEND_TAIL=0).
    fn append(&mut self, path: &str, data: &[u8]) -> Result<(), FsError>;
    fn delete(&mut self, path: &str) -> Result<(), FsError>;
    fn stat(&self, path: &str) -> Option<EntryStat>;
    fn list(&self, prefix: &str) -> Vec<String>;
    /// Seal the overlay into a new immutable layer; the session keeps
    /// running on top of its own commit (base flips to the new layer).
    fn commit(&mut self) -> Result<LayerId, FsError>;
    /// Cache/journal accounting for this session so far.
    fn stats(&self) -> ViewStats;
}
/// Drop of the session handle = teardown: journal `drop` record, overlay
/// released, base-layer references released. No explicit close call.

/// The store facade. One per device (state dir), shared by all sessions.
pub trait AgentFs {
    /// Open a COW session over a base layer (None = empty world).
    fn open_session(&self, base: Option<LayerId>)
        -> Result<Box<dyn AgentView + Send>, FsError>;
    /// Import a real directory tree (e.g. a git worktree) as a new layer.
    fn seal_snapshot(&self, root: &Path) -> Result<LayerId, FsError>;
    /// Export a layer back to a real directory (checkout-equivalent).
    fn materialize(&self, layer: LayerId, dest: &Path) -> Result<(), FsError>;    fn open_layer(&self, layer: LayerId) -> Result<LayerReader, FsError>;
    fn stats(&self) -> StoreStats;
}
```

Wire shape (the service seam, same philosophy as the engine's versioned UDS
contract): line-delimited JSON over a UDS, one request/response per line:
`{"id":n,"op":"open|read|write|stat|list|commit|drop|stats", ...}`. v0 ships
`nodusfsd` + a thin client; the bench measures the in-process library path and
labels the UDS path separately.

## 5. Formats

- **v1 object storage: packed segments.** Chunks live in append-only
  segment files (`segments/seg-<n>.seg`) as self-describing frames
  (`u32 payload_len | 32B addr | zstd payload`), written **one batch per
  session write** (one syscall per write, not four per chunk: the v0
  per-chunk object files cost a ≥4 KiB APFS block and four syscalls each,
  the measured ~10× small-file-write loss). A crashed tail is recovered by
  scanning the frames (index self-heals); the per-segment index file is an
  optimization, never a correctness requirement. v0's per-chunk `objects/`
  layout remains readable as a fallback. **Parallel write pipeline (Dec 29
  loss-lane pass):** batches above 8 chunks and 256 KiB hash and compress
  across a scoped worker pool (`NODUSFS_PAR_PIPELINE=0` restores the
  sequential shape for attribution), encode complete frames outside the
  segments lock (no whole-batch concat copy), and take the freshness check
  before any compression work: dedup stays by construction, every chunk is
  hashed and looked up first. The per-chunk legacy `objects/` stat is
  skipped on stores that never carried v0 objects (`NODUSFS_LEGACY_STAT=1`
  forces the scan); reads above 8 chunks fetch through the same worker
  pool with the ordered copy once at the end. The read path's final
  ordered copy of a large read runs across the same worker pool
  (`NODUSFS_READ_PAR_COPY=0` restores the serial extend for
  attribution): the copy is the read lane's floor once the chunks are
  fetched, and the parallel form measured the q3 tail down from 17.8 to
  6.65 ms with the median ~20% ahead (interleaved pool, n=36 per shape). **Mapped segment tail (Dec
  30 second-hunt pass):** the tail segment's frames land by memcpy into a
  shared mapping (`NODUSFS_SEG_MMAP=0` restores the buffered shape for
  attribution). The file is reserved one window past the last written
  byte so consecutive batches ride one mapping; the reserved length is
  part of the write, so the tail's fdatasync at any durability point
  makes written frames durable exactly as the buffered shape's did
  (mapped dirty pages flush with the same syscall that flushed buffered
  page cache). The roll truncates the reserve before its sync (a shrink
  under a live mapping is a SIGBUS), and the frame scan at open treats a
  zero payload length as the reserve or a torn tail and truncates to the
  last full frame, so a crash inside the window recovers exactly the
  buffered shape's state (unit-tested; the rolled segment's on-disk
  bytes are unit-tested identical to the buffered writer's). The
  measured effect: the write op stops paying macOS dirty-page pacing
  inside each append syscall; the pacing bill is conserved at the
  durability point, where the contract already pays it.
- Manifest object: JSON `{"layer":"<hex>","entries":[{"path":..,"chunks":["<hex>"],"size":n,"mode":m}]}`
  stored in `layers/<hex>.json`; `LayerId` = SHA-256 of the canonical manifest
  bytes.
- **Materialization (Dec 30 second-hunt pass):** `materialize_layer`
  creates the parents serially and sorted, then writes the entries across
  the same scoped worker pool as the write path (`NODUSFS_MATERIALIZE_PAR=0`
  restores the serial shape for attribution; entries are independent paths,
  so the writes have no ordering constraint between them). The additive
  warm-session form is `materialize_delta(layer, base, dest)`: entries whose
  chunk list or size differ from `base` are rewritten, base entries the
  layer dropped are removed, and byte-identical entries (same chunk list =
  same bytes by content addressing, so no re-hash of the destination) are
  left exactly as they sit on disk. The receipt is
  `DeltaStats { files_written, bytes_written, files_kept, files_removed }`:
  what the checkout actually wrote. Measured on the W2 shape (2,000 x 6 KiB
  base, a 30-file overlay): 3.3-6.0 ms against 57-61 ms for the full
  materialize - the 10x lands on the warm-session checkout lane, the shape
  a swarm actually produces (a small overlay on a big base).
- **Producer-attested ingest (additive, opt-in, never the default).**
  `put_attested(items)` takes each chunk's bytes with a producer-supplied
  address (the digest the producer already computed under the store's cut
  rule). The store verifies a sample (1 chunk in 256 is hashed for real),
  byte-verifies every chunk it dedups against (memcmp with the stored
  content, no hashing), repairs any lying claim to the content's true
  address before any reference is taken, and distrusts the whole batch on
  a failed sample (every chunk hashed). `NODUSFS_ATTEST_VERIFY=full`
  hashes everything (the full contract, no speedup). The dedup contract
  holds where it matters (address correctness): the checksum-carrying-
  archive trade, priced at 1.24x on the ingest lane (the hash pass is
  14.9 of 76.4 ms per 256 MiB at 8 threads) for producers that already
  hashed. The store's returned addresses are its truth: where a claim was
  wrong the corrected address comes back, so the caller's manifest always
  matches the store.
- Pack file (per layer, built lazily on first open): uncompressed
  concatenation of the layer's chunks + a footer index
  `(addr → offset,len)`; mmapped on open. Rebuilding a pack is idempotent,
  and the pack builder fetches chunks through the store (segments included).
- Journal record (JSONL):
  `{"ts":ms,"session":"s…","seq":n,"op":"open|write|append|delete|commit|drop","path":?,"chunks":[..],"bytes":n,"receipt_seq":?}`.
  An `append` record carries only the chunks the op ADDED (the tail-only
  path never re-chunks the file, so the record is O(append) bytes, not
  O(file)); replay extends the entry's chunk list in journal order the
  same way the runtime does. Torn tail = last line without `\n` → dropped
  on replay (same contract as the relay receipt log).
- **Tail-only chunking (v1.1 appends).** An append keeps the entry's whole
  existing chunk list intact and appends `chunk_bytes(data)` for the
  appended bytes only: no read of the file, no re-chunk of the prefix, and
  the overlay entry extends in place (no per-append clone of the chunk
  list). The tradeoff is stated: chunking is no longer a pure function of
  content alone. The same bytes reached by different op sequences
  (write-all-at-once vs incrementally appended) may chunk differently, so
  they can produce different (equally valid) layer ids; dedup within and
  across identical op sequences is unchanged, and durability, reads, and
  commits are unaffected. The pre-tail read+re-chunk+write path remains
  available behind the `NODUSFS_APPEND_TAIL=0` measurement toggle.
- Durability ordering: the segment store fdatasyncs **before** a commit's
  manifest is published and the journal records the commit; the journal
  never references unwritten data. **Group commit (v1.1):** concurrent
  publishers share that fdatasync: a writer joins with an epoch ticket
  after its frames hit the segment, one leader syncs for the whole batch
  (the leader dups the fd so segment appends keep landing during the
  sync), and a ticket holder proceeds only once a completed sync covers
  its ticket. A CAS retry after a head race re-publishes without a second
  sync because a rebase adds no new frames. The per-segment index is
  written at segment roll (from the writer's own frame list), not at
  every sync; the open-path frame scan of the tail segment is the
  authority and recovers a crash before the roll (the scan was already
  the tested no-index path, and scanning the tail also makes uncommitted
  tail frames visible on reopen instead of silently invisible). The
  manifest and swarm-head publishes are atomic renames whose bytes ride
  the page cache, as they always have: a power-loss window there is a
  documented known gap, and the same-window A/B priced two added metadata
  fdatasyncs at ~8 ms per publish, so the gap is stated rather than paid
  for on the hot path.
- **Drop (teardown) durability, restated (Dec 29 loss-lane pass).** A drop
  makes two things durable, in two files, and the two durability points
  now run **concurrently** (the segment tail's fdatasync and the journal's
  drop record + fdatasync; `NODUSFS_DROP_PAR_SYNC=0` restores the serial
  shape for attribution). Segment-before-journal ordering is required at
  a commit (the manifest publish must not precede its data) and is NOT
  required at a drop: a dropped session holds no live references, so its
  frames are either durable by the time drop() returns or re-creatable
  garbage after a crash in the window between the two syncs (the gc
  replay-needed rule never reaps a session without a drop record, and a
  torn tail is truncated by the frame scan at reopen). What this buys:
  the drop's two ~4 ms fdatasyncs stop serializing. The segment sync
  itself is skipped outright when the store's unsynced-bytes counter is
  zero (the last successful sync already covered every frame;
  `NODUSFS_DROP_SKIP_CLEAN=0` forces it for attribution). A drop of a
  journal-off store keeps its segment sync exactly as before.

## 6. Tiering policy (fill-RAM-with-cache, honestly priced)

- RAM budget default 256 MiB per store (device-sized; the 16 GB MacBook and
  the 24 GB mini both afford it inside the memory-substrate budget).
- Reads: LRU hit → serve from RAM (or mmap slice when the pack is mapped);
  miss → disk read, decompress, insert into LRU.
- Writes: chunks enter RAM immediately (they are about to be read again by
  the agent loop) and persist to `objects/` in the same call.
- Eviction is *demotion to disk*, never loss: everything is durable in
  `objects/` the moment it is written.
- Accounting is mandatory: `StoreStats { ram_hits, ram_misses, ram_bytes,
  evictions, disk_read_bytes, dedup_saved_bytes }` and per-session
  `ViewStats`: hit rate per GB is a first-class benchmark output (§8 W6).

## 7. macOS seam: measured, decided Dec 28

| seam | measured state (this device, 2026-12-28) | friction | decision |
|---|---|---|---|
| macFUSE (kext) | absent: `/Library/Filesystems/` holds only `NetFSPlugins`; no libfuse in `/usr/local/lib` or `/opt/homebrew/lib` | kext/system-extension approval + likely reboot + person action | declined for v0 |
| loopback NFS | `mount_nfs localhost:/tmp …` → "Connection refused" (nfsd not running); mounting also requires root even when nfsd runs | needs nfsd enable + sudo per mount | declined |
| Docker-in-VM (overlayfs) | `docker version` → not installed | install + VM RAM cost | declined; overlayfs stays a mini-lane baseline |
| RAM disk (`hdiutil ram://` + `diskutil eraseVolume HFS+`) | works **user-level, no sudo**: 64 MiB volume at `/Volumes/nodusram`, 3.9 GB/s sequential write | none | used as the tmpfs *baseline*, not the seam |
| **in-process library + UDS service (`nodusfsd`) + Rust client shim** | n/a | none | **chosen for v0** |

Rationale: the engine already standardized on "one Rust sidecar, versioned
line protocol over UDS" (the Nodus Factory monorepo's docs/architecture.md §3);
NodusFS joins that shape
instead of fighting macOS mount permissions. The Linux/mini lane gets a real
FUSE3 mount (`fusermount` is unprivileged there) as the wave-2 seam; v0 keeps
the mount behind the same trait so nothing above it changes.

## 8. Benchmark plan (harness EXISTS and baselines run BEFORE the FS code)

Harness: a plain Rust bin (`cargo run --release --bin nodusfs-bench -- --quick`,
or `make bench`). Baselines for arbitrary mounted POSIX filesystems
(JuiceFS, NFS, btrfs: the Linux-lane rows) are in flight on the monorepo's
wave-B lane; they will run the same harness unmodified. The monorepo's
standing sweep wires this harness as a quick-safe stage via a path dependency
on this repo. Every number lands in
`bench/results/nodusfs.json` with the honesty
label and the device's ambient-load snapshot (load avg, swap) at run time.

| id | workload | metric | baselines on the same box |
|---|---|---|---|
| W1 | session boot, cold store / warm RAM | µs per open_session | `git clone --shared`, `git worktree add`, `cp -c` APFS clone, dir open+stat walk on APFS and the RAM disk |
| W2 | checkout-equivalent: materialize N files | wall for 2,000 files / ~12 MB | `git clone --shared`, `cp -c`, plain tree copy |
| W3 | first-token context read: 20 hottest files, p50/p95 | µs | same file set on APFS (warm page cache) and RAM disk |
| W4 | transcript shape: create+write 5,000 × ~2 KiB, then 5,000 appends | ops/s | APFS, RAM disk |
| W4b | growing-file appends: ONE ledger file, N × 512 B appends (the O(append) vs O(file) regime split; the tail-only path's target shape) | ops/s | APFS (open+write per append) |
| W5 | dedup: 8 concurrent sessions, controlled overlap of transcript bodies | logical bytes : stored bytes; disk usage vs 8 independent trees | APFS du of 8 tree copies |
| W6 | RAM efficiency: budget sweep {32, 128, 512 MiB} over a fixed working set | hit rate per GB, RSS delta | n/a (ours-only; reported as a curve, no dishonest baseline) |
| W7 | teardown: drop 8 sessions | wall + RSS returned | `rm -rf` of 8 tree copies on APFS |
| W8 | journal overhead: W4 with journal on vs off | ops/s delta, bytes/op | n/a |

Superiority is claimed only where measured on the same box in the same run.
`overlayfs` rows carry the label **not-measurable-on-this-device (Linux/mini
lane)** rather than an invented number.

## 9. Integration sketch (behind the trait, no big-bang cutover)

- **Engine agent sessions** (`factory-engine` / PTY hosts in `factory-agent`):
  a session's scratch FS (transcripts, per-run scratch) becomes an
  `AgentView` over a base layer seeded by `seal_snapshot` of the checked-out
  tree. The trait keeps today's real-dir behavior available (`materialize`)
  so nothing is forced over at once.
- **Orchestrator per-thread worktrees**: the orchestrator keeps git
  worktrees as the source of truth for *code*, and additionally seals each
  session's starting tree into NodusFS so context reads and receipts-grade
  replay come from the store, not from re-reading the disk.
- **Memory substrate** (`factory-memory`): payload blobs (`payload.rs` reads
  `{hash}.blob` files) can be served from NodusFS chunks: the blob hash and
  the chunk address are both content-derived, so the substrate's store maps
  onto the chunk store without a second dedup layer.

## 10. Honest limits (where a general FS still wins)

- **Small-file writes: WON as of the v1 write path** (was the v0 loss row).
  Segment packing + per-write batching + the compression-level tune moved
  2 KiB-file writes from ~1.8-2.0k ops/s (v0) to **18.4k ops/s at zstd-3
  (1.10× APFS) and 22.2k at zstd-1 (1.32× APFS)**; the Dec 28 write-path
  pass then moved appends from exact APFS parity (~44.8k ops/s both, and
  0.86× in the quiet window) to **114,182-126,084 ops/s = 1.86-1.97× APFS
  same-run** with the tail-only path, and the growing-file lane from
  945-1,119 ops/s (rechunk) to 55,947-82,147 ops/s (tail-only, median 69×
  same-binary A/B). The remaining loss is to a RAM disk
  (~31-33k ops/s), which is neither durable nor deduped; that trade is
  the point. Async/background zstd was evaluated and declined: with the
  syscall cost gone, level 1 already clears parity, and a background
  compressor adds commit-latency coupling for headroom we did not need.
- APFS wins raw large-file sequential throughput and any syscall-complete
  POSIX surface; NodusFS v0/v1 is a purpose-shaped store, not a drop-in mount.
  The second hunt's deeper statement of this (Dec 30, measured): a large
  buffered fs::write's apparent 6.3 GiB/s is macOS deferring writeback that
  every fsync-bearing consumer pays; the store's floor under the durability
  contract is the cohort-sync shape (2.1-2.5 GiB/s measured on this volume
  before the sustained-write throttle clamps everything to ~0.5 GiB/s). The
  write lane's 10x stays declined on that arithmetic, and the honest 10x
  landed on the warm-session checkout lane instead (materialize_delta,
  measured above).
- The RAM tier costs real RSS; on a memory-starved box the hit rate per GB
  can be a bad trade; that is why W6 exists, so the trade is measured, not
  assumed.
- **overlayfs, ZFS/btrfs clones, and other Linux-class baselines are
  REQUIREMENTS, not measurements, on this device** (no FUSE, no Docker):
  the mini queue owns those rows (same nodusfs-bench harness runs there
  unmodified). Until they land, cross-platform superiority claims stay
  scoped to this device's measured set.
- Fixed-boundary chunking dedups worse than CDC on shifted-insert edits;
  the len/8 sub-chunk regime recovers the transcript/ledger shapes (4.45×
  measured across 8 sessions). CDC is a v1 candidate with its own bench.
- Single-host scope: no cross-device dedup, no replication.

## 11. Swarm: the filesystem as the crew's bus (v1, additive)

The brief: NodusFS is designed **for agent swarms and their communication
with each other**. v1 ships that as an additive extension: the frozen v0
interface is untouched, and every swarm primitive composes with it:

- **Swarm namespaces.** `swarms/<ns>/head` holds the namespace's current
  layer id. A member session opens on the head (a COW session over the
  shared layer): every agent reads the shared prompt/artifacts without a
  copy, and writes are its own overlay until published.
- **Publish = rebase against the current head.** A publisher's overlay is
  merged against the namespace's CURRENT head inside the namespace's
  publish critical section: one merge, one build, one head move. There is
  no optimistic build and no CAS retry on the publish path, so a publisher
  never races a head move (the measured Dec 28 shape: at N=16 the
  per-writer publish interval was ~69 ms against ~6 ms solo, arithmetic
  from the measured rows, and the delta was rebase rebuilds plus backoff
  under head moves). The lock is never held across user code: the caller
  collects its overlay ops before the call and adopts the published state
  after it. The rebase still adds no new frames, so the durability point
  stays the single pre-publish group sync, and the ordering contract
  (segment sync before manifest publish) is unchanged. The head is served
  from a per-namespace in-memory registry seeded from the head file (the
  file stays the durable artifact, renamed on every publish; the registry
  is authoritative within its process, the same single-writer-process
  shape the bus generation uses), and each namespace owns its publish
  lock, so independent sessions contend only when they touch the same
  head. The CAS-with-expect path remains where failing on a head move is
  the semantics: `swarm_commit(expect)` (claims, seeds) retries with
  randomized backoff, 200 µs → 4 ms; bound 128. Both publish shapes stay
  behind attribution toggles: `NODUSFS_PUBLISH_REBASE=0` restores the
  optimistic build-then-CAS loop, `NODUSFS_HEAD_REGISTRY=0` restores the
  global publish lock plus a head-file read per look.
- **The cohort gate.** The publish critical section runs file I/O (the
  manifest write and the head rename), and on this device an APFS
  write+rename stalls ~20 ms p50 behind concurrent segment-sync churn
  (probe: 0.115 ms quiet, 20.1 ms under 4-way fdatasync churn). So a sync
  leader parks while covered publishers are still draining their head
  moves (`GroupSyncState::drain`): one batched fdatasync carries the whole
  publishing cohort, and the cohort's publishes run in a quiet window with
  no sync in flight. The measured batch went from 1.0 to 12.5 publishers
  per fdatasync at N=16 and the aggregate ceiling moved from ~1 sync per
  message to ~1 sync per cohort. The gate is part of the rebase shape
  (the optimistic attribution shape runs ungated); the cohort-linger
  window (`NODUSFS_SYNC_LINGER_US`) was evaluated with the gate and
  declined with the measured reason: parity to slightly negative, because
  once the gate un-throttles ticket arrivals the batches form on their
  own. Default 0, the knob stays for attribution.
- **The bus.** A generation counter + condvar (`swarm_gen`/`swarm_cv`):
  every publish bumps the generation and wakes every waiter. Readers block
  on the condvar: zero polling, zero CPU while idle. Cross-process
  readers go through the service's `swarm_wait` op on the same generation.
- **Work claiming.** `swarm_claim(from, to)` is an atomic-rename claim:
  racing claims resolve serially (the winner's rename publishes the claim
  layer; the loser sees the head move and reports unclaimed). A claim is a
  real commit: it is in the provenance journal like every other write.
- **`SwarmView` trait** (v1, additive to the frozen v0 `AgentView`):
  `try_claim`, `swarm_ns`, `swarm_wait`, `commit_to_swarm`. Agents code
  against the trait, so the prototype and the Linux FUSE build stay
  interchangeable.
- **The journal is the communication ledger.** Every claim and publish
  carries a journal record with the receipt seq; a swarm's work is
  auditable from the filesystem itself, with no external coordination
  store.

### The bus as khipu carrier (KHBLK01)

The bus is codec-agnostic: a message is bytes and lands as
content-addressed chunks, so a swarm's shared prompt and artifact prefixes
dedup across members by construction. The intended dense-payload carrier is
the **KHBLK01** block layout from the khipu comms prototype (§khipu spec,
now integrated): 64 KiB blocks with a 64-byte self-describing header whose
payload SHA-256 **is** the content address; a block published to a swarm
namespace verifies by hash on read without re-decoding, and the same
dedup domain (identical payload bytes → identical chunk address) applies to
messages and files alike. The khipu prototype's measured codec numbers carry
over as the reason this integration is the default: **0.74 ms p50
commit→verify→spine at 0 tokens**, spine sizes 336-1440 bits, canvas
fidelity 0.582 vs words 0.337, and the words-in-prompt alternative measured
at 1098–1755 tokens with reproduced parse corruption (2/2). The
`dense/khipu+v1` UDS fallback kind is the degrade seam: when the FS service
is unreachable, the bus falls back to a socket carrying the same block
layout, not a new protocol.

### Measured swarm rows (MacBook, ambient load 6.12 recorded; write-path pass rows same-window ambient 3.1-4.8)

| row | NodusFS | baseline | note | label |
|---|---|---|---|---|
| bus roundtrip (publish → wake → read, 16 KiB message) | **recorded 13.9 ms p50 / 16.6 p95 · fresh rerun 10.9 ms p50 · write-path pass 5.9-6.8 ms p50 = 0.45-0.62× same-window (median 0.51×)** | raw UDS socket echo **49 µs** p50 | the gap is the *product*: the FS commit is durable (one batched fdatasync before publish; group commit prices the sync once per batch), content-addressed, rebased, and journaled; a socket echo is none of those | measured |
| tokens per message (16 KiB payload) | **0** (the payload never enters a prompt: arithmetic) | words-in-prompt ~4,096 tokens *estimated* at 4 chars/token; the published orchestration baseline is ~2.5 s/turn | the bus moves payload without spending prompt tokens | 0-token row: arithmetic; words row: estimated; 2.5 s: published |
| concurrent publish scaling (one namespace) | **recorded 91 → 126 msgs/s aggregate at N=2 → 16 (fsync-bound) · write-path pass 227-238 msgs/s at N=16 = 1.23-1.37× same-window (median 1.32×); N=2 parity (median 1.01×) · publish-path pass: N=16 aggregate 208.6 → 687.9 msgs/s = 3.30× same-window (8 pairs, ranges 202.9-217.4 vs 655.7-726.2), N=8 3.05×, N=4 2.12×, N=2 parity 1.04×; per-writer publish p50 28.6 → 18.7 ms = 0.65×, p95 186.0 → 30.7 ms = 0.17×; the batch went from 1.0 to 12.5 publishers per fdatasync** | n/a (ours-only curve) | the flat 227-238 curve was the segment fdatasync serializing at a batch of 1 (sync wait was 84% of the N=16 wall, ~4.2 ms per sync, measured per lane): the CAS retry storm throttled covered writers from re-ticketing, which held the batch at 1, and the rebase-without-gate iteration measured worse (0.82× aggregate, declined with the measured reason). The cohort gate lets one sync carry the publishing cohort and gives its head moves a quiet I/O window; with two writers the sync chain still prices at one sync per publish either way (batch/sync 0.96 measured) | measured |
| cross-agent dedup under the swarm (8 KiB shared prefix per writer) | **4.04×** (stored/logical per round, every N) | n/a (ours-only) | message bodies that share a prefix cost ~25% of their bytes once | measured |

### Positioning against distributed filesystems (the JuiceFS row)

NodusFS is **local-first and single-host**; JuiceFS is a distributed FS
over object storage built for training-data scale. These are different
products and the comparison is a required row, not a dismissal: the same
harness runs against a locally mounted JuiceFS (SQLite/local-disk backend,
no cloud) through the `--posix-dir` baseline flag, on the Linux lane (the
MacBook has no FUSE; the mini's queue owns the row alongside overlayfs and
ZFS/btrfs clones). What we expect to win on agent-local shape: session
boot, context reads, dedup, the bus itself (a namespace head and CAS
publish are not a JuiceFS concept). And what we expect to lose on
distributed scale: cross-host mounts, metadata service, replication. The
row lands measured, not assumed.

## 12. Wave sequencing (this document freezes steps 1-4)

1. ✅ Design + interface freeze (this doc).
2. ✅ Bench harness + baselines measured **before** FS code lands.
3. ✅ Prototype `nodusfs` crate (canonical public repo `nodus-compute/NodusFS`)
   (Apache-2.0), own workspace at repo root.
4. ✅ Head-to-head runs + the v1 write path (segment packing + batching +
   the zstd tune) + swarm v1 with measured rows S1-S3 (§11).
5. ✅ Write-path pass (Dec 28, this repo): tail-only appends (W4b lane
   added) + group commit for swarm publishes; same-window A/B receipts in
   the README.
6. ✅ nodusfs-gc (Dec 29, this repo): content-addressed gc of uncommitted
   floating chunks; report-only default, checkpointed reap, eval battery (§13).
7. Integration PR behind the trait (follow-up; not this wave).
8. Linux lane: FUSE3 mount + JuiceFS/overlayfs/ZFS rows on the mini.

## 13. Garbage collection (nodusfs-gc, landed Dec 29)

A discarded session leaves its overlay chunks stored in the segment pool but
referenced by nothing. GC closes that loop with content-addressed collection
whose default is **report-only**: the inventory of zero-reference chunks with
counts and bytes is computed and returned, and nothing is written, moved, or
receipted. Reaping runs behind an explicit flag (the store API's `GcMode::Reap`
or `nodusfs-gc --reap`), receipts into the provenance journal, and is
replayable from that audit trail.

**Liveness.** A chunk is live at marking time iff any of:

1. a committed layer's manifest references it. The durable truth is read
   fresh every run: every manifest file under `layers/` (swarm heads are
   manifests too). In-memory layer references are never trusted, so a
   store reopened after a crash marks correctly from the first run.
2. a live session's overlay holds a floating reference (in-process).
3. the provenance journal carries a record of a session that has not yet
   recorded `drop`. Replay-needed records protect their chunks: a session
   that crashed mid-flight stays reconstructable, so its overlay chunks stay
   put. This is the rule that makes the eval property "no gc run can ever
   reap a chunk a replay would need" true by construction, not by hope.
4. an in-flight publish: covered by 2 and 3, since publish chunks are the
   committing session's live references until the refs transfer to the layer.

Only chunks unreferenced by all of those are candidates.

**Crash consistency, stated plainly.** Marks are recomputed from durable
state on every run; no mutable marking state is persisted anywhere. The one
persisted artifact is the checkpoint marker, `gc/marker.json`, written
atomically (tmp + rename, fsynced before the rename: deliberately stronger
than the manifest publish path, because the marker anchors audit claims)
between mark pass 1 and pass 2. It carries the epoch, a run id, the
candidate counts, and the journal's prefix at the boundary: byte length,
line count, SHA-256. Journal replay confirms the marker: the journal is
append-only, so a recorded prefix must still hash true; a mismatch is
staleness or tampering, never normal growth. A marker that fails
confirmation is reported (`marker_stale_detected`) and marking is recomputed;
the run's own marker failing confirmation right after it was written aborts
the run before any byte is touched.

**The grace rule (commit-during-gc).** A candidate is reaped only after it
has been unreferenced across the checkpoint boundary: unreferenced at mark
pass 1, marker written and confirmed, then mark pass 2 re-verifies with the
zero-reference check nested inside the segments lock that removes frames. A
concurrent commit that references a candidate cancels it under the reference
lock, and the write path's commit section re-verifies every address's
presence under that same lock before taking references, so a committing
session can never reference data a reap removed. The write path also
re-stores any dedup-arm chunk whose frames vanished mid-write, so a
reference is never taken against absent data.

**Physical reclaim.** Reclaim is whole-segment compaction: the affected
segment's surviving frames are rewritten into a fresh segment file
(fdatasynced, published by rename, then the old segment retired), so a
crash mid-reap can only resurrect reaped frames (the next run re-reaps
them) and never lose a survivor. The open tail segment is rolled first (a
legitimate segment roll: fdatasync + roll-time index), so every segment is
compactable. v0-layout per-chunk object files are deleted directly, and
only when their address is truly zero-reference.

**Accounting.** Reclaimed bytes and counts go back into the store stats:
`disk_bytes`, chunk count, and `logical_bytes` drop by exactly what a reap
removed, plus the `gc_*` counters (`StoreStats`), so the dedup ratio and
RAM numbers stay honest after a run (reaped chunks also leave the RAM
tier, so a cache hit can never serve data the store no longer holds).

**Audit.** Every reap is receipted into the provenance journal as one `gc`
record: epoch, run id, timestamp, the journal prefix it marked across
(length + sha256), and the reaped list with per-chunk stored and logical
bytes. What was reaped, when, and why it was a candidate at that moment is
replayable from the journal alone.

**Eval battery.** `cargo test gc_eval` (or `make gc-eval`) gates: (a) reap
over a store with discarded sessions reaps only true zero-reference chunks,
(b) no run reaps a chunk a replay would need (crash case, across a store
reopen), (c) concurrent commit-during-gc loses no referenced chunk, with
writers deliberately re-writing garbage bytes to race the dedup-resurrection
arm, (d) report-only mode touches nothing (byte-identical store files,
identical accounting, no marker), plus marker staleness detection, audit
replay, and v0-layout object reaping.

**Measured rows** (one `nodusfs-bench --gc-only` campaign, quiet device,
ambient load 2.63 recorded; honesty label: measured, same-window
interleaved A/B for the concurrency row): mark + report p50 over a
400-chunk store: 4.8 ms; one reap of 400 garbage chunks (~1.9 MB stored,
50 discarded sessions): 30 ms wall, 100% of the seeded garbage reclaimed
and the accounting moved by exactly that amount; concurrent writes during a
reap loop: 0.67x the solo write rate (81 vs 121 ops/s of 4 KiB writes,
medians of two interleaved pairs).

**Limits, stated.** GC is single-runner per store (the store's own sidecar
process). In-process concurrent commits are fully protected and tested;
cross-process stores are out of scope for v1, and their liveness protection
comes from the manifests and the journal rather than another process's live
sessions. Sessions that dropped leave only journal receipts, not data: the
second-brain replay seam is guaranteed for crash-orphaned (non-terminal)
sessions and for committed content (via layers), while a dropped session's
discarded overlay bytes are exactly what gc exists to reclaim.
