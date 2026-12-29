# The nodusfs-eval suite

The full publishable benchmark AND evaluation suite for NodusFS. Where
`nodusfs-bench` is the quick head-to-head harness, `nodusfs-eval` is the
one-command, reproducible, honesty-enforced eval: it runs a
correctness-and-durability evaluation first, then the workload battery as
alternating same-window A/B pairs against every registered baseline, and it
generates its report from a schema-versioned JSON, refusing to emit a table
that is missing any advertised row.

## Run it

```sh
make eval          # the full campaign: evals + battery, bench/results/eval.json
                   # plus the generated bench/results/eval-report.md
make eval-smoke    # short pipeline smoke (reduced sizes, same protocol);
                   # labeled smoke end to end, never a publication number
make eval-report   # re-render the report from an existing eval.json
```

Both `make eval` and `make eval-smoke` write:

- `bench/results/eval.json`: schema `nodusfs-eval/1`, machine-readable, with
  every sample array, every per-pair ambient snapshot, the sides matrix,
  and the machine/commit/ambient metadata.
- `bench/results/eval-report.md`: generated from that JSON. Never hand-edit
  it; regenerate instead (`make eval-report`).

The toolchain is pinned by rust-toolchain.toml and recorded in every results JSON's machine block, so receipts do not drift between toolchains. A campaign runs on a quiet machine, one at a time (the standing crew rule).
`--pairs` below 4 is refused: the statistical protocol is the product.

## The protocol, stated plainly

- **Same-window A/B pairs.** Each timing row runs `N >= 4` alternating
  pairs (full campaign: 5). Pair 0 runs the baseline first, pair 1 NodusFS
  first, and so on; both sides of a pair run back to back in the same
  window, so both sides see the same ambient load. Medians and p95 are
  reported next to every sample.
- **Warmup.** One untimed warmup run per side per workload before the timed
  pairs. Fixtures are built before the timed window. Content seeds are
  pair-scoped: no run dedups against an earlier run inside the store (that
  would inflate the NodusFS side against baselines that cannot dedup).
- **Ambient load recorded per pair.** Load averages, swap, and the eval
  process's RSS land in the JSON next to every pair, using the same
  snapshot the bench harness records.
- **Every number carries an honesty label**: measured (this suite, this
  device), replayed, published, estimated, arithmetic. Rows where NodusFS
  loses stay in the tables; the large-file sequential rows exist precisely
  because a general FS wins there.

## The eval gates the timing rows

Five correctness and durability checks run first and produce pass/fail plus
evidence. Each timing workload names the checks that gate it; a timing row
is published only when its gates pass, and a blocked row says so instead of
publishing a number from a failing store.

| check | verifies | gates |
|---|---|---|
| E1 | dedup verified by content equality: every committed file reads back AND materializes byte-identical to its source body | boot, materialize, context reads, writes, appends, dedup, large-file rows |
| E2 | replay of (open + ops) reconstructs a session exactly: the journal alone reproduces the committed manifest's paths, sizes, and chunk lists, then the bytes are verified | writes, appends, journal |
| E3 | drop releases everything at the observable surface: the drop journal record, the session count returning, base references staying valid, uncommitted overlay gone | teardown |
| E4 | crash consistency: SIGKILL of the writer mid-write, reopen, every published manifest materializes byte-exact, the journal never shows a committed publish whose data is missing (publish precedes record), the recovered store accepts a fresh durable write | bus roundtrip, publish scaling |
| E5 | the RAM tier caps exactly at budget: resident bytes polled after every read across a sweep over a working set far larger than the budget, with real evictions | RAM tier sweep |

The crash model in E4 is a process kill (SIGKILL), which proves the
recovery and ordering machinery: page cache survives a process kill, so
power loss is not what E4 claims to cover. The metadata publish page-cache
window is the documented known gap (docs/nodusfs.md section 5), priced and
declined with a measured reason, not hidden.

## The workload battery

| id | workload | notes |
|---|---|---|
| W_BOOT | session boot: warm COW view open vs the session-open ops | baselines: stat-walk open on the mounted FS rows; worktree add, shared clone, cp -R, cp -c; the cold first open (including the one-time pack build) is a context row because macOS cannot drop the page cache without root |
| W_MATERIALIZE | checkout-equivalent materialization | worktree add, shared clone, cp -R, cp -c, cp -R onto the RAM disk and any mounted FS |
| W_CTX_READS | first-token context reads, p50/p95 | NodusFS vs the mounted FS rows reading the same 10 context files |
| W_SMALL_WRITES | small-file writes, 2 KiB transcript shape | a zstd-1 variant is carried as a context row; the paired row runs the store default |
| W_APPENDS | N appends after N creates | the tail-only append path |
| W_APPENDS_GROWING | one file appended N times (the ledger shape) | the regime the tail-only path exists for |
| W_DEDUP | dedup ratio: 8 concurrent sessions, 90% shared | physical bytes stored vs du of 8 independent trees; the report carries the caveat that du cannot see a clone's shared blocks |
| W_LARGE_SEQ_WRITE / W_LARGE_SEQ_READ | large-file sequential throughput | the known general-FS win, kept in the suite on purpose |
| W_TEARDOWN | teardown cost: discard one session | drop vs rm -rf / worktree remove / clone+rm |
| W_JOURNAL | journal overhead | matched controls: two fresh identical stores differing only in the journal flag (journal_on vs journal_off), same bodies, same window |
| W_BUS | swarm bus roundtrip: publish, wake, read at the head | vs a raw Unix-socket echo; the gap is the product (durable, content-addressed, rebased, journaled) |
| W_RAM | RAM tier budget sweep | ours-only curve; the cyclic full-set sweep reports 0% at every budget where the set exceeds the budget (the honest LRU worst case), and the fitting hot set reports its true rate |
| W_SCALE | swarm publish scaling N=2..16 | ours-only curve; aggregate saturates at the fsync-bound commit rate |

## The baseline registry

Baselines are named and self-describing. Today's set, in report order:

| id | what it is |
|---|---|
| apfs | the device's root volume |
| tmpfs | a user-level RAM disk (hdiutil ram:// on macOS, /dev/shm on Linux) |
| git_worktree | `git worktree add` |
| git_clone_shared | `git clone --shared` |
| cp_r | full tree copy |
| cp_c | APFS clonefile on macOS, GNU cp --reflink on Linux |
| journal_on | internal control: a fresh store identical to journal_off except the journal flag (the W_JOURNAL pair) |
| journal_off | internal control: the store with the journal disabled |
| uds_echo | internal control: raw socket echo for the bus row |
| (configured) | any mounted POSIX filesystem via `--dir-baseline name=/mount/point` |

The tmpfs row is machine-scoped and says so. On macOS the backend attaches a
real RAM disk (hdiutil ram://). On Linux it uses /dev/shm only when
/proc/mounts shows /dev/shm is actually tmpfs; otherwise the backend
DEGRADES: every row it produces carries a `[not-a-tmpfs-row on this
machine]` caveat in the JSON, the report renders the caveat under the
table, and the row is then a normal-directory measurement, never a
RAM-disk number wearing the tmpfs label. Real RAM-disk cells stay
machine-scoped: a campaign's tmpfs numbers belong to the machine whose
RAM disk produced them.

The registry is the extension point and nothing above it changes to add a
row. A Linux machine adds ext4, overlayfs, ZFS or btrfs snapshot/clone, or a
FUSE row without code changes above the trait:

- **Zero code:** `nodusfs-eval --dir-baseline ext4=/mnt/ext4` runs the full
  battery against any mounted POSIX filesystem. This covers ext4, overlayfs,
  JuiceFS, NFS, and btrfs/ZFS mounts read as plain mounts.
- **One impl:** filesystem-native ops (ZFS/btrfs snapshot+clone as the
  materialization row, a FUSE mount's session boot) implement the `Backend`
  trait in `src/bin/nodusfs-eval/registry.rs` and register in
  `default_registry()`. Same workloads, same schema, same report.
- Every unsupported cell carries a stated reason in the report: a mounted
  filesystem has no bus, a copy flow has no distinct file-op path after it
  lands, and so on. No cell is silently dropped and no number is invented.

NodusFS v0/v1 is a purpose-shaped store, not a drop-in mount, and the suite
scopes its comparisons that way: the report's ours-only curves state that
they have no baseline by design.

## The schema

`bench/results/eval.json`, schema `nodusfs-eval/1`:

```
{
  "schema": "nodusfs-eval/1",
  "meta": { ts, run_kind, pairs, order_rule, warmup_rule, commit_sha,
            worktree_dirty, toolchain, host{os,arch,cpu,cores,mem},
            scale{...}, write_path{append_path, group_commit}, notes },
  "ambient_start": { load averages, swap, rss },
  "eval": { "summary": {passed, failed},
            "checks": { "E1".."E5": {title, status, evidence{}, ms} } },
  "timing": {
    "W_*": {
      "workload", "title", "metric", "subject_op", "pairs",
      "order_rule", "warmup_rule", "gates", "gate_status",
      "sides": [ {baseline, family, status: measured|not_applicable|failed, reason?} ],
      "rows": [ {baseline, baseline_op, nodusfs{p50,p95,n,...},
                 baseline_stats{...}, pair_medians_us, same_window_ratio,
                 ratio_direction, ambient[], label, gate_status} ],
      "context": { cold open / zstd-1 variant / journal bytes },
      // blocked nodes carry status=blocked + blocked_by instead of rows
    }
  },
  "ours_only_curves inside timing nodes marked ours_only",
  "honesty_labels": { vocabulary, tokens_per_bus_message{arithmetic}, ... }
}
```

## Smoke receipts

The committed `bench/results/eval-smoke.json` and
`bench/results/eval-smoke-report.md` are the suite's own smoke run at the
v1.1 head: same protocol, reduced sizes, labeled smoke. The committed
`bench/results/eval.json` and `bench/results/eval-report.md` are the full
campaign receipts at the same head (5 alternating pairs per row, quiet
window, ambient recorded per pair). The full campaign
receipts land as `bench/results/eval.json` and `bench/results/eval-report.md`
when a quiet-window campaign runs. Smoke numbers are for pipeline
validation, not publication; the tables that carry publication numbers live
in README and docs/nodusfs.md and are produced by the bench harness and this
suite's generated reports, never by hand.
