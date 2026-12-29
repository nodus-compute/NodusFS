# smolvm lane: how the branchable-disk and host-mount rows were measured

Same machine as docs/linux-lane.md (the Factory Mac mini, Apple M5 Pro, 24 GB,
macOS 27.2): every row here is a Mac mini row via a smolvm guest, never mixed
into a MacBook Pro table. Follow-up lane to the colima lane, same suite
version (nodus-fs at 912a3fe, schema nodusfs-eval/1), same protocol.

## The environment

- smolvm 1.46.2, installed from the published Homebrew tap (signed release
  with the Hypervisor.framework entitlement; no build from source).
- One machine, nodusfs-lane: image alpine (Alpine 3.25 guest, Linux kernel
  6.18.67 aarch64), 4 vCPU, 8192 MiB (elastic memory on macOS), network on.
- The suite ran inside the guest against the suite's own fixtures, as in the
  colima lane. rustc 1.100.1 (Alpine), release build 38 s.

## The two comparable seams

| row id | what it is |
|---|---|
| smolvm-disk | /workspace on /dev/vda: ext4 on the machine's own disk, which is smolvm's branchable, log-structured virtual disk layer. The guest root is an overlay whose upperdir also lives on this disk. |
| smolvm-host-mount | a host directory mounted into the guest at /mnt/host (virtiofs, buffered path: smolvm's docs state virtiofs DAX is off on arm64 hosts including Apple silicon) |

The command (the same protocol as make eval, with explicit paths and rows):

```sh
TMPDIR=/workspace/eval-tmp target/release/nodusfs-eval --full \
  --out bench/results/smolvm-lane.json \
  --report-out bench/results/smolvm-lane-report.md \
  --dir-baseline smolvm-disk=/workspace/eval-disk \
  --dir-baseline smolvm-host-mount=/mnt/host
```

All five eval gates passed before the timing battery. Wall time 85.8 s. The
subject store and work root lived in TMPDIR on the same vda ext4, the analogue
of the root-volume subject placement in the macOS campaigns. The built-in
row-name caveats from docs/linux-lane.md carry over: the apfs-id row is the
smolvm disk here, and the built-in tmpfs row measures TMPDIR (the disk), not
tmpfs, with its Boot and CtxReads cells invalid for the harness reason given
in the linux-lane notes.

## What was and was not comparable

Measured as suite rows: the two seams above across the full mounted-FS
workload set (boot, materialize, context reads, small writes, appends,
growing appends, dedup bytes, large sequential write/read, teardown).

Not comparable, stated rather than faked:

- Whole-machine branch (smolvm's signature op: checkpoint + copy-on-write
  child of RAM and disk). The suite's workloads are per-file; a whole-machine
  fork has no per-file equivalent, so it is a context row, not a battery row.
  Measured directly, labeled measured: 10 branches of this machine (idle
  guest, about 710 MB disk footprint: 89.1 MB repo plus 622 MB /storage
  including the overlay upper), host-side wall time of
  `smolvm machine branch --from nodusfs-lane --name child-N`:
  p50 271.5 ms, min 203 ms, max 356 ms. Each child was booted and verified
  live (exec uname in the child) and deleted after timing.
- Staged mounts (`-v HOST:GUEST:staged`): a copy-to-disk flow whose steady
  state is the machine's own disk, already covered by the smolvm-disk row;
  not measured separately.
- S3/R2/MinIO bucket mounts: require bucket credentials; the zero-paid-spend
  rule and the no-cloud-credentials rule keep this lane local. Not measured.
- The Smolfile: a machine declaration file (image, resources, ports, mounts),
  not a filesystem layer; nothing in the suite maps to it, nothing measured.

## Headline ratios (baseline median / NodusFS median; above 1 favors NodusFS)

| workload | smolvm-disk | smolvm-host-mount |
|---|---|---|
| W_BOOT | 3.77 | 4.00 |
| W_MATERIALIZE | 0.96 | 38.0 |
| W_CTX_READS | 2.10 | 2.30 |
| W_SMALL_WRITES | 0.07 | 3.59 |
| W_APPENDS | 0.086 | 4.94 |
| W_APPENDS_GROWING | 0.054 | 1.28 |
| W_LARGE_SEQ_WRITE | 0.031 | 0.107 |
| W_LARGE_SEQ_READ | 0.97 | 1.51 |
| W_TEARDOWN | 0.018 | 0.85 |
| W_DEDUP (bytes) | 0.13 | 0.131 |

Shape, in plain terms: the raw machine disk beats NodusFS on raw per-op small
writes and large sequential throughput, like every general filesystem in this
suite; NodusFS wins session-open-shaped boot, context reads, and especially
the virtiofs host-mount seam, where the buffered mount pays per-op host
round trips (materialize 38x in NodusFS's favor).

## Ambient load

Host loadavg before the in-guest campaign: 1.79 1.86 2.22; after: 3.69 2.46
2.41 (same background services as the linux-lane notes list; the colima VM
stayed stopped). Guest loadavg before: 0.01; after: 3.56 0.97 0.33. Per-pair
ambient arrays are in the JSON.

## Competitor-bench status (noted, not chased)

BinBin's promised comprehensive smolvm-vs-JuiceFS-vs-Archil bench was not
found published as of Dec 29. Their own public smolbench repo exists (cold
start, exec roundtrip, dd IO, network across host/CLI/API paths); we measure
with our own harness and do not compare against their numbers.

Archil: a cloud FUSE filesystem needing an account on their service; blocked
on the person's signup. If credentials are provided, it mounts the same way
JuiceFS did in the colima lane (FUSE with /dev/fuse in a VM) and joins this
lane as another --dir-baseline row. No row was invented for it.
