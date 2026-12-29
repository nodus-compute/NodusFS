# Linux lane: how the ext4, overlayfs, and JuiceFS rows were measured

Machine: the Factory Mac mini (Apple M5 Pro, Mac17,16, 24 GB RAM, macOS 27.2
26B123). The MacBook Pro stays the device of record; every row in the two JSON
files from this lane is a Mac mini row and is never mixed into a MacBook Pro
table. Standing rule (Dec 29): the only allowed machines for NodusFS work are
the MacBook Pro and this mini, so the Linux lane lives here, not in a cloud VM.

## The Linux environment

Installed locally per the lane brief (Homebrew, no sudo, no paid spend):

- colima 0.10.3 (Lima VM on macOS Virtualization.Framework)
- `colima start --cpu 4 --memory 8 --disk 50`
- guest: Ubuntu 24.04.4 LTS, kernel 6.8.0-117-generic, aarch64, 4 vCPU,
  7.7 GiB RAM, root filesystem /dev/vda1 ext4 (18.3G)
- Docker daemon 29.5.2 runs inside the VM (overlayfs driver); the pre-existing
  host Docker CLI 29.9.3 talks to it through the colima context
- guest Rust: rustc 1.101.0 stable; the eval binary builds in ~11 s
- one campaign at a time was kept: the VM campaign ran alone, then the macOS
  mini campaign ran after it finished

The harness ran directly inside the VM, not inside a container, so every
mount seam below is a real guest-kernel mount and the subject store sits on
the VM's ordinary root filesystem, the same placement the macOS campaigns use
(subject on the device's root volume).

## The mount seams

| row id | what it is |
|---|---|
| ext4 | a dedicated 8 GiB ext4 image, loop-mounted at /mnt/ext4 (/dev/loop0) |
| overlayfs | a real overlayfs mount at /mnt/overlay: lowerdir /var/ovl/lower, upperdir /var/ovl/upper, workdir /var/ovl/work, all on the VM root ext4 |
| juicefs | JuiceFS 1.4.2 mounted at /mnt/juicefs as fuse.juicefs; metadata sqlite3:///var/jfsmeta/jfs.db, object storage file:///var/jfsdata; zero paid spend |

FUSE inside the VM: the guest kernel has /dev/fuse (mode 0666), so JuiceFS
mounts for real inside the guest. The macOS host has no FUSE at all (no
/dev/fuse, no macFUSE), and the JuiceFS mount is not visible to the macOS
host; the JuiceFS rows are VM-scoped measurements and say so. The same mounts
were created with commands captured in scripts/linux-lane-setup.sh.

## The command

The Makefile's `eval` target pins its own `--out`; the lane runs the same
protocol through the same binary with explicit paths and the three
`--dir-baseline` rows:

```sh
cargo build --release --bin nodusfs-eval
target/release/nodusfs-eval --full \
  --out bench/results/linux-lane.json \
  --report-out bench/results/linux-lane-report.md \
  --dir-baseline ext4=/mnt/ext4 \
  --dir-baseline overlayfs=/mnt/overlay \
  --dir-baseline juicefs=/mnt/juicefs
```

All five eval gates (E1 to E5) passed before the timing battery. Full scale,
5 alternating same-window pairs per row, one untimed warmup per side per
workload, pair-scoped content seeds. Wall time 161.2 s inside the VM.

TMPDIR was left unset, so the eval work root (fixtures, subject store, git
controls) lived in /tmp on the VM's root ext4. On Linux the suite's built-in
tmpfs backend also derives its directory from TMPDIR, which is the reason the
tmpfs caveat below exists.

## Ambient load (recorded, not controlled away)

- host (mac mini) loadavg before the VM campaign: 1.86 2.16 2.24 of 15 cores;
  after: 2.89 2.79 2.71. Ambient host services: the VoxelLibre QEMU VM
  (2 vCPU), a 0.6B llama-server (4 threads), the factory-engine sidecar, a
  vite dev console. These were running before and after; the campaign did not
  start or stop any of them.
- VM loadavg before the campaign: 0.01 0.02 0.00; after: 1.69 0.77 0.29.
- macOS mini campaign (run after the VM campaign finished, same one-at-a-time
  rule): host loadavg before 2.49 2.63 2.66; after 3.02 2.90 2.77. Wall time
  147.2 s, all five gates passed. Its JSON records worktree_dirty true
  because the campaign's own output files were present untracked at run
  time; the measured binary and notes are from commit 9cdfe85.
- The suite records load averages, swap, and its own RSS next to every pair
  (`ambient` arrays in the JSON); `ambient_start` carries the run's opening
  snapshot. All timing rows are labeled measured.

## Row-name caveats on the Linux lane (read before comparing to macOS tables)

1. The built-in row with id `apfs` is titled "APFS: the device's root volume".
   On this lane the device is the VM and its root volume is ext4, so the
   `apfs` id is the VM root-volume row. Its numbers track the `ext4` row
   closely (same disk), which is the expected internal consistency check.
2. The built-in row with id `tmpfs` on Linux measures `std::env::temp_dir()`,
   which here is /tmp on the VM's root ext4. It is NOT a tmpfs row on this
   lane. The real RAM-disk tmpfs cross-check rows for macOS live in
   bench/results/mac-mini-macos.json (hdiutil ram:// on the mini host), kept
   machine-scoped from the MacBook Pro's published tmpfs rows.

## Harness defect found (not fixed in this branch; needs a change request)

The built-in tmpfs backend prepares its fixture at `<mount>/prepared-tree`
but its Boot and CtxReads cells read `<mount>/work/prepared-tree`, a path
that is never created. Those two baseline cells therefore time failed
syscalls, not RAM-disk operations, on every platform:

- committed MacBook Pro receipts (bench/results/eval.json): tmpfs boot
  baseline median 3.63 us vs apfs 18.79 us; context reads 0.46 us vs 8.21 us
- this lane (VM): tmpfs boot baseline median 3.15 us vs apfs/ext4 ~4.6 us;
  context reads 0.38 us vs 1.29 us

Every other tmpfs cell (writes, appends, growing appends, dedup bytes,
materialize, large sequential write/read, teardown) is self-contained and
real. The Mac mini macOS JSON carries the same defect in the same two cells.
The fix is one line in the tmpfs backend's run path, but this branch is
results-and-notes only by scope, so the fix is left for a change request on
PR nodus-compute/NodusFS#2.

## What the campaign closes and what it does not

- ext4: measured, all mounted-FS workloads (boot, materialize, context reads,
  small writes, appends, growing appends, dedup bytes, large sequential
  write/read, teardown).
- overlayfs: measured, same workloads.
- JuiceFS: measured, same workloads, on a real in-VM FUSE mount.
- tmpfs on macOS: measured on this mini as a separate host campaign
  (mac-mini-macos.json); machine-scoped; the boot and context-read tmpfs
  cells are invalid for the reason above and say so in this note rather than
  in invented numbers.
- Still honest gaps: none among the three named rows. Cloud Linux lanes
  remain disallowed by the Dec 29 person rule, and nothing in this lane
  needed one.
