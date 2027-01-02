<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/nodus-fs-banner-dark.svg">
  <source media="(prefers-color-scheme: light)" srcset="docs/assets/nodus-fs-banner-light.svg">
  <img src="docs/assets/nodus-fs-banner-light.svg" alt="NodusFS, by Nodus Compute">
</picture>

**A filesystem for agent swarms.** Cheap, instant, disposable copy-on-write
views over shared, immutable, content-addressed layers.

> **Status:** prototype. The v0 interface is frozen. Original code, Apache-2.0.

[Why](#why) · [How it works](#how-it-works) · [Results](#results) · [Swarms](#swarms) ·
[Quickstart](#quickstart) · [CLI](#posix-trees-and-the-network-service) ·
[Docs](#docs) · [Contributing](#contributing)

## Why

Every agent session today materializes a real checkout: `git worktree add` or
clone, install, build. That costs seconds to minutes of boot, hundreds of MB of
`node_modules`, and about 1.5 GB of `target` per checkout that builds. Sessions
are discarded constantly, leaving disk garbage and duplicated caches behind.

Agent workloads want cheap instant views over shared immutable content: RAM-hot,
discardable by dropping a reference, with every operation receipted.

## How it works

| Piece | What it does |
|---|---|
| **COW sessions** | A base layer plus an in-RAM overlay. Writes touch only the overlay. Dropping the handle is teardown. |
| **Immutable layers** | A manifest of path to chunk list, identified by its hash. Sessions on the same base share it. |
| **RAM-first tiering** | An LRU over chunks with a byte budget (`NODUSFS_RAM_BUDGET_BYTES`, default 256 MiB). Eviction never loses data. |
| **Content-addressed dedup** | 64 KiB chunks keyed by SHA-256, zstd-compressed into packed segments. |
| **Provenance journal** | Append-only JSONL, one record per session operation. Replay rebuilds a session's overlay. |
| **Swarm bus** | Sessions publish commits to shared namespaces, so the work is auditable from the filesystem. |

Consumers code against two traits, `AgentFs` and `AgentView`. `nodusfsd` serves
them over a Unix socket as line-delimited JSON, with a thin Rust client.

## Results

Measured on a MacBook Pro (Apple M5, 10 cores, 16 GB).

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/hero-boot-vs-materialization-dark.svg">
  <img src="docs/assets/hero-boot-vs-materialization.svg" alt="Session boot against checkout-equivalent materialization, log scale. NodusFS is the blue point in the fast corner; measured baselines are gray. VM lanes on a Mac mini are labeled per machine.">
</picture>

| Workload | NodusFS compared with the baseline |
|---|---|
| Open a session | 3.47x faster than tmpfs, 10,883x faster than `git worktree add` |
| Materialize a checkout | 1.65x faster than `cp -c` |
| Context read, p50 | 460 ns: 13.5x faster than tmpfs, 18.5x faster than APFS |
| 8 sessions, 90% shared | 7.62x fewer bytes than 8 independent APFS trees |
| Swarm bus roundtrip, p50 | **Slower:** 6.72 ms against 36 µs for a raw socket echo (the bus is durable and journaled) |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/speedup-ratio-strip-dark.svg">
  <img src="docs/assets/speedup-ratio-strip.svg" alt="Eleven workload ratios against the best measured baseline. Losses plot left of parity in gray.">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/context-read-latency-dark.svg">
  <img src="docs/assets/context-read-latency.svg" alt="Context read p50 latency, log scale. NodusFS against ext4, overlayfs, tmpfs, APFS and JuiceFS.">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/dedup-bytes-dark.svg">
  <img src="docs/assets/dedup-bytes.svg" alt="Bytes on disk for 8 sessions: the deduplicated store against 8 independent trees.">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/publish-scaling-dark.svg">
  <img src="docs/assets/publish-scaling.svg" alt="Aggregate publish throughput against number of writers, before and after the publish-path change.">
</picture>

Seven of eleven measured ratios favor NodusFS. The four losses stay visible:
growing-file ingest, small writes, the journal-overhead control, and teardown.
Every number, method, and later pass is in [docs/performance.md](docs/performance.md).

## Swarms

On Linux, many agents can work on one tree at once, each in its own kernel
overlayfs over a shared copy, and merge their changes back without overwriting
each other. Two agents can edit different lines of the same file.

### Run agents

Install a released binary (Linux and macOS, x86-64 and ARM):

```sh
curl -fsSL https://github.com/nodus-compute/NodusFS/releases/latest/download/install.sh | sh
```

or build it: `cargo install --git https://github.com/nodus-compute/NodusFS --bin nodusfs`.

Then run each agent through `nodusfs run`, from inside your repository:

```sh

cd ~/code/app
nodusfs run -- claude -p "fix the login bug" --permission-mode acceptEdits &
nodusfs run -- claude -p "add rate limiting" --permission-mode acceptEdits &
wait
git diff
```

`claude -p` refuses to edit files unless told it may; to let it run commands too,
add `--allowedTools`, for example `--allowedTools "Bash(cargo test *)"`.

For several tasks at once, put one on each line of a file and use `swarm`:

```sh
cat > tasks.txt <<'END'
fix the login bug
add rate limiting to the API
write docs for the config file
END
nodusfs swarm --jobs 3 tasks.txt -- claude -p --permission-mode acceptEdits
```

Each task is added as the command's last argument, or replaces `{}` in it (use
`{}` if an option such as `--allowedTools` would swallow a trailing argument).
Each run has its own log, and a summary says what merged, conflicted or failed.
A run that conflicts is run again on the updated repository, up to twice
(`--retry N`; `nodusfs run` does not retry unless asked). Reruns take turns, so
they do not conflict with each other. A rerun finds the branch holding the
earlier attempt in `NODUSFS_PREVIOUS`.

Give `swarm` (or `run`) your tests with `--check`, and broken work stays out:

```sh
nodusfs swarm --check "cargo test" tasks.txt -- claude -p --permission-mode acceptEdits
```

Before a run's changes are merged, they are merged into a scratch copy of the
repository and the command is run there. If it fails, nothing is merged and the
task is run again with the end of the output added to it. This catches changes
that each work alone and break together. Checks run one at a time. On macOS the
scratch copy is at another path, so a check that loads your code by absolute path
(an editable install, say) tests the real repository instead.

Any command works in place of `claude`. Each one gets its own copy-on-write view
of the repository. When it succeeds, what it changed arrives in your working
tree, uncommitted:

- **Nothing is overwritten.** Each file is merged three ways: what the agent
  started from, what it wrote, and what your repository holds now. Edits you or
  another agent made meanwhile are kept. Changes to different lines of one file
  merge, as in git.
- **Two additions at the same spot are both kept.** Agents often add tests,
  functions or entries at the end of the same file, which git calls a conflict.
  NodusFS keeps both blocks, the one merged first on top, and names the file in
  its message. Both can carry the same line, such as an import, so run your
  tests. This never applies when an existing line was changed or removed, or to
  JSON and lock files. `--strict` turns it off.
- **All or nothing.** If one file conflicts, or the command fails, none of that
  run is merged. Its changes are kept on a `nodusfs/<id>-changes` branch, and
  the message gives the command to merge them yourself:
  `git cherry-pick --no-commit <branch>`, then resolve conflicts as usual (first
  commit what is uncommitted in those files, including what other agents merged). If writing fails partway, what
  was written is put back.
- **Commits survive.** Commits the agent made, on any branch or in a submodule,
  are fetched into `nodusfs/<id>/...` branches.
- **Ignored files stay behind.** Build outputs and installed packages that git
  ignores are visible to the agent but not copied back.

| | Linux (5.11+) | macOS |
|---|---|---|
| Root | not needed | not needed |
| The view | overlayfs, at your repository's own path | APFS clone, in a separate directory |
| Agent writes to the repository by absolute path | stays in the view | refused (`sandbox-exec`) |

This is not a sandbox: the agent runs as you and can touch anything else you
can. On macOS, a program that starts its own `sandbox-exec` sandbox cannot do so
inside this one: pass `--allow-repo-writes`, which drops the protection.
`ps` and `top`, which a sandbox may not start, run outside it.

On Ubuntu 23.10 and later, allow NodusFS to create user namespaces, once:

```sh
sudo install -m755 ~/.local/bin/nodusfs /usr/local/bin/nodusfs  # or ~/.cargo/bin/nodusfs
sudo install -m644 packaging/apparmor.d/nodusfs /etc/apparmor.d/nodusfs
sudo apparmor_parser -r /etc/apparmor.d/nodusfs
```

What a run adds around the command, measured on GitHub-hosted runners with
`tests/run_overhead.sh`:

| Repository | Linux, first run | Linux, later runs | macOS |
|---|---|---|---|
| 2,000 files, 8 MB | 0.4 s | 0.1–0.2 s | 0.2–0.4 s |
| 20,000 files, 79 MB | 4 s | 0.4–0.6 s | 2–4 s |

On macOS the cost is cloning and scanning the tree, every run. The runners are
small virtual machines; a recent Mac should do better, but that has not been
measured.

Working state lives under `~/.local/state/nodusfs` (`--store` moves it), and can
be deleted whenever no run is active, unless it holds saved work you want. Ignored files are part of each view, so a
very large build directory slows every run. In a linked git worktree, the
agent's git commands act on the real repository. Run from the outer repository,
not from inside a submodule. Sockets, FIFOs and names that are not UTF-8 are not
copied into or out of a view.

### The steps on their own

As root, `fork` and `join` separately, which keeps the mounts visible to every process:

```sh
nodusfs seal STORE SRC_DIR                                  # prints the layer id
nodusfs fork --store STORE --ns main --layer LAYER a1 a2    # agents work in a1/merged, a2/merged
nodusfs join --store STORE a1 a2                            # merges their changes as one generation
nodusfs fork --store STORE --ns main b1                     # the next generation sees them
nodusfs publish --store STORE                               # turns joined generations into a layer
```

`join` merges a text file that two agents changed, line by line, as git does.
Where their changes overlap (or for binary files, or a delete against an edit) it
exits 3 and leaves the later fork mounted. Run it after the agent has stopped. `nodusfs drop`
discards a fork. `serve` and `mount` hold the store, so `fork` waits for them.

`join` costs what changed, not what the tree holds: it writes the merged changes
as one more overlay layer and checks them against the generations made since each
fork. The content-addressed layer is built by `publish` (`serve` and `mount` run
it first), which does read the whole tree. Publish before you `materialize` a
namespace's head, and now and then in long runs: unpublished generations stay on
disk until you do.

**Security:** `fork`, `join` and `drop` can run as root, and read directories that
agents wrote. `run` as an ordinary user keeps the agent's own permissions; it is
not a sandbox. This code has an integration test but no independent security review. Keep the
store and the directories that hold forks writable by root only, and do not rely
on it as the only boundary around a hostile agent.

### Merging real commits

We replayed real commits as 16 agents working from the same starting tree, one
commit each, over 12 windows of history:

| Repository | Agents | Share a file with an earlier agent | Conflicts left |
|---|---|---|---|
| ripgrep | 192 | 86 (45%) | 0 |
| Flask | 192 | 56 (29%) | 0 |

Merging by whole file, most of those shared files would have been conflicts. The
172 line merges gave the same bytes as `git merge-file`. Read the zero as a best
case: only commits that apply to the starting tree on their own were used, and
agents that cannot see each other will overlap more. A clean line merge can also
still be wrong code, as with git, so run your tests after joining.
[replay.py](bench/swarm/replay.py) reproduces this.

### What we measured

Total seconds to fork N agents, let each read, edit, add and delete files, merge
everything, drop the forks and fork the next generation. Lower is better.

| Tree, agents | NodusFS | overlayfs, tuned script | overlayfs, simple script | btrfs | ZFS | XFS reflink | `cp -a` | git worktree |
|---|---|---|---|---|---|---|---|---|
| 4,000 files, 1 | 0.15 | 0.14 | 0.22 | 0.40 | 0.93 | 1.50 | 1.79 | 3.43 |
| 4,000 files, 16 | 0.67 | 0.74 | 0.81 | 2.72 | 11.20 | 16.09 | 10.66 | 34.99 |
| 4,000 files, 64 | 2.60 | 2.87 | 2.94 | 10.26 | 44.69 | 66.82 | 40.27 | 131.28 |
| 40,000 files, 16 | 0.74 | 0.81 | 1.98 | 14.09 | 36.09 | | | |
| 200,000 files, 16 | 0.58 | 0.62 | | | | | | |

Time to merge 16 agents, by tree size:

| Files in the tree | NodusFS | overlayfs, tuned script |
|---|---|---|
| 4,000 | 0.085 | 0.103 |
| 40,000 | 0.096 | 0.105 |
| 200,000 | 0.088 | 0.087 |

Over 30 generations in a row (4,000 and 40,000 files gave the same figures), the
median `join` took 0.12 s against the script's 0.10 s, and the slowest 0.40 s
against 0.12 s. The slow ones are every 14th generation, when `join` links the
stacked layers into one.

Network filesystems, 4,000 files, 16 agents, with client and server on one
machine: NodusFS 0.32 s, JuiceFS clone 367 s, NFS `cp -a` 303 s.

### Findings

- **Much faster than copy and snapshot workflows.** Against btrfs, ZFS, XFS
  reflink, `cp -a`, git worktrees, NFS and JuiceFS, the gap is several times to
  several hundred times.
- **On par with a hand-tuned overlayfs script**, which moves each agent's files
  into a new overlay layer. In most rows they are within 10% of each other.
- **What NodusFS adds over that script:** changes to one file are merged or
  reported instead of silently overwritten, long chains of generations keep working, and the result
  can be published as a content-addressed layer to deduplicate, garbage collect
  or serve over the network.
- **Reads and writes are the kernel's.** NodusFS runs on overlayfs, so it cannot
  be faster than overlayfs while agents work.

### How to read these numbers

- One GitHub-hosted runner, loop devices with direct I/O, caches dropped before
  the work phase. Medians of three runs; the 200,000-file and network figures are
  a single run.
- The totals do not include `publish`, which the other tools have no equivalent
  of. It has not been timed on its own.
- Only NodusFS detects conflicts. For the other tools the benchmark script does
  the merge, and a better script would improve their totals too.
- Not measured: cluster filesystems (Ceph, Lustre, BeeGFS), cloud filesystems,
  and anything across real machines.

Reproduce with [bench.py](bench/swarm/bench.py) and the
[Swarm benchmark workflow](.github/workflows/swarm-bench.yml). If you can make a
baseline faster, please send a pull request.

## Quickstart

```sh
git clone https://github.com/nodus-compute/NodusFS
cd NodusFS
make verify   # clippy + build
make bench    # quick head-to-head, writes bench/results/nodusfs.json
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

## Evaluation suite

`make eval` runs the full campaign and `make eval-smoke` a short labeled smoke.
Five correctness and durability checks gate the timing rows. Protocol, workloads
and schema: [docs/eval.md](docs/eval.md).

To add a mounted filesystem as a baseline, no code is needed:
`nodusfs-eval --dir-baseline ext4=/mnt/ext4`. Filesystem-native rows need one
`Backend` impl in `src/bin/nodusfs-eval/registry.rs` and one registry line.

## POSIX trees and the network service

For sandbox snapshots and CI dependency caches, NodusFS stores ordinary directory trees and serves them over HTTP:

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

`nodusfs-gc` is a separate tool for chunks left by discarded sessions. It only
reports unless you pass `--reap`; see [docs/performance.md](docs/performance.md).

## Limits

- Not a general-purpose filesystem: APFS keeps the full POSIX surface.
- Single host only: no cross-device dedup, no replication.
- Fixed-boundary chunking dedups worse than content-defined chunking when edits shift data.
- The RAM tier costs real memory.
- No macOS mount. macOS uses the library or the Unix-socket service; the FUSE mount is Linux only.
- ZFS and btrfs are measured for the swarm workload only. Archil is not measured.

## Roadmap

- `SwarmView` implementation of the v1 swarm design.
- Content-defined chunking, with its own benchmark.
- Publishing whose cost depends on what changed, not on the size of the tree.
- An independent security review of the swarm commands.
- A crates.io release.

## Docs

| Document | Contents |
|---|---|
| [docs/nodusfs.md](docs/nodusfs.md) | Design: architecture, v0 interface, on-disk formats, tiering, swarm |
| [docs/performance.md](docs/performance.md) | All measured results and optimization history |
| [docs/eval.md](docs/eval.md) | Evaluation suite protocol and schema |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Rules for pull requests |

## Contributing

Every pull request states **what changed, why, the result, and the proof**.
Read [CONTRIBUTING.md](CONTRIBUTING.md) first.

## CI

GitHub Actions runs `make verify` on Linux and macOS, clippy with the FUSE mount,
the three proofs, and a check that the charts match the benchmark JSON. To run the
same gate before each push, install the hook with `make hooks`. Benchmarks are not
run in CI: they need a quiet machine.

## License

Apache-2.0: the standard license for infrastructure, and the one that
includes the patent grant. Competing filesystems (JuiceFS, SeaweedFS) are
Apache-2.0. Full text: [LICENSE](LICENSE). Attribution: [NOTICE](NOTICE).
