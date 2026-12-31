#!/usr/bin/env python3
"""Swarm workload head to head: fork N agents from one tree, let each work, merge their changes, fork the next
generation. Every backend runs the same work and its merged result is checked. Needs root on Linux.

  sudo python3 bench/swarm/bench.py --bin target/release/nodusfs --out swarm.json
"""
import argparse, ctypes, json, os, random, shutil, statistics, subprocess, time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path("/mnt/swarm")
FILES, DIRS, READS, EDITS, ADDS, DELETES = 4000, 100, 400, 20, 5, 2
PHASES = ["fork", "work", "join", "refork", "drop"]
TIE = 1.10  # within 10% on a shared runner is not a result either way
libc = ctypes.CDLL(None, use_errno=True)


def overlay_mount(options, on):
    if libc.mount(b"overlay", bytes(on), b"overlay", 0, options.encode()):
        raise OSError(ctypes.get_errno(), f"mount {on}")


def overlay_unmount(on):
    if libc.umount2(bytes(on), 0):
        raise OSError(ctypes.get_errno(), f"umount {on}")


def sh(*cmd, cwd=None, ok=(0,)):
    r = subprocess.run([str(c) for c in cmd], cwd=cwd, capture_output=True, text=True)
    if r.returncode not in ok:
        raise RuntimeError(f"{cmd}: {r.stderr[-2000:]}")
    return r.stdout


def rel(i):
    return f"d{i % DIRS:03}/f{i:05}.txt"


def make_tree(dest):
    rng = random.Random(1)
    words = [f"w{rng.randrange(10**6)}" for _ in range(4000)]
    for d in range(DIRS):
        (dest / f"d{d:03}").mkdir(parents=True, exist_ok=True)
    for i in range(FILES):
        size = rng.randrange(1000, 40000)
        (dest / rel(i)).write_text(" ".join(rng.choices(words, k=size // 7))[:size])


def plan(agent, gen):
    """Disjoint edits and deletes per agent, so a correct merge has no conflicts."""
    own = EDITS + DELETES
    start = agent * own
    edits = [rel(i) for i in range(start, start + EDITS)]
    deletes = [rel(i) for i in range(start + EDITS, start + own)]
    adds = [f"d{(agent + j) % DIRS:03}/new-{gen}-{agent}-{j}.txt" for j in range(ADDS)]
    return edits, adds, deletes


def work(view, agent, gen):
    rng = random.Random(agent)
    edits, adds, deletes = plan(agent, gen)
    # The hot set every agent reads: the shared context a swarm has in common (none of it is edited).
    for i in rng.sample(range(FILES // 2, FILES), READS):
        (view / rel(i)).read_bytes()
    for p in edits + adds:
        (view / p).write_text(f"agent {agent} generation {gen}\n" * 50)
    for p in deletes:
        (view / p).unlink()


def check(view, agents):
    for a in range(agents):
        edits, adds, deletes = plan(a, 0)
        for p in edits + adds:
            assert (view / p).read_text().startswith(f"agent {a} generation 0"), p
        for p in deletes:
            assert not (view / p).exists(), p


def changed(agent_dir, base, stamp):
    """What a tool without change tracking has to do: walk both trees."""
    seen, writes = set(), []
    for d, dirs, files in os.walk(agent_dir):
        dirs[:] = [x for x in dirs if x != ".git"]
        for f in files:
            if f == ".git":
                continue
            p = os.path.join(d, f)
            r = os.path.relpath(p, agent_dir)
            seen.add(r)
            if os.stat(p).st_mtime_ns > stamp:
                writes.append(r)
    deletes = []
    for d, _, files in os.walk(base):
        for f in files:
            r = os.path.relpath(os.path.join(d, f), base)
            if r not in seen:
                deletes.append(r)
    return writes, deletes


def apply(src, dst, writes, deletes):
    for r in writes:
        t = dst / r
        t.parent.mkdir(parents=True, exist_ok=True)
        if t.exists():
            t.unlink()  # never write through a hard link
        shutil.copyfile(src / r, t)
    for r in deletes:
        (dst / r).unlink(missing_ok=True)


class Backend:
    fs = "ext4"

    def __init__(self, src):
        self.home = ROOT / self.fs / self.name
        shutil.rmtree(self.home, ignore_errors=True)
        self.home.mkdir(parents=True)
        self.gen = 0
        self.stamp = 0
        self.prepare(src)

    def agents(self, n):
        return [self.home / f"g{self.gen}-a{i}" for i in range(n)]

    def view(self, d):
        return d

    def mark(self):
        time.sleep(0.02)
        self.stamp = time.time_ns()
        time.sleep(0.02)


class Copy(Backend):
    name, flags = "ext4 cp -a", ["-a"]

    def prepare(self, src):
        self.base = self.home / "base0"
        sh("cp", "-a", src, self.base)

    def clone(self, a, b):
        sh("cp", *self.flags, a, b)

    def fork(self, n):
        for d in self.agents(n):
            self.clone(self.base, d)
        self.mark()

    def join(self, dirs):
        nxt = self.home / f"base{self.gen + 1}"
        self.clone(self.base, nxt)
        for d in dirs:
            apply(d, nxt, *changed(d, self.base, self.stamp))
        sh("sync", "-f", nxt)
        self.base = nxt
        self.gen += 1

    def drop(self, dirs):
        for d in dirs:
            shutil.rmtree(d)


class Reflink(Copy):
    fs, name, flags = "xfs", "xfs reflink", ["-a", "--reflink=always"]


class Btrfs(Copy):
    fs, name = "btrfs", "btrfs snapshot"

    def prepare(self, src):
        self.base = self.home / "base0"
        sh("btrfs", "subvolume", "create", self.base)
        sh("cp", "-a", f"{src}/.", self.base)

    def clone(self, a, b):
        sh("btrfs", "subvolume", "snapshot", a, b)

    def drop(self, dirs):
        for d in dirs:
            sh("btrfs", "subvolume", "delete", d)


class Zfs(Backend):
    fs, name = "zfs", "zfs clone"

    def prepare(self, src):
        sh("zfs", "destroy", "-R", "swarmpool/base", ok=(0, 1))
        sh("zfs", "create", "swarmpool/base")
        self.base = ROOT / "zfs" / "base"
        sh("cp", "-a", f"{src}/.", self.base)
        sh("zfs", "snapshot", "swarmpool/base@g0")

    def agents(self, n):
        return [ROOT / "zfs" / f"g{self.gen}a{i}" for i in range(n)]

    def fork(self, n):
        for d in self.agents(n):
            sh("zfs", "clone", f"swarmpool/base@g{self.gen}", f"swarmpool/{d.name}")

    def join(self, dirs):
        for d in dirs:
            writes, deletes = [], []
            for line in sh("zfs", "diff", "-FH", f"swarmpool/base@g{self.gen}", f"swarmpool/{d.name}").splitlines():
                op, kind, path = line.split("\t")[:3]
                if kind == "F":
                    (deletes if op == "-" else writes).append(os.path.relpath(path, d))
            apply(d, self.base, writes, deletes)
        self.gen += 1
        sh("zfs", "snapshot", f"swarmpool/base@g{self.gen}")
        sh("zpool", "sync", "swarmpool")

    def drop(self, dirs):
        for d in dirs:
            sh("zfs", "destroy", f"swarmpool/{d.name}")


def upper_changes(upper):
    writes, deletes = [], []
    for d, _, files in os.walk(upper):
        for f in files:
            p = os.path.join(d, f)
            r = os.path.relpath(p, upper)
            s = os.lstat(p)
            (deletes if (s.st_mode & 0o170000) == 0o020000 and s.st_rdev == 0 else writes).append(r)
    return writes, deletes


class Overlay(Backend):
    name = "overlayfs"

    def prepare(self, src):
        self.base = self.home / "base0"
        sh("cp", "-a", src, self.base)

    def view(self, d):
        return d / "merged"

    def fork(self, n):
        for d in self.agents(n):
            for s in ("upper", "work", "merged"):
                (d / s).mkdir(parents=True)
            overlay_mount(f"lowerdir={self.base},upperdir={d}/upper,workdir={d}/work", d / "merged")

    def join(self, dirs):
        nxt = self.home / f"base{self.gen + 1}"
        sh("cp", "-al", self.base, nxt)
        for d in dirs:
            apply(d / "upper", nxt, *upper_changes(d / "upper"))
        sh("sync", "-f", nxt)
        self.base = nxt
        self.gen += 1

    def drop(self, dirs):
        for d in dirs:
            overlay_unmount(d / "merged")
            shutil.rmtree(d)


class OverlayTuned(Overlay):
    """The strongest join a script can do on overlayfs: stack one delta layer and move the agents' files into it,
    copying nothing. No history, no conflict check."""
    name = "overlayfs tuned"

    def prepare(self, src):
        super().prepare(src)
        self.lowers = [self.base]

    def fork(self, n):
        for d in self.agents(n):
            for s in ("upper", "work", "merged"):
                (d / s).mkdir(parents=True)
            lower = ":".join(map(str, self.lowers))
            overlay_mount(f"lowerdir={lower},upperdir={d}/upper,workdir={d}/work", d / "merged")

    def join(self, dirs):
        delta = self.home / f"delta{self.gen + 1}"
        delta.mkdir()

        def move(d):
            upper = d / "upper"
            for at, _, files in os.walk(upper):
                to = delta / os.path.relpath(at, upper)
                to.mkdir(parents=True, exist_ok=True)
                for f in files:  # a whiteout is moved like any other file
                    os.rename(os.path.join(at, f), to / f)

        with ThreadPoolExecutor(len(dirs)) as pool:
            list(pool.map(move, dirs))
        sh("sync", "-f", delta)
        self.lowers.insert(0, delta)
        self.gen += 1


class Nfs(Copy):
    fs, name = "nfs", "NFS cp -a"


class Juice(Copy):
    fs, name = "jfs", "JuiceFS clone"

    def prepare(self, src):
        self.base = self.home / "base0"
        sh("cp", "-a", src, self.base)

    def clone(self, a, b):
        sh("juicefs", "clone", "-p", a, b)

    def drop(self, dirs):
        for d in dirs:
            sh("juicefs", "rmr", d)


class Git(Backend):
    name = "git worktree"

    def git(self, *a, cwd=None):
        return sh("git", "-c", "user.name=b", "-c", "user.email=b@b", "-c", "core.fsync=committed", *a,
                  cwd=cwd or self.repo)

    def prepare(self, src):
        self.repo = self.home / "repo"
        sh("cp", "-a", src, self.repo)
        sh("git", "init", "-q", "-b", "main", cwd=self.repo)
        self.git("add", "-A")
        self.git("commit", "-qm", "base")

    def fork(self, n):
        for d in self.agents(n):
            self.git("worktree", "add", "-q", "-b", d.name, d)

    def join(self, dirs):
        for d in dirs:
            self.git("add", "-A", cwd=d)
            self.git("commit", "-qm", d.name, cwd=d)
            self.git("merge", "-q", "--no-edit", d.name)
        self.gen += 1

    def drop(self, dirs):
        for d in dirs:
            self.git("worktree", "remove", "--force", d)
            self.git("branch", "-qD", d.name)


class Nodus(Backend):
    name = "NodusFS"
    binary = None

    def prepare(self, src):
        self.store = self.home / "store"
        layer = sh(self.binary, "seal", self.store, src).strip()
        warm = self.home / "warm"
        sh(self.binary, "fork", "--store", self.store, "--ns", "main", "--layer", layer, warm)
        sh(self.binary, "drop", "--store", self.store, warm)

    def view(self, d):
        return d / "merged"

    def fork(self, n):
        sh(self.binary, "fork", "--store", self.store, "--ns", "main", *self.agents(n))

    def join(self, dirs):
        sh(self.binary, "join", "--store", self.store, *dirs)  # publishes durably and discards each fork
        self.gen += 1

    def drop(self, dirs):
        left = [d for d in dirs if d.exists()]
        if left:
            sh(self.binary, "drop", "--store", self.store, *left)


BACKENDS = [Nodus, Overlay, OverlayTuned, Btrfs, Zfs, Reflink, Copy, Git, Juice, Nfs]


def used(fs):
    os.sync()
    if fs == "zfs":
        return int(sh("zpool", "list", "-Hpo", "allocated", "swarmpool"))
    s = os.statvfs(ROOT / fs)
    return (s.f_blocks - s.f_bfree) * s.f_frsize


def cold():
    os.sync()  # twice: the first pass can leave the loop images dirty underneath
    os.sync()
    Path("/proc/sys/vm/drop_caches").write_text("3")


def timed(f, *a):
    t = time.monotonic()
    f(*a)
    return time.monotonic() - t


def run(cls, src, n):
    b = cls(src)
    before = used({"nfs": "nfs-export", "jfs": "jfs-data"}.get(b.fs, b.fs))
    t = {"fork": timed(b.fork, n)}
    dirs = b.agents(n)
    if b.fs == "zfs":  # its cache ignores drop_caches
        sh("zpool", "export", "swarmpool")
        sh("zpool", "import", "-d", zfs_device, "swarmpool")
    cold()  # after the fork, so copying backends do not start with every copy cached
    with ThreadPoolExecutor(n) as pool:
        t["work"] = timed(lambda: list(pool.map(lambda i: work(b.view(dirs[i]), i, 0), range(n))))
    disk = used({"nfs": "nfs-export", "jfs": "jfs-data"}.get(b.fs, b.fs)) - before
    t["join"] = timed(b.join, dirs)
    old = [d for d in dirs if d.exists()]  # the finished generation makes way for the next
    t["drop"] = timed(b.drop, old) if old else 0.0
    t["refork"] = timed(b.fork, n)
    nxt = b.agents(n)
    check(b.view(nxt[0]), n)
    check(b.view(nxt[-1]), n)
    b.drop(nxt)
    return t, disk


zfs_device = ""


def loop(name):
    img = Path(f"/mnt/swarm-{name}.img")
    sh("truncate", "-s", "16G", img)
    return sh("losetup", "--find", "--show", "--direct-io=on", img).strip()


def setup(names):
    global zfs_device
    for fs, make in (("ext4", ["mkfs.ext4", "-qF"]), ("xfs", ["mkfs.xfs", "-qf", "-m", "reflink=1"]),
                     ("btrfs", ["mkfs.btrfs", "-qf"]), ("zfs", None)):
        (ROOT / fs).mkdir(parents=True, exist_ok=True)
        device = loop(fs)
        if make:
            sh(*make, device)
            sh("mount", device, ROOT / fs)
        else:
            sh("modprobe", "zfs")
            zfs_device = device
            sh("zpool", "create", "-f", "-m", ROOT / fs, "swarmpool", device)
    if "NFS cp -a" in names:  # an NFSv4.2 server over its own ext4 image, mounted over loopback
        export, mnt = ROOT / "nfs-export", ROOT / "nfs"
        for d in (export, mnt):
            d.mkdir(exist_ok=True)
        device = loop("nfs")
        sh("mkfs.ext4", "-qF", device)
        sh("mount", device, export)
        sh("exportfs", "-o", "rw,no_root_squash,no_subtree_check,fsid=1", f"127.0.0.1:{export}")
        sh("mount", "-t", "nfs4", f"127.0.0.1:{export}", mnt)
    if "JuiceFS clone" in names:  # SQLite metadata and local-disk objects: no network latency at all
        data, mnt = ROOT / "jfs-data", ROOT / "jfs"
        for d in (data, mnt):
            d.mkdir(exist_ok=True)
        device = loop("jfs")
        sh("mkfs.ext4", "-qF", device)
        sh("mount", device, data)
        meta = f"sqlite3://{data}/meta.db"
        sh("juicefs", "format", "--storage", "file", "--bucket", f"{data}/objects/", "--trash-days", "0", meta, "swarm")
        sh("juicefs", "mount", "-d", "--cache-dir", data / "cache", meta, mnt)


def report(results, agents):
    out = ["# Swarm benchmark", "",
           f"{FILES} files. Each agent reads {READS}, edits {EDITS}, adds {ADDS}, deletes {DELETES}. "
           "Median seconds; lower is better. Loop devices on one GitHub runner, so compare within this run only.", ""]
    losses, ties = [], []
    for n in agents:
        rows = results[str(n)]
        cols = PHASES + ["total", "disk MB"]
        out += [f"## {n} agents", "", "| backend | " + " | ".join(cols) + " |", "|---" * (len(cols) + 1) + "|"]
        for name, r in rows.items():
            out.append(f"| {name} | " + " | ".join(
                f"{r[c]:.1f}" if c == "disk MB" else f"{r[c]:.3f}" for c in cols) + " |")
        ours = rows.get("NodusFS")
        for c in cols:
            others = {k: v[c] for k, v in rows.items() if k != "NodusFS"}
            if ours and others:
                best = min(others, key=others.get)
                line = f"- N={n} {c}: {ours[c]:.3f} against {best} {others[best]:.3f}"
                if ours[c] > others[best] * TIE:
                    losses.append(line)
                elif ours[c] > others[best] / TIE:
                    ties.append(line)
        out.append("")
    out += ["## Where NodusFS loses", ""] + (losses or ["None."])
    out += ["", "## Ties (within 10%)", ""] + (ties or ["None."])
    return "\n".join(out) + "\n"


def main():
    global FILES, BACKENDS
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True)
    ap.add_argument("--out", default="swarm.json")
    ap.add_argument("--agents", default="1,16,64")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--files", type=int, default=FILES)
    ap.add_argument("--only", help="comma-separated backend names; default all")
    args = ap.parse_args()
    Nodus.binary = str(Path(args.bin).resolve())
    FILES = args.files
    if args.only:
        BACKENDS = [b for b in BACKENDS if b.name in args.only.split(",")]
    agents = [int(x) for x in args.agents.split(",")]
    setup([b.name for b in BACKENDS])
    src = ROOT / "ext4" / "src"
    make_tree(src)
    results, errors = {}, []
    for n in agents:
        samples = {}
        for _ in range(args.reps):
            for cls in random.sample(BACKENDS, len(BACKENDS)):  # order varies between repetitions
                try:
                    samples.setdefault(cls.name, []).append(run(cls, src, n))
                except Exception as e:
                    errors.append(f"N={n} {cls.name}: {e}")
                    print(errors[-1], flush=True)
                finally:
                    subprocess.run("umount /mnt/swarm/ext4/*/*/merged", shell=True, capture_output=True)
                    for leftover in ROOT.glob("*/*"):
                        if leftover.name != "src" and leftover.parent.name != "zfs":
                            if leftover.parent.name == "btrfs":
                                for sub in leftover.iterdir():
                                    sh("btrfs", "subvolume", "delete", sub, ok=(0, 1))
                            shutil.rmtree(leftover, ignore_errors=True)
                    for z in sh("zfs", "list", "-Ho", "name", "-r", "swarmpool").split()[::-1]:
                        if z != "swarmpool":
                            sh("zfs", "destroy", "-R", z, ok=(0, 1))
        rows = {}
        for cls in BACKENDS:
            s = samples.get(cls.name)
            if s:
                r = {p: statistics.median(t[p] for t, _ in s) for p in PHASES}
                r["total"] = statistics.median(sum(t.values()) for t, _ in s)
                r["disk MB"] = statistics.median(d for _, d in s) / 1e6
                rows[cls.name] = r
        results[str(n)] = rows
    text = report(results, agents) + ("\n## Errors\n\n" + "\n".join(f"- {e}" for e in errors) if errors else "")
    print(text)
    Path(args.out).write_text(json.dumps({"results": results, "errors": errors}, indent=1))
    Path(args.out).with_suffix(".md").write_text(text)
    if errors:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
