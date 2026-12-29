"""Bounded exhaustive check of the FUSE mount's namespace rules in src/mount.rs at this revision.

The model mirrors MountFs: an inode table, directories mapping names to inodes, link counts, open handles and upper
files. Every sequence of up to DEPTH operations (mkdir, create, open/close, link, unlink, rmdir, rename including
replace, write) over two names and two open slots is explored from a tree with one lower file, and after every step:

  I1  every file's nlink equals the number of directory entries naming it, and every directory's nlink is 2 plus
      its subdirectories (what getattr reports matches the tree)
  I2  the tree is acyclic and every live inode is reachable from the root or held open (rename never detaches or
      loops a directory, rmdir never leaves a dangling inode)
  I3  an upper file is deleted only when no name and no open handle refers to it (no data lost under an open fd)
  I4  a lower file's chunks are never written: a write needs an upper file, created by copy-up first
  I6  a handle opened for writing is backed by an upper file, so its writes succeed (copy-up happened)
  I5  sealing the reachable tree yields a valid POSIX tree layer (unique paths, no file below a file), so the
      commit at unmount passes posix::validate

Source anchors tie the model's guards to the code. Run: python3 proofs/prove_mount.py
"""
import hashlib
import re
import sys
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parents[1]
SRC = (ROOT_DIR / "src/mount.rs").read_text()
DEPTH = int(sys.argv[1]) if len(sys.argv) > 1 else 6


def fn(name):
    i = SRC.index(f"fn {name}(")
    j = SRC.index("{", SRC.index(")", i))
    d = 0
    for k in range(j, len(SRC)):
        d += {"{": 1, "}": -1}.get(SRC[k], 0)
        if d == 0:
            return SRC[i:k + 1]
    raise AssertionError(name)


def before(body, a, b):
    assert a in body and b in body, (a, b)
    assert body.index(a) < body.index(b), (a, b)


# --- Source anchors: each model guard below exists in the code, in this order. ---
unlink = fn("unlink")
before(unlink, "return reply.error(Errno::EISDIR);", "n.nlink -= 1;")
before(unlink, "n.nlink -= 1;", "self.release_if_gone(&mut st, ino);")
rmdir = fn("rmdir")
before(rmdir, "Body::Dir { entries, .. } if entries.is_empty() => {}", "st.nodes.remove(&ino);")
assert "Body::Dir { .. } => return reply.error(Errno::ENOTEMPTY)," in rmdir and "p.nlink -= 1;" in rmdir
gone = fn("release_if_gone")
assert "n.nlink == 0 && n.open == 0" in gone and "std::fs::remove_file(path)" in gone
rename = fn("rename")
before(rename, "if cur == ino {\n                    return reply.error(Errno::EINVAL);", "st.dir_mut(parent.0).unwrap().remove(&name);")
assert "(Body::Dir { entries, .. }, true) if !entries.is_empty() => return reply.error(Errno::ENOTEMPTY)," in rename
assert "(Body::Dir { .. }, false) => return reply.error(Errno::EISDIR)," in rename
assert "(_, true) => return reply.error(Errno::ENOTDIR)," in rename
assert "if old == ino {\n                return reply.ok();" in rename
before(rename, "st.nodes.get_mut(&old).unwrap().nlink -= 1;", "self.release_if_gone(&mut st, old);")
assert "st.nodes.get_mut(&parent.0).unwrap().nlink -= 1;\n            st.nodes.get_mut(&newparent.0).unwrap().nlink += 1;" in rename
link = fn("link")
assert "Some(Body::File { .. }) => {}\n            Some(_) => return reply.error(Errno::EPERM)," in link and "n.nlink += 1;" in link
for f in ("mkdir", "create", "symlink", "link"):
    assert "return reply.error(Errno::EEXIST);" in fn(f), f
assert "p.nlink += 1;" in fn("mkdir")
op = fn("open")
before(op, "if writing || trunc {", "Body::File { data: Data::Upper { path, size }, .. } => {")
assert "self.copy_up(&mut st, ino.0, trunc)" in op and "st.nodes.get_mut(&ino.0).unwrap().open += 1;" in op
wr = fn("write")
assert "Some((i, Some(f))) if *i == ino.0 => f.clone()," in wr and "_ => return reply.error(Errno::EBADF)," in wr
assert "self.copy_up(&mut st, ino.0, size == 0)" in fn("setattr")
rel = fn("release")
before(rel, "n.open = n.open.saturating_sub(1);", "self.release_if_gone(&mut st, ino);")
fin = fn("finish")
before(fin, "posix::validate(&entries)?;", "self.store.seal_entries(entries, true)?;")
assert "if *exec {" in fn("seal") and "posix::DIR" in fn("seal")
print("Checked: the model's guards match src/mount.rs (unlink, rmdir, rename, link, open, write, release, finish)")

# --- Model ---
ROOT = 1
NAMES = ("a", "b")


def initial():
    # root holds "a": a lower file
    nodes = {ROOT: ("dir", {"a": 2}, ROOT), 2: ("file", "lower", False)}
    nlink = {ROOT: 2, 2: 1}
    return dict(nodes=nodes, nlink=nlink, opened={}, slots=(None, None), next=3, upper_deleted=set(),
                lower_written=False)


def clone(s):
    return dict(nodes={k: (v[0], dict(v[1]) if v[0] == "dir" else v[1], v[2]) for k, v in s["nodes"].items()},
                nlink=dict(s["nlink"]), opened=dict(s["opened"]), slots=s["slots"], next=s["next"],
                upper_deleted=set(s["upper_deleted"]), lower_written=s["lower_written"])


def dirs(s):
    return [i for i, n in s["nodes"].items() if n[0] == "dir"]


def release_if_gone(s, ino):
    if ino in s["nodes"] and s["nlink"][ino] == 0 and s["opened"].get(ino, 0) == 0:
        n = s["nodes"].pop(ino)
        if n[0] == "file" and n[1] == "upper":
            s["upper_deleted"].add(ino)


def is_ancestor(s, a, d):
    cur = d
    while True:
        if cur == a:
            return True
        n = s["nodes"][cur]
        if cur == ROOT:
            return False
        cur = n[2]


def step(s, op):
    s = clone(s)
    kind = op[0]
    N = s["nodes"]
    if kind in ("mkdir", "create"):
        _, p, name = op
        if N.get(p, ("x",))[0] != "dir" or name in N[p][1]:
            return None
        i = s["next"]; s["next"] += 1
        if kind == "mkdir":
            N[i] = ("dir", {}, p); s["nlink"][i] = 2; s["nlink"][p] += 1
        else:
            N[i] = ("file", "upper", False); s["nlink"][i] = 1
        N[p][1][name] = i
    elif kind == "unlink":
        _, p, name = op
        if N.get(p, ("x",))[0] != "dir" or name not in N[p][1]:
            return None
        i = N[p][1][name]
        if N[i][0] == "dir":
            return None
        del N[p][1][name]; s["nlink"][i] -= 1; release_if_gone(s, i)
    elif kind == "rmdir":
        _, p, name = op
        if N.get(p, ("x",))[0] != "dir" or name not in N[p][1]:
            return None
        i = N[p][1][name]
        if N[i][0] != "dir" or N[i][1]:
            return None
        del N[p][1][name]; N.pop(i); s["nlink"][p] -= 1
    elif kind == "link":
        _, i, p, name = op
        if N.get(i, ("x",))[0] != "file" or N.get(p, ("x",))[0] != "dir" or name in N[p][1]:
            return None
        N[p][1][name] = i; s["nlink"][i] += 1
    elif kind == "rename":
        _, p, name, q, newname = op
        if N.get(p, ("x",))[0] != "dir" or name not in N[p][1] or N.get(q, ("x",))[0] != "dir":
            return None
        i = N[p][1][name]
        moving_dir = N[i][0] == "dir"
        if moving_dir and is_ancestor(s, i, q):
            return None
        if newname in N[q][1]:
            old = N[q][1][newname]
            if old == i:
                return s
            od = N[old][0] == "dir"
            if od and moving_dir and not N[old][1]:
                N.pop(old); s["nlink"][q] -= 1
            elif od and moving_dir:
                return None
            elif od or moving_dir:
                return None
            else:
                s["nlink"][old] -= 1; release_if_gone(s, old)
            del N[q][1][newname]
        del N[p][1][name]
        N[q][1][newname] = i
        if moving_dir and p != q:
            s["nlink"][p] -= 1; s["nlink"][q] += 1
            N[i] = ("dir", N[i][1], q)
    elif kind == "open":
        _, slot, i, writing = op
        if s["slots"][slot] is not None or N.get(i, ("x",))[0] != "file":
            return None
        if writing and N[i][1] == "lower":
            N[i] = ("file", "upper", N[i][2])  # copy-up
        s["opened"][i] = s["opened"].get(i, 0) + 1
        sl = list(s["slots"]); sl[slot] = (i, N[i][1] == "upper", writing); s["slots"] = tuple(sl)
    elif kind == "close":
        _, slot = op
        if s["slots"][slot] is None:
            return None
        i = s["slots"][slot][0]
        s["opened"][i] -= 1
        sl = list(s["slots"]); sl[slot] = None; s["slots"] = tuple(sl)
        release_if_gone(s, i)
    elif kind == "write":
        _, slot = op
        h = s["slots"][slot]
        if h is None or not h[1]:  # EBADF: no upper file on this handle
            return None
        i = h[0]
        if N.get(i, ("x",))[1] == "lower":
            s["lower_written"] = True
        if i in s["upper_deleted"]:
            s["lower_written"] = True  # writing deleted data counts as a violation too
    return s


def ops(s):
    ds = dirs(s)
    files = [i for i, n in s["nodes"].items() if n[0] == "file"]
    for p in ds:
        for name in NAMES:
            yield ("mkdir", p, name); yield ("create", p, name); yield ("unlink", p, name); yield ("rmdir", p, name)
            for q in ds:
                for nn in NAMES:
                    yield ("rename", p, name, q, nn)
            for i in files:
                yield ("link", i, p, name)
    for slot in (0, 1):
        for i in files:
            yield ("open", slot, i, False); yield ("open", slot, i, True)
        yield ("close", slot); yield ("write", slot)


def check(s, trace):
    N = s["nodes"]
    refs = {}
    sub = {}
    for i, n in N.items():
        if n[0] == "dir":
            for name, c in n[1].items():
                assert c in N, ("dangling", trace)
                refs[c] = refs.get(c, 0) + 1
                if N[c][0] == "dir":
                    sub[i] = sub.get(i, 0) + 1
                    assert N[c][2] == i, ("parent", trace)
    for i, n in N.items():
        want = 2 + sub.get(i, 0) if n[0] == "dir" else refs.get(i, 0)
        assert s["nlink"][i] == want, ("I1 nlink", i, s["nlink"][i], want, trace)
    seen, stack = set(), [ROOT]
    while stack:
        i = stack.pop()
        if N[i][0] != "dir" and i in seen:
            continue  # a hard-linked file is reached once per name
        assert i not in seen, ("I2 cycle", trace)
        seen.add(i)
        if N[i][0] == "dir":
            stack.extend(N[i][1].values())
    for i in N:
        assert i in seen or s["opened"].get(i, 0) > 0, ("I2 unreachable", i, trace)
    for i in s["upper_deleted"]:
        assert i not in N and s["opened"].get(i, 0) == 0, ("I3", trace)
    assert not s["lower_written"], ("I4", trace)
    for h in s["slots"]:
        assert h is None or not h[2] or h[1], ("I6 write handle without upper file", trace)
    paths = []

    def walk(i, pre):
        n = N[i]
        if not n[1] and pre:
            paths.append(("d", pre))
        for name, c in n[1].items():
            p = f"{pre}/{name}" if pre else name
            if N[c][0] == "dir":
                walk(c, p)
            else:
                paths.append(("f", p))
    walk(ROOT, "")
    files = [p for k, p in paths if k == "f"]
    assert len(files) == len(set(files)), ("I5 dup", trace)
    fs = set(files)
    for p in files:
        parts = p.split("/")
        for k in range(1, len(parts)):
            assert "/".join(parts[:k]) not in fs, ("I5 file below file", trace)


def key(s):
    return (tuple(sorted((k, v[0], tuple(sorted(v[1].items())) if v[0] == "dir" else v[1], v[2]) for k, v in s["nodes"].items())),
            tuple(sorted(s["nlink"].items())), tuple(sorted(s["opened"].items())), s["slots"],
            tuple(sorted(s["upper_deleted"])), s["lower_written"])


frontier = [(initial(), ())]
seen = {key(initial())}
explored = 0
for depth in range(DEPTH):
    nxt = []
    for s, trace in frontier:
        for o in ops(s):
            t = step(s, o)
            if t is None:
                continue
            explored += 1
            check(t, trace + (o,))
            k = key(t)
            if k not in seen:
                seen.add(k)
                nxt.append((t, trace + (o,)))
    frontier = nxt
print(f"Proved (bounded): I1-I6 hold in every state reachable within {DEPTH} operations "
      f"({len(seen)} distinct states, {explored} transitions checked)")
for f in ("src/mount.rs", "src/posix.rs", "src/bin/nodusfs.rs", "Cargo.toml"):
    print(f"sha256 {hashlib.sha256((ROOT_DIR / f).read_bytes()).hexdigest()}  {f}")
print("Assumptions: the kernel serializes nothing for us beyond what the single state mutex gives (every op takes it);"
      " file contents, times and the FUSE kernel caching are outside the model; workflow evidence covers them.")
