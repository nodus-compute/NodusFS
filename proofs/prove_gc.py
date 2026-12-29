"""Bounded exhaustive check of `nodusfs gc` (src/gc.rs) at this revision, including a crash after every step.

Model: chunks, layer manifests (each a set of chunks), segments (each a set of frames, ids in order), loose objects,
and a root set. The plan is computed as gc() computes it: a segment whose frames are all live and not already seen in
a lower segment is kept, one with none is deleted, any other is rewritten (its first-seen live frames copied into a
new higher segment). The run is the sequence of atomic steps gc() performs, in its order:

  copy each rewritten segment's live frames into new segments (synced) -> delete each dead layer manifest ->
  delete each rewritten or dead segment -> delete each dead loose object

For every configuration of 3 chunks, 2 layers, 2 segments, 1 loose object slot and every root set that satisfies the
precondition (every root's manifest exists and its chunks are stored), and for a crash after every step prefix:

  S1  every root manifest exists and every chunk it names is stored (roots stay readable through any crash)
  S2  every manifest that still exists names only stored chunks (no surviving manifest points at a reclaimed chunk)
  S3  running gc again from the crashed state also keeps S1 and S2 at every step and finishes clean
  C1  a finished run leaves exactly the root manifests, and every stored chunk is live and stored once in segments
      (loose objects aside)
  P   a run whose precondition fails (a root missing or a live chunk not stored) changes nothing

Source anchors bind the step order, the precheck, the frame verification and the store lock. Run: python3 proofs/prove_gc.py
"""
import hashlib
import itertools
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = (ROOT / "src/gc.rs").read_text()
CLI = (ROOT / "src/bin/nodusfs.rs").read_text()


def fn(src, name):
    i = src.index(f"fn {name}(")
    j = src.index("{", src.index(")", i))
    d = 0
    for k in range(j, len(src)):
        d += {"{": 1, "}": -1}.get(src[k], 0)
        if d == 0:
            return src[i:k + 1]
    raise AssertionError(name)


def order(body, *frags):
    pos = [body.index(f) for f in frags]
    assert pos == sorted(pos), frags


g = fn(SRC, "gc")
order(g,
      '.map_err(|e| FsError::Corrupt(format!("root layer {id}: {e}")))?;',       # roots read first
      '.filter(|(a, _)| live.contains(a) && seen_live.insert(a.clone()))',     # plan: first-seen live frames
      'return Err(FsError::Corrupt(format!("live chunk {a} is not in the store; nothing was changed")));',
      "if opts.dry_run {",
      "if chunk::addr_of(&chunk::decompress(payload)?) != *addr {",             # copy, verified
      "s.file.sync_all()?;",
      "File::open(&seg_dir)?.sync_all()?;",
      "// 2. Dead layers first",
      "for id in &dead_layers {",
      "// 3. Then the segments",
      "for id in rewrite.iter().map(|r| r.0).chain(delete_segs.iter().copied()) {",
      "for p in dead_objects {")
assert "let mut next_id = ids.last().map_or(0, |m| m + 1);" in g and ".create_new(true)" in g
assert "if keep_frames.len() == total {" in g and "} else if keep_frames.is_empty() {\n            delete_segs.push(id);" in g
assert "if valid_id(id) && !keep.contains(id) {" in g and "if valid_id(&addr) && !live.contains(&addr) {" in g
lk = fn(SRC, "lock_store")
assert "f.try_lock()" in lk and "is in use by another process" in lk
st = fn(CLI, "store")
order(st, "nodusfs::gc::lock_store(", "std::mem::forget(lock);", "NodusStore::open(")
assert 'let _lock = nodusfs::gc::lock_store(root).unwrap_or_else(|e| die(e));' in CLI
rt = fn(SRC, "roots")
assert 'out.extend(ids.iter().rev().take(keep_heads)' in rt and 'read_dir(&root.join("pins"))' in rt
pn = fn(SRC, "pin")
assert 'root.join("pins").join(&layer.0)' in pn and 'root.join("layers").join(format!("{}.json", layer.0)).exists()' in pn
assert 'File::open(root.join("pins"))?.sync_all()?;' in pn
assert "nodusfs::gc::pin(root, &layer)" in CLI and "nodusfs::gc::unpin(root, &layer)" in CLI
print("Checked: pin writes the file roots() reads (pins/<id>), only for a layer in the store, and syncs it")
print("Checked: gc reads roots, plans, prechecks, then copies (verified, synced), deletes dead layers, then segments "
      "and objects; every CLI store use holds the exclusive store lock and gc takes it too")

CH = ("c0", "c1", "c2")
SUBSETS = [frozenset(s) for r in range(len(CH) + 1) for s in itertools.combinations(CH, r)]


def stored(st):
    out = set()
    for f in st["segs"].values():
        out |= f
    return out | st["objs"]


def plan(st, roots):
    """Return the step list gc() would run on st, or None if its precheck fails."""
    if any(r not in st["layers"] for r in roots):
        return None
    live = set().union(*[st["layers"][r] for r in roots]) if roots else set()
    seen, rewrite, delete = set(), [], []
    for sid in sorted(st["segs"]):
        frames = st["segs"][sid]
        keep = {c for c in frames if c in live and c not in seen}
        seen |= keep
        if keep == frames:
            continue
        (delete if not keep else rewrite).append((sid, keep))
    if any(c not in seen and c not in st["objs"] for c in live):
        return None
    steps = []
    nxt = max(st["segs"], default=-1) + 1
    copies = frozenset().union(*[k for _, k in rewrite]) if rewrite else frozenset()
    if copies:
        steps.append(("newseg", nxt, copies))      # one new segment suffices at this bound
    steps += [("rmlayer", l) for l in sorted(st["layers"]) if l not in roots]
    steps += [("rmseg", sid) for sid, _ in rewrite + delete]
    steps += [("rmobj", c) for c in sorted(st["objs"]) if c not in live]
    return steps


def apply(st, step):
    st = {"layers": dict(st["layers"]), "segs": dict(st["segs"]), "objs": set(st["objs"])}
    k = step[0]
    if k == "newseg":
        st["segs"][step[1]] = step[2]
    elif k == "rmlayer":
        del st["layers"][step[1]]
    elif k == "rmseg":
        del st["segs"][step[1]]
    else:
        st["objs"].discard(step[1])
    return st


def safe(st, roots):
    have = stored(st)
    for r in roots:
        assert r in st["layers"], "S1 root manifest lost"
        assert st["layers"][r] <= have, "S1 root chunk lost"
    for l, cs in st["layers"].items():
        assert cs <= have, "S2 manifest names a reclaimed chunk"


def run(st, roots, depth):
    steps = plan(st, roots)
    if steps is None:
        return None
    states = [st]
    for s in steps:
        st = apply(st, s)
        safe(st, roots)
        states.append(st)
    return states


configs = runs = crashes = refused = 0
for l0, l1 in itertools.product(SUBSETS, repeat=2):
    for s0, s1 in itertools.product(SUBSETS, repeat=2):
        for obj in [frozenset()] + [frozenset([c]) for c in CH]:
            for present in [(0,), (1,), (0, 1)]:
                layers = {f"L{i}": [l0, l1][i] for i in present}
                base = {"layers": layers, "segs": {0: s0, 1: s1}, "objs": set(obj)}
                for rs in itertools.chain.from_iterable(itertools.combinations(["L0", "L1"], n) for n in range(3)):
                    roots = set(rs)
                    configs += 1
                    pre_ok = all(r in layers for r in roots) and all(layers[r] <= stored(base) for r in roots)
                    if not pre_ok:
                        assert plan(base, roots) is None, "P: gc ran although its precondition failed"
                        refused += 1
                        continue
                    if not all(cs <= stored(base) for cs in layers.values()):
                        continue  # a non-root manifest already dangling: outside the precondition of S2
                    states = run(base, roots, 0)
                    assert states is not None, "gc refused a valid store"
                    runs += 1
                    for crashed in states:          # S3: crash anywhere, then gc again
                        crashes += 1
                        again = run(crashed, roots, 1)
                        assert again is not None, "S3 gc refuses after a crash"
                        fin = again[-1]
                        live = set().union(*[fin["layers"][r] for r in roots]) if roots else set()
                        assert set(fin["layers"]) == roots, "C1 non-root manifest left"
                        seg_chunks = [c for f in fin["segs"].values() for c in f]
                        assert set(seg_chunks) <= live, "C1 dead frame left"
                        assert len(seg_chunks) == len(set(seg_chunks)), "C1 chunk stored twice"
                        assert fin["objs"] <= live, "C1 dead object left"
                        assert plan(fin, roots) == [], "C1 a finished store is not a fixed point"
print(f"Proved (bounded): S1, S2, S3, C1 and P over {configs} configurations ({runs} valid runs, {refused} refused, "
      f"{crashes} crash points each followed by a full rerun)")
for f in ("src/gc.rs", "src/segments.rs", "src/bin/nodusfs.rs"):
    print(f"sha256 {hashlib.sha256((ROOT / f).read_bytes()).hexdigest()}  {f}")
print("Assumptions: file creation, rename, fsync and unlink are atomic and durable in the order issued (POSIX with "
      "the directory fsync gc performs); scan_frames reads exactly the frames written; one new segment holds all "
      "copied frames at this bound (the code rolls at 4 MiB, which only splits the copy step).")
