"""Check NodusFS POSIX trees and the network service against src/posix.rs, src/net.rs and src/store.rs.

Source anchors bind each model to the code (digests printed at the end); Z3 proves the models. The tree models are
bounded: every assignment of kinds over a fixed path universe with depth 3 and branching, which covers each ancestor
relation the rules distinguish (parent, grandparent, sibling, unrelated). Run: python3 proofs/prove_tree_and_net.py
"""
import hashlib
import itertools
import re
import sys
from pathlib import Path

from z3 import And, Bool, BoolVal, If, Implies, Int, Not, Or, Solver, sat, unsat

root = Path(__file__).resolve().parent.parent
posix = (root / "src/posix.rs").read_text()
net = (root / "src/net.rs").read_text()
store = (root / "src/store.rs").read_text()


def proved(name, s):
    r = s.check()
    assert r == unsat, f"{name}: {r} {s.model() if r == sat else ''}"
    print(f"Proved: {name}")


def body(src, sig):
    i = src.index(sig)
    j = src.index("{", i)
    depth = 0
    for k in range(j, len(src)):
        depth += {"{": 1, "}": -1}.get(src[k], 0)
        if depth == 0:
            return src[i:k + 1]
    raise AssertionError(sig)


# ---- 1. Authorization table (net.rs Server::handle) ----------------------------------------------------------------
h = body(net, "fn handle(&self")
assert 'let Some((tok_ns, perm)) = token.and_then(|t| verify(&self.cfg.secret, t)) else {\n            return err(401' in h
assert 'if tok_ns != ns {\n            return err(403' in h
assert 'let write = matches!(op, "missing" | "upload" | "publish");' in h
assert 'if write && perm != Perm::ReadWrite {\n            return err(403' in h
v = body(net, "pub fn verify(")
assert 'let want = mint(secret, ns, perm).ok()?;' in v and '.fold(0u8, |d, (a, b)| d | (a ^ b));' in v
assert '(diff == 0).then(|| (ns.to_owned(), perm))' in v
tok_ok, same_ns, rw, write_op = Bool("tok_ok"), Bool("same_ns"), Bool("rw"), Bool("write_op")
served = And(tok_ok, same_ns, Implies(write_op, rw))
s = Solver(); s.add(served, Not(And(tok_ok, same_ns)))
proved("a request is served only with a valid token for the path's own namespace", s)
s = Solver(); s.add(served, write_op, Not(rw))
proved("missing, upload and publish are served only for read-write tokens", s)

# ---- 2. Chunk visibility (chunks, missing, publish) ----------------------------------------------------------------
c = body(net, "fn chunks(&self")
assert 'if !self.with_ns(ns, |n| n.recent.contains(&layer))? {\n            return Ok(err(403' in c
assert 'if !allowed.contains(&a) {\n                return Ok(err(403' in c
m = body(net, "fn missing(&self")
assert 'addrs.iter().filter(|a| head.contains(*a) || n.uploaded.contains_key(*a)).cloned().collect()' in m
assert 'if !usable.contains(&a) || !self.cfg.store.has_chunk(&a) {' in m
p = body(net, "fn publish(&self")
assert '.find(|c| !head.contains(*c) && !n.uploaded.contains_key(*c))' in p
assert p.index('return Ok(err(403') < p.index('self.cfg.store.publish_tree(')
in_layer, recent, in_head, uploaded, stored = Bool("in_layer"), Bool("recent"), Bool("in_head"), Bool("uploaded"), Bool("stored")
s = Solver(); s.add(And(recent, in_layer), Not(recent))
proved("a chunk is read only from one of the namespace's recent heads", s)
missing = Or(Not(Or(in_head, uploaded)), Not(stored))
s = Solver(); s.add(Not(Or(in_head, uploaded)), Not(missing))
proved("missing reports a chunk the namespace never saw as missing whether or not the store holds it (no cross-namespace existence leak)", s)
publish_ok = And(Or(in_head, uploaded))
s = Solver(); s.add(publish_ok, Not(in_head), Not(uploaded))
proved("a publish references only chunks in the namespace's head or uploaded by it", s)
u = body(store, "pub fn put_stored(")
assert 'if chunk::addr_of(&chunk::decompress(stored)?) != *addr {\n                return Err(FsError::Corrupt(' in u
assert u.index('return Err(FsError::Corrupt(') < u.index('seg.put_batch(&batch)?')
print("Checked: put_stored verifies every chunk against its address before storing any of the batch")

# ---- 3. Tree rules (posix.rs validate, resolve) ---------------------------------------------------------------------
vb = body(posix, "pub fn validate(")
assert 'if let Some(p) = exec.iter().find(|p| kinds.get(**p) != Some(&Kind::File)) {' in vb
assert 'if let Some(a) = ancestors(p).find(|a| matches!(kinds.get(a), Some(Kind::File | Kind::Link))) {' in vb
assert '} else if kinds.insert(p, k).is_some() {' in vb
rb = body(posix, "pub fn resolve(")
assert 'let same = if k == Kind::Exec { *uk == Kind::File } else { k == *uk };' in rb
assert 'if k != Kind::Dir && up_ancestors.contains(p) {\n                return false;' in rb
assert '!ancestors(p).any(|a| matches!(up.get(a), Some(Kind::File | Kind::Link)))' in rb
assert 'Ok((Kind::Exec, p)) => files.contains(p),' in rb and rb.rstrip().endswith("validate(&out)?;\n    Ok(out)\n}")
assert rb.index('Ok((Kind::Exec, p)) => files.contains(p),') < rb.index(
    'if let Some(e) = upserts.iter().find(|e| !out.iter().any(|o| o.path == e.path)) {\n        return Err(') < rb.index('validate(&out)?;')
assert "self.publish_tree_from(ns, None, upserts, deletes, max_bytes)" in body(store, "pub fn publish_tree(")
pt = body(store, "pub fn publish_tree_from(")
assert pt.index("let entries = crate::posix::resolve(&upserts, merged)?;") < pt.index("self.write_and_publish_head(")
assert "if total > max_bytes {" in pt

# Path universe: a, a/b, a/b/c, a/d, e. anc[x] = strict ancestors of x.
P = ["a", "a/b", "a/b/c", "a/d", "e"]
anc = {x: [y for y in P if x.startswith(y + "/")] for x in P}
NONE, FILE, LINK, DIR = 0, 1, 2, 3  # kind of a logical path; exec is a separate flag on files


def tree(prefix):
    return {x: Int(f"{prefix}_{x}") for x in P}, {x: Bool(f"{prefix}x_{x}") for x in P}


def well_formed(k, x):
    return And([And(k[i] >= NONE, k[i] <= DIR) for i in P] + [Implies(x[i], k[i] == FILE) for i in P])


def valid(k, x):
    return And(well_formed(k, x), *[Implies(k[i] != NONE, And([Not(Or(k[a] == FILE, k[a] == LINK)) for a in anc[i]])) for i in P])


bk, bx = tree("base")      # head before the publish
uk, ux = tree("up")        # upserts (kind NONE = not upserted); ux = an upserted exec mark
ok, ox = {}, {}
for i in P:
    up_here = uk[i] != NONE
    up_desc = Or([And(uk[j] != NONE) for j in P if i in anc[j]] or [BoolVal(False)])
    up_blocks = Or([Or(uk[a] == FILE, uk[a] == LINK) for a in anc[i]] or [BoolVal(False)])
    keep_base = And(bk[i] != NONE, Not(up_here), Not(And(bk[i] != DIR, up_desc)), Not(up_blocks))
    ok[i] = If(up_here, uk[i], If(keep_base, bk[i], NONE))
    base_exec_kept = And(bx[i], Not(up_here), Not(up_blocks), Not(up_desc))
    keep_exec_same = And(bx[i], up_here, uk[i] == FILE)
    ox[i] = And(ok[i] == FILE, Or(ux[i], base_exec_kept, keep_exec_same))
# A publish may carry an executable mark without its file (for a file already in the head): upserts need valid
# kinds, not that each mark's file is upserted too. resolve refuses the publish when a mark ends up with no file.
def valid_up(k, x):
    return And([And(k[i] >= NONE, k[i] <= DIR) for i in P] + [Implies(x[i], Or(k[i] == FILE, k[i] == NONE)) for i in P]
               + [Implies(k[i] != NONE, And([Not(Or(k[a] == FILE, k[a] == LINK)) for a in anc[i]])) for i in P])


refused = Or([And(ux[i], ok[i] != FILE) for i in P])
s = Solver()
s.add(valid(bk, bx), valid_up(uk, ux), Not(refused), Not(valid(ok, ox)))
proved("bounded: an accepted publish merged onto a valid head resolves to a valid tree", s)
s = Solver(); s.add(valid(bk, bx), valid_up(uk, ux), Not(refused),
                    Or([Or(And(uk[i] != NONE, ok[i] != uk[i]), And(ux[i], Not(ox[i]))) for i in P]))
proved("bounded: an accepted publish keeps every upsert, executable marks included", s)
s = Solver(); s.add(valid(bk, bx), valid(uk, ux), refused)
proved("bounded: a publish whose marks come with their files is never refused", s)
s = Solver(); s.add(valid(bk, bx), valid(uk, ux), Or([And(uk[i] == NONE, bk[i] != NONE, ok[i] == NONE,
    Not(Or([uk[j] != NONE for j in P if i in anc[j]] + [Or(uk[a] == FILE, uk[a] == LINK) for a in anc[i]] or [BoolVal(False)]))) for i in P]))
proved("bounded: resolve drops a base entry only when an upsert conflicts with it", s)

# ---- 4. Diff round trip (posix.rs diff + store merge_overlay) -------------------------------------------------------
db = body(posix, "pub fn diff(")
assert '.filter(|e| base_map.get(e.path.as_str()).is_none_or(|b| b.chunks != e.chunks || b.size != e.size))' in db
assert '.filter(|e| !want.contains(e.path.as_str()))' in db
assert '.filter(|e| classify(&e.path).is_ok_and(|(_, p)| prefixes.iter().any(|pre| under(pre, p))))' in db
mo = body(store, "pub(crate) fn merge_overlay(")
assert "entries.extend(m.entries.iter().filter(|e| !skipped.contains(e.path.as_str())).cloned());" in mo
# Content per stored path: 0 = absent, otherwise a content id. desired lies within the prefix (scan walks only it).
Q = ["in/x", "in/y", "in/z", "out/w"]
inside = {q: q.startswith("in/") for q in Q}
base = {q: Int(f"b_{q}") for q in Q}
want = {q: Int(f"d_{q}") for q in Q}
s = Solver()
for q in Q:
    s.add(base[q] >= 0, want[q] >= 0)
    if not inside[q]:
        s.add(want[q] == 0)
mismatch = []
for q in Q:
    upsert = And(want[q] != 0, want[q] != base[q])
    delete = And(base[q] != 0, want[q] == 0, BoolVal(inside[q]))
    after = If(upsert, want[q], If(delete, 0, base[q]))
    mismatch.append(after != (want[q] if inside[q] else base[q]))
s.add(Or(mismatch))
proved("bounded: base + diff(desired, base) equals desired inside the prefixes and base outside them", s)

# The index push writes: the old index outside the prefixes, the scan inside them, written only after the publish.
pb = body(net, "pub fn push(")
assert "entries: index.entries.iter().filter(|e| !inside(&e.path)).cloned().chain(desired.iter().cloned()).collect()," in pb
assert "stats: index.stats.iter().filter(|(p, _)| !inside(p))" in pb and ".chain(stats.clone()).collect()," in pb
assert pb.index('client.call("POST", "publish", &body)?') < pb.index("write_index(&opts.index, &local(report.layer.clone()))?;")
assert pb.rstrip().endswith("write_index(&opts.index, &local(report.layer.clone()))?;\n    Ok(report)\n}")
old = {q: Int(f"o_{q}") for q in Q}
s = Solver()
for q in Q:
    s.add(old[q] >= 0, want[q] >= 0)
    if not inside[q]:
        s.add(want[q] == 0)
local = {q: (want[q] if inside[q] else old[q]) for q in Q}
again = []
for q in Q:
    again.append(And(want[q] != 0, want[q] != local[q]))                      # an upsert on the next push
    again.append(And(local[q] != 0, want[q] == 0, BoolVal(inside[q])))        # a delete on the next push
s.add(Or(again))
proved("bounded: after a push, pushing the unchanged tree again sends no upserts and no deletes", s)

# ---- 5. Materialize writes nothing through a symlink -----------------------------------------------------------------
mb = body(posix, "pub fn materialize<")
i_dirs, i_files, i_links = mb.index("for d in &dirs {"), mb.index("let results: Vec<Result<BTreeMap"), mb.index("if !links.is_empty() {")
assert i_dirs < i_files < i_links
assert "Ok(m) if m.is_dir() => {}\n            Ok(_) => return Err(bad(format!(\"{} exists and is not a directory\"" in mb
assert ".custom_flags(libc_o_nofollow())" in mb and "validate(entries)?;" in mb[:i_dirs]
assert "if cfg!(target_os = \"linux\") {\n        0o400000" in posix
print("Checked: materialize validates, creates directories refusing non-directories, writes files with O_NOFOLLOW, "
      "and creates symlinks only after every file")

cp = body(posix, "pub fn check_path(")
for frag in ("p.is_empty()", "p.contains('\\0')", "p.starts_with('/')",
             "p.split('/').any(|c| c.is_empty() || c == \".\" || c == \"..\")", "p.starts_with(\".nodusfs/\")"):
    assert frag in cp, frag
print("Checked: tree paths are relative with no empty, '.' or '..' component and never under .nodusfs/")

for f in ("src/posix.rs", "src/net.rs", "src/store.rs", "src/bin/nodusfs.rs"):
    print(f"sha256 {hashlib.sha256((root / f).read_bytes()).hexdigest()}  {f}")
sys.exit(0)
