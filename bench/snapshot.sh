#!/usr/bin/env bash
# What a snapshot and a fork of a workspace cost: `seal` and `materialize`, which a sandbox host calls for both, against
# `cp -a`. The tree is shaped like an agent's workspace: some source, many small dependency files, a few large ones.
set -euo pipefail
bin=$(cd "$(dirname "$1")" && pwd -P)/$(basename "$1")
t=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$t"' EXIT
python3 - "$t/ws" <<'PY'
import os, random, sys
root, rng = sys.argv[1], random.Random(1)
def put(path, size):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        f.write(rng.randbytes(size // 2) + b"x" * (size - size // 2))
for i in range(4000):
    put(f"{root}/src/m{i % 80}/f{i}.py", rng.randint(500, 12000))
for i in range(36000):
    put(f"{root}/node_modules/p{i % 900}/lib/f{i}.js", rng.randint(200, 8000))
for i in range(8):
    put(f"{root}/data/blob{i}.bin", 25_000_000)
PY
sync
sleep 2 # a snapshot does not remember files changed in the last second
now() { date +%s.%N; }
timed() { # label, command...
    local label=$1 start; shift
    start=$(now)
    "$@" >"$t/out" 2>/dev/null
    printf '| %s | %.2f |\n' "$label" "$(echo "$(now) - $start" | bc)"
}
echo "$(find "$t/ws" -type f | wc -l) files, $(du -sh "$t/ws" | cut -f1), $(nproc) CPUs"
echo '| Step | Seconds |'
echo '|---|---|'
timed "cp -a (control)" cp -a "$t/ws" "$t/copy"
timed "first snapshot" "$bin" seal "$t/store" "$t/ws"
timed "second snapshot, nothing changed" "$bin" seal "$t/store" "$t/ws"
echo y >> "$t/ws/src/m1/f1.py"
timed "snapshot after one change" "$bin" seal "$t/store" "$t/ws"
layer=$(cat "$t/out")
timed "restore into a new workspace" "$bin" materialize "$t/store" "$layer" "$t/restored"
diff -r "$t/ws" "$t/restored"
timed "snapshot of that new workspace" "$bin" seal "$t/store" "$t/restored"
[ "$(cat "$t/out")" = "$layer" ]
# A change that keeps size and modification time must still be seen, in a file old enough to be remembered.
sleep 2
"$bin" seal "$t/store" "$t/ws" >/dev/null
stamp=$(stat -c %y "$t/ws/src/m1/f1.py")
printf z | dd of="$t/ws/src/m1/f1.py" bs=1 count=1 conv=notrunc status=none
touch -d "$stamp" "$t/ws/src/m1/f1.py"
[ "$("$bin" seal "$t/store" "$t/ws")" != "$layer" ]
# A file that only moved with its directory keeps its times and must land under its new name.
mv "$t/ws/src/m2" "$t/ws/src/moved"
"$bin" seal "$t/store" "$t/ws" >"$t/out"
"$bin" materialize "$t/store" "$(cat "$t/out")" "$t/moved" >/dev/null
diff -r "$t/ws" "$t/moved"
# A mapping held open across two snapshots: the second write lands on a page the first already dirtied.
python3 - "$bin" "$t/store" "$t/ws" <<'PY'
import mmap, subprocess, sys, time
bin, store, ws = sys.argv[1:]
seal = lambda: subprocess.check_output([bin, "seal", store, ws])
with open(f"{ws}/src/m3/f3.py", "r+b") as f, mmap.mmap(f.fileno(), 0) as m:
    m[0:1] = b"1"
    time.sleep(2.5)  # old enough to be recorded
    first = seal()
    assert seal() == first
    m[0:1] = b"2"
    assert seal() != first, "a write through a mapping was missed"
PY
echo "stat caches: $(ls "$t/store/stat-cache" 2>/dev/null | wc -l)"
echo "snapshot bench: ok"
