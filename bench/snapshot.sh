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
# A change that keeps size and modification time must still be seen.
stamp=$(stat -c %y "$t/ws/src/m1/f1.py")
printf z | dd of="$t/ws/src/m1/f1.py" bs=1 count=1 conv=notrunc status=none
touch -d "$stamp" "$t/ws/src/m1/f1.py"
[ "$("$bin" seal "$t/store" "$t/ws")" != "$layer" ]
echo "snapshot bench: ok"
