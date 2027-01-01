#!/usr/bin/env bash
# What `nodusfs run` adds around a command that does nothing, by repository size.
set -euo pipefail
bin=$(cd "$(dirname "$1")" && pwd -P)/$(basename "$1")
t=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$t" 2>/dev/null || true' EXIT
export XDG_STATE_HOME="$t/state"
now() { python3 -c 'import time; print(time.time())'; }
timed() {
    local start; start=$(now)
    "$bin" run -- "${@:2}" >/dev/null
    python3 -c "print(f'$1: {$(now) - $start:.2f} s')"
}
for files in 2000 20000; do
    mkdir "$t/$files"
    cd "$t/$files"
    python3 - "$files" <<'PY'
import os, sys
for i in range(int(sys.argv[1])):
    d = f"src/m{i % 100}"
    os.makedirs(d, exist_ok=True)
    with open(f"{d}/f{i}.txt", "w") as f:
        f.write(f"{i}\n" * 400)
PY
    git init -q
    git add -A
    git -c user.name=t -c user.email=t@example.invalid commit -qm base
    echo "== $files files, $(du -sh src | cut -f1)"
    timed "first run" true
    timed "unchanged repository" true
    timed "one file changed by the agent" sh -c 'echo x >> src/m1/f1.txt'
    timed "after that change" true
done
