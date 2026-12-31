#!/usr/bin/env bash
# `nodusfs run` as an ordinary user: fork, run a command, join. Must not be root.
set -euo pipefail
bin=$(realpath "$1")
[ "$(id -u)" != 0 ] || { echo "run this as an ordinary user"; exit 1; }
t=$(mktemp -d)
trap 'rm -rf "$t" 2>/dev/null || { chmod -R u+rwx "$t"; rm -rf "$t"; }' EXIT
cd "$t"
mkdir -p repo/src repo/old
seq 1 20 > repo/src/lines
echo x > repo/old/f
git -C repo init -q
git -C repo add -A
git -C repo -c user.name=t -c user.email=t@example.invalid commit -qm base
run() { "$bin" run --store store --from repo -- "$@"; }

# The agent is the same user, not root, and git works in its view.
[ "$(run id -u)" = "$(id -u)" ]
run git status --porcelain

# Two agents at once, different lines of one file; both also refresh the git index, which is not merged.
run sh -c 'sleep 2; sed -i s/^2$/two/ src/lines; git add -A' &
first=$!
run sh -c 'sed -i s/^18$/eighteen/ src/lines; rm -rf old; mkdir old; echo y > old/g; git add -A; sleep 4'
wait $first

# The same line: the later agent is told, and keeps its work.
run sh -c 'sleep 2; sed -i s/^5$/five/ src/lines' &
first=$!
status=0
run sh -c 'sleep 1; sed -i s/^5$/FIVE/ src/lines; sleep 3' 2>log || status=$?
wait $first || status=$?
[ "$status" = 3 ] || { cat log; echo "expected a conflict, got $status"; exit 1; }

# A failing command merges nothing and passes its status on.
status=0
run sh -c 'echo bad > src/lines; exit 7' || status=$?
[ "$status" = 7 ]

"$bin" export --store store out
seq 1 20 | sed 's/^2$/two/; s/^18$/eighteen/' > want
grep -vx -e five -e 5 -e FIVE want > want.rest
grep -vx -e five -e 5 -e FIVE out/src/lines | diff want.rest -
grep -qx -e five -e FIVE out/src/lines
[ "$(cat out/old/g)" = y ] && [ ! -e out/old/f ]
git -C out status --porcelain
# A store belongs to the kind of user that made it.
if sudo -n true 2>/dev/null; then
    if sudo "$bin" fork --store store --ns main as-root; then echo "root must be refused"; exit 1; fi
fi
echo "swarm run: ok"
