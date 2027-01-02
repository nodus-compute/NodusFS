#!/usr/bin/env bash
# `nodusfs run`: agents in their own views of one repository, merged back. Linux (as root or not) and macOS.
set -euo pipefail
bin=$(cd "$(dirname "$1")" && pwd -P)/$(basename "$1")
t=$(cd "$(mktemp -d)" && pwd -P)
trap 'rm -rf "$t" 2>/dev/null || { chmod -R u+rwx "$t"; rm -rf "$t" || true; }' EXIT
export XDG_STATE_HOME="$t/state"
fail() { echo "FAIL: $*"; exit 1; }
g() { git -c user.name=t -c user.email=t@example.invalid "$@"; }

mkdir -p "$t/repo/src" "$t/repo/old" "$t/repo/swap"
cd "$t/repo"
seq 1 20 > src/lines
echo x > old/f
echo y > swap/inner
echo '#!/bin/sh' > tool
printf 'build/\n*.log\n' > .gitignore
git init -q
git add -A
g commit -qm base
run() { "$bin" run -- "$@"; }
edit() { perl -pi -e "$1" "$2"; }
export -f g edit

# The same user, git works, and a run from a subdirectory starts in it.
[ "$(run id -u)" = "$(id -u)" ] || fail "uid"
run git status --porcelain
(cd src && run bash -c '[ -f lines ]') || fail "subdirectory"
run bash -c 'ps -p $$ >/dev/null' || fail "ps"

# Two agents at once, on different lines of one file; one also reshapes directories, a mode and a link.
run bash -c 'sleep 2; edit "s/^2$/two/" src/lines' &
first=$!
run bash -c '
    edit "s/^18$/eighteen/" src/lines
    rm -rf old && mkdir old && echo z > old/g
    rm -rf swap && echo now-a-file > swap
    chmod +x tool && ln -s src/lines link && mkdir empty
    mkdir build && echo junk > build/out && echo noise > run.log
    sleep 4'
wait $first
seq 1 20 | sed 's/^2$/two/; s/^18$/eighteen/' | diff - src/lines || fail "line merge"
[ "$(cat old/g)" = z ] && [ ! -e old/f ] || fail "replaced directory"
[ "$(cat swap)" = now-a-file ] || fail "directory to file"
[ -x tool ] && [ "$(readlink link)" = src/lines ] && [ -d empty ] || fail "mode, link, empty directory"
[ ! -e build ] && [ ! -e run.log ] || fail "ignored files came back"
git add -A && g commit -qm two-agents

# The same line: the later agent is told, and its work is saved.
run bash -c 'sleep 2; edit "s/^5$/five/" src/lines' &
first=$!
status=0
run bash -c 'sleep 1; edit "s/^5$/FIVE/" src/lines; echo n > extra; rm link; sleep 3' 2>"$t/log" || status=$?
wait $first || status=$?
[ "$status" = 3 ] || { cat "$t/log"; fail "expected a conflict, got $status"; }
saved=$(sed -n 's/^nodusfs: this agent.s changes are in //p' "$t/log")
grep -qx -e five -e FIVE "$saved/files/src/lines" || fail "saved work"
git checkout -q .
# The same work as a branch: applied with git, it brings the edit, the new file and the removal, and only those.
branch=$(sed -n 's/^nodusfs: to merge them yourself: git cherry-pick --no-commit //p' "$t/log")
git cherry-pick --no-commit "$branch" || fail "cherry-pick of saved work"
[ "$(git diff --cached --name-status | tr '\t\n' '  ')" = "A extra D link M src/lines " ] || fail "saved branch contents"
git reset -q --hard

# Two agents adding at the same spot: both additions are kept, in the order they arrived. Not with --strict, not when
# a line was also changed, and not in JSON.
run bash -c 'sleep 2; printf "mine\n" >> src/lines' &
first=$!
run bash -c 'printf "theirs\n" >> src/lines; sleep 4' 2>"$t/log"
wait $first
[ "$(tail -2 src/lines | tr '\n' ' ')" = "mine theirs " ] && grep -q 'kept both additions in src/lines' "$t/log" ||
    { cat "$t/log"; fail "keep both additions"; }
git checkout -q .
conflicts() { # what the first agent does, what the second does, options for the second
    run bash -c "sleep 1; $1" &
    first=$!
    local status=0
    "$bin" run $3 -- bash -c "$2; sleep 3" || status=$?
    wait $first
    git checkout -q .
    [ "$status" = 3 ] || fail "expected a conflict ($3 $2), got $status"
}
conflicts 'echo a >> src/lines' 'echo b >> src/lines' --strict
conflicts 'edit "s/^20$/twenty/" src/lines' 'echo b >> src/lines' ''
echo '[' > list.json && git add list.json && g commit -qm json
conflicts 'echo 1 >> list.json' 'echo 2 >> list.json' ''

# With a retry, the command runs again on the updated repository, told where its first attempt is.
run bash -c 'sleep 1; edit "s/^5$/five/" src/lines' &
first=$!
"$bin" run --retry 1 -- bash -c '
    if [ -z "${NODUSFS_PREVIOUS:-}" ]; then edit "s/^5$/FIVE/" src/lines; sleep 3
    else git rev-parse -q --verify "$NODUSFS_PREVIOUS" >/dev/null && edit "s/^five$/both/" src/lines
    fi' || fail "retry"
wait $first
grep -qx both src/lines || fail "retried on the updated file"
git checkout -q .

# A swarm: one run per task. Two tasks append to one file, and with --strict one must be run again; the third fails.
printf '# tasks\na\n\nb\n#c\n' > "$t/tasks"
status=0
"$bin" swarm --strict "$t/tasks" -- bash -c '[ "$0" != "#c" ] || exit 7; echo "$0" >> list; sleep 2' '{}' 2>"$t/log" || status=$?
[ "$status" = 1 ] && grep -q '2 of 3 tasks merged' "$t/log" || { cat "$t/log"; fail "swarm"; }
[ "$(sort list | tr '\n' ' ')" = "a b " ] || fail "swarm results"
rm list

# Many tasks changing one line: reruns take turns, so every one of them gets in.
echo 0 > count && git add count && g commit -qm count
seq 1 4 > "$t/tasks"
"$bin" swarm "$t/tasks" -- bash -c 'read -r n _ < count; sleep 2; echo "$((n + 1)) $0" > count' '{}' 2>"$t/log" ||
    { cat "$t/log"; fail "reruns"; }
[ "$(cut -d" " -f1 count)" = 4 ] || fail "reruns lost a change: $(cat count)"
git checkout -q .

# A check: two changes that each pass alone and fail together. The second is sent back with what the check said.
echo 1 > limit && echo 1 > used && git add limit used && g commit -qm check
check='[ "$(cat used)" -le "$(cat limit)" ] || { echo over the limit; exit 1; }'
echo 3 > limit && echo 2 > used && g commit -qam headroom
"$bin" run --check "$check" -- bash -c 'sleep 2; echo 3 > used' &
first=$!
status=0
"$bin" run --check "$check" -- bash -c 'echo 2 > limit; sleep 4' 2>"$t/log" || status=$?
wait $first || fail "a change that passes the check"
[ "$status" = 3 ] && [ "$(cat limit)" = 3 ] && [ "$(cat used)" = 3 ] && grep -q 'the check failed' "$t/log" ||
    { cat "$t/log"; fail "a change that breaks the check was merged"; }
git checkout -q .
printf 'x\n' > "$t/tasks"
echo 'test ! -e broken' > "$t/check"
"$bin" swarm --check "sh $t/check" "$t/tasks" -- bash -c '
    case "$0" in *"earlier attempt"*) test -f "$NODUSFS_CHECK_LOG" && echo ok > fixed ;; *) echo > broken ;; esac' \
    2>"$t/log" || { cat "$t/log"; fail "sent back after a failed check"; }
[ -f fixed ] && [ ! -e broken ] || fail "check feedback"
rm fixed
status=0
"$bin" swarm --check false "$t/tasks" -- touch ran 2>"$t/log" || status=$?
[ "$status" != 0 ] && [ ! -e ran ] && grep -q 'fails before any change' "$t/log" || fail "a failing check must stop the swarm"
git add -A && { git diff --cached --quiet || g commit -qm checked; }

# The user edits while an agent works: other lines merge, the same line is the user's.
repo=$(pwd)
run bash -c 'sleep 3; edit "s/^7$/seven/" src/lines' &
first=$!
sleep 1.5
edit 's/^12$/twelve/' "$repo/src/lines"
wait $first || fail "user edit elsewhere"
grep -qx seven src/lines && grep -qx twelve src/lines || fail "merge with user edit"
run bash -c 'sleep 3; edit "s/^9$/nine/" src/lines' &
first=$!
sleep 1.5
edit 's/^9$/NINE/' "$repo/src/lines"
status=0
wait $first || status=$?
[ "$status" = 3 ] && grep -qx NINE src/lines || fail "user edit must win"
git checkout -q .

# A directory moved aside and replaced by a link to it: the files under the old name are gone, not "unchanged".
mkdir moved && echo m > moved/f && git add -A && g commit -qm moved
run bash -c 'mv moved elsewhere && ln -s elsewhere moved'
[ -L moved ] && [ "$(cat elsewhere/f)" = m ] || fail "directory moved behind a link"
git add -A && g commit -qm linked

# A failing command merges nothing and passes its status on.
status=0
run bash -c 'echo bad > src/lines; exit 7' || status=$?
[ "$status" = 7 ] && git diff --quiet || fail "failed command"

# A rename that changes only case arrives.
echo r > Name && git add -A && g commit -qm name
run mv Name name
[ "$(ls | grep -ix name)" = name ] && [ "$(cat name)" = r ] || fail "case-only rename"
git add -A && { git diff --cached --quiet || g commit -qm renamed; }

# A FIFO is not copied back, and does not stop the rest.
run bash -c 'mkfifo pipe && echo a > beside'
[ ! -e pipe ] && [ "$(cat beside)" = a ] || fail "fifo"

# A tracked file in an ignored directory: replacing the directory keeps neither half of the change.
mkdir build && echo k > build/keep && git add -f build/keep && g commit -qm keep
run bash -c 'rm -rf build && echo x > build'
[ -f build ] && [ "$(cat build)" = x ] || fail "ignored directory with a tracked file"
git add -A && g commit -qm replaced

# A read-only directory is respected.
mkdir locked && echo l > locked/f && git add -A && g commit -qm locked
status=0
run bash -c 'echo beside-locked > committed-first && chmod u+w locked && echo changed > locked/f && sleep 1' &
first=$!
sleep 0.5
chmod 555 locked
wait $first || status=$?
[ "$status" = 3 ] && [ ! -e committed-first ] && [ "$(cat locked/f)" = l ] || fail "read-only directory"
chmod 755 locked

# A write that fails partway leaves the repository as it was, and the agent's work in place. A directory sits where
# the second file would be staged.
mkdir z && echo old > z/f && git add -A && g commit -qm z
"$bin" run -- bash -c 'echo new > a-first && echo new > z/f && sleep 3' 2>"$t/log" &
pid=$!
sleep 1.5
mkdir "z/.nodusfs-tmp-$pid"
status=0
wait $pid || status=$?
[ "$status" = 1 ] && [ ! -e a-first ] && [ "$(cat z/f)" = old ] || { cat "$t/log"; fail "rollback"; }
grep -q 'nothing was discarded' "$t/log" || fail "view not kept"
rmdir "z/.nodusfs-tmp-$pid"

# Commits on a side branch are kept too.
run bash -c 'git checkout -qb side && echo s > side-file && git add side-file && g commit -qm on-side && git checkout -q -'
[ "$(git log -1 --format=%s "$(git branch --list 'nodusfs/*/side' --format='%(refname:short)')")" = on-side ] || fail "side branch"
git add -A && { git diff --cached --quiet || g commit -qm after-side; }

# An annotated tag on a commit no branch holds.
run bash -c 'echo t > tagged && git add tagged && g commit -qm tagged && g tag -a -m v v1 && git reset -q --hard HEAD~1'
[ "$(git log -1 --format=%s "$(git branch --list 'nodusfs/*/tags/v1' --format='%(refname:short)')")" = tagged ] || fail "annotated tag"

# A change of case in work that is not merged is on its branch.
status=0
run bash -c 'mv name NAME; exit 7' 2>"$t/log" || status=$?
branch=$(sed -n 's/^nodusfs: to merge them yourself: git cherry-pick --no-commit //p' "$t/log")
[ "$status" = 7 ] && git ls-tree --name-only "$branch" | grep -qx NAME || fail "case-only rename in saved work"

# Asked to end, it ends the agent and keeps what was done.
"$bin" run -- bash -c 'echo half > halfway; sleep 30; echo done > finished' 2>"$t/log" &
pid=$!
sleep 3
kill -TERM "$pid"
status=0
wait $pid || status=$?
branch=$(sed -n 's/^nodusfs: to merge them yourself: git cherry-pick --no-commit //p' "$t/log")
[ "$status" != 0 ] && [ ! -e halfway ] && [ "$(git show "$branch:halfway")" = half ] || { cat "$t/log"; fail "terminated run"; }

# What an agent commits is kept on a branch; its changes arrive uncommitted.
head=$(git log -1 --format=%s)
run bash -c 'echo c > committed && git add committed && g commit -qm agent-work'
branch=$(git branch --list 'nodusfs/*' --format='%(refname:short)' | grep -v '/side$' | tail -1)
[ "$(git log -1 --format=%s "$branch")" = agent-work ] || fail "agent commit"
[ "$(cat committed)" = c ] && [ "$(git log -1 --format=%s)" = "$head" ] || fail "commit leaked"

# A submodule: edits to its files arrive even if the outer repository's ignore rules match them, and so do commits
# made inside it.
git init -q "$t/lib" && (cd "$t/lib" && echo v1 > kept.log && git add -f kept.log && g commit -qm lib)
git -c protocol.file.allow=always submodule --quiet add "$t/lib" sub
g commit -qm submodule
run bash -c 'echo v2 > sub/kept.log'
[ "$(cat sub/kept.log)" = v2 ] || fail "submodule file matched by an outer ignore rule"
git -C sub checkout -q kept.log
run bash -c 'cd sub && echo n > new && git add new && g commit -qm in-submodule'
[ -n "$(git -C sub log --all --format=%s | grep -x in-submodule)" ] || fail "submodule commit"
status=0
(cd sub && "$bin" run --repo . -- true) 2>"$t/log" || status=$?
[ "$status" != 0 ] && grep -q 'is a submodule' "$t/log" || fail "a submodule must be refused"

# Linux: the repository's own path is the agent's view, so absolute paths stay inside it.
if [ "$(uname)" = Linux ]; then
    run bash -c "[ \"\$PWD\" = '$repo' ] && echo a > '$repo/absolute' && sleep 3" &
    first=$!
    sleep 1.5
    [ ! -e absolute ] || fail "written to the real repository while running"
    wait $first
    [ "$(cat absolute)" = a ] || fail "absolute write lost"
else
    # macOS: the real repository cannot be written through its absolute path, unless allowed.
    status=0
    run bash -c "echo a > '$repo/absolute'" || status=$?
    [ "$status" != 0 ] && [ ! -e absolute ] || fail "absolute write reached the repository"
    "$bin" run --allow-repo-writes -- bash -c "echo a > '$repo/absolute'"
    [ "$(cat absolute)" = a ] || fail "--allow-repo-writes"
fi
echo "swarm run: ok"
