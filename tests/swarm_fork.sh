#!/usr/bin/env bash
# Fork, change and join over a real overlayfs. Needs root: sudo tests/swarm_fork.sh target/release/nodusfs
set -euo pipefail
bin=$(realpath "$1")
t=$(mktemp -d)
trap 'umount "$t"/a*/merged 2>/dev/null || true; rm -rf "$t"' EXIT
cd "$t"
mkdir -p src/keep src/gone/deep src/redo
echo one > src/keep/a
echo two > src/keep/b
echo x > src/gone/deep/f
echo old > src/redo/old
echo run > src/tool
ln -s keep/a src/link
layer=$("$bin" seal store src)

"$bin" fork --store store --ns main --layer "$layer" a1 a2 a3
echo changed > a1/merged/keep/a
rm -rf a1/merged/gone a1/merged/redo
mkdir a1/merged/redo a1/merged/empty
echo new > a1/merged/redo/new
chmod +x a1/merged/tool
mv a1/merged/keep/b a1/merged/keep/c
rm a1/merged/link
ln -s tool a1/merged/link
echo mine > a2/merged/only-a2
echo clash > a3/merged/keep/a

"$bin" join --store store a1 a2
status=0
"$bin" join --store store a3 || status=$?
[ "$status" = 3 ] || { echo "expected a conflict, got exit $status"; exit 1; }
[ "$(cat a3/merged/keep/a)" = clash ] || { echo "the conflicting fork must survive"; exit 1; }
"$bin" drop --store store a3

# The next generation sees both joins, exactly.
"$bin" fork --store store --ns main a4
want() { [ "$(cat "a4/merged/$1")" = "$2" ] || { echo "bad $1"; exit 1; }; }
want keep/a changed
want keep/c two
want redo/new new
want only-a2 mine
for gone in keep/b gone redo/old; do [ ! -e "a4/merged/$gone" ] || { echo "$gone should be gone"; exit 1; }; done
[ -x a4/merged/tool ]
[ -d a4/merged/empty ]
[ "$(readlink a4/merged/link)" = tool ]
"$bin" drop --store store a4
echo "swarm fork: ok"
