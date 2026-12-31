#!/usr/bin/env bash
# Fork, change and join over a real overlayfs. Needs root: sudo tests/swarm_fork.sh target/release/nodusfs
set -euo pipefail
bin=$(realpath "$1")
t=$(mktemp -d)
trap 'umount "$t"/a*/merged 2>/dev/null || true; rm -rf "$t"' EXIT
cd "$t"
mkdir -p src/keep src/gone/deep src/redo src/tofile src/tolink outside
echo x > src/tofile/x
echo x > src/tolink/x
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
# Directories replaced by a file and by a symlink that leads out of the tree.
rm -rf a1/merged/tofile a1/merged/tolink
echo file > a1/merged/tofile
ln -s "$t/outside" a1/merged/tolink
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
want tofile file
[ "$(readlink a4/merged/tolink)" = "$t/outside" ]
[ -z "$(ls -A outside)" ] || { echo "wrote outside the tree"; exit 1; }
for gone in keep/b gone redo/old; do [ ! -e "a4/merged/$gone" ] || { echo "$gone should be gone"; exit 1; }; done
[ -x a4/merged/tool ]
[ -d a4/merged/empty ]
[ "$(readlink a4/merged/link)" = tool ]
"$bin" drop --store store a4

# Enough generations to stack delta layers and then write a whole tree again, with deletes along the way.
for i in $(seq 1 20); do
    "$bin" fork --store store --ns main g
    echo "$i" > g/merged/gen
    echo "$i" > "g/merged/redo/$i"
    [ "$i" = 1 ] || rm "g/merged/redo/$((i - 1))"
    "$bin" join --store store g
done
"$bin" fork --store store --ns main last
[ "$(cat last/merged/gen)" = 20 ]
[ "$(ls last/merged/redo | sort | tr '\n' ' ')" = "20 new " ] || { ls last/merged/redo; exit 1; }
[ ! -e last/merged/gone ] && [ ! -e last/merged/keep/b ]
[ "$(cat last/merged/keep/c)" = two ]
"$bin" drop --store store last
"$bin" gc --store store --keep-heads 1
"$bin" fork --store store --ns main after-gc
[ "$(cat after-gc/merged/gen)" = 20 ]
"$bin" drop --store store after-gc
echo "swarm fork: ok"
