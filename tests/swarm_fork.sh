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

# Agreeing forks are not a conflict, even when both replaced a directory; a file rewritten with the same bytes is not
# a change, so it neither conflicts with nor undoes what another agent did.
"$bin" fork --store store --ns main s1 s2 idle
for d in s1 s2; do rm -rf $d/merged/redo; mkdir $d/merged/redo; echo new > $d/merged/redo/new; echo moved > $d/merged/keep/c; done
cat idle/merged/keep/c > copy && cat copy > idle/merged/keep/c
"$bin" join --store store s1 s2 idle
"$bin" fork --store store --ns main check
[ "$(cat check/merged/keep/c)" = moved ] && [ "$(cat check/merged/redo/new)" = new ]
echo two > check/merged/keep/c
"$bin" join --store store check

# Removing a directory must not take along files added to it since the fork was made.
"$bin" fork --store store --ns main r1 r2
rm -rf r1/merged/redo && mkdir r1/merged/redo
"$bin" join --store store r1
"$bin" fork --store store --ns main r3
echo z > r3/merged/redo/z
"$bin" join --store store r3
rm -rf r2/merged/redo && mkdir r2/merged/redo
status=0
"$bin" join --store store r2 || status=$?
[ "$status" = 3 ] || { echo "an old directory replacement must conflict, got $status"; exit 1; }
"$bin" drop --store store r2
"$bin" fork --store store --ns main r4
[ "$(cat r4/merged/redo/z)" = z ]
echo new > r4/merged/redo/new && rm r4/merged/redo/z
"$bin" join --store store r4

# Changes to different lines of one file merge, within a batch and across generations; the same line does not.
"$bin" fork --store store --ns main t1
seq 1 20 > t1/merged/lines
"$bin" join --store store t1
"$bin" fork --store store --ns main l1 l2 l3 l4 l5
sed -i 's/^2$/two/' l1/merged/lines
sed -i 's/^10$/ten/' l2/merged/lines
sed -i 's/^2$/TWO/' l3/merged/lines
sed -i 's/^18$/eighteen/' l4/merged/lines && chmod +x l4/merged/lines
printf 'a\0b\n' > l5/merged/lines
status=0
"$bin" join --store store l1 l2 l3 || status=$?
[ "$status" = 3 ] || { echo "the same line changed twice must conflict, got $status"; exit 1; }
"$bin" drop --store store l3
"$bin" join --store store l4
status=0
"$bin" join --store store l5 || status=$?
[ "$status" = 3 ] || { echo "binary files must not merge, got $status"; exit 1; }
"$bin" drop --store store l5
"$bin" fork --store store --ns main merged
seq 1 20 | sed 's/^2$/two/; s/^10$/ten/; s/^18$/eighteen/' | diff - merged/merged/lines
[ -x merged/merged/lines ]
rm merged/merged/lines
"$bin" join --store store merged

# A fork that outlives many generations is still checked against all of them.
"$bin" fork --store store --ns main old
echo stale > old/merged/gen

# Enough generations to stack delta layers and then write a whole tree again, with deletes along the way.
for i in $(seq 1 20); do
    "$bin" fork --store store --ns main g
    echo "$i" > g/merged/gen
    echo "$i" > "g/merged/redo/$i"
    [ "$i" = 1 ] || rm "g/merged/redo/$((i - 1))"
    "$bin" join --store store g
done
status=0
"$bin" join --store store old || status=$?
[ "$status" = 3 ] || { echo "the old fork must conflict, got $status"; exit 1; }
[ "$(cat old/merged/gen)" = stale ]
"$bin" drop --store store old
"$bin" fork --store store --ns main last
[ "$(cat last/merged/gen)" = 20 ]
[ "$(ls last/merged/redo | sort | tr '\n' ' ')" = "20 new " ] || { ls last/merged/redo; exit 1; }
[ ! -e last/merged/gone ] && [ ! -e last/merged/keep/b ]
[ "$(cat last/merged/keep/c)" = two ]
"$bin" drop --store store last
"$bin" fork --store store --ns main last2
# The published layer is exactly what forks see.
"$bin" publish --store store
"$bin" materialize store "$(cat store/swarms/main/head)" out
diff -r --no-dereference out last2/merged
"$bin" drop --store store last2
# Publishing again after more squashes, with removals of files an earlier publish already holds.
for i in $(seq 21 50); do
    "$bin" fork --store store --ns main g
    echo "$i" > g/merged/gen
    echo "$i" > "g/merged/redo/$i"
    rm "g/merged/redo/$((i - 1))"
    "$bin" join --store store g
done
"$bin" publish --store store
"$bin" fork --store store --ns main last3
rm -rf out && "$bin" materialize store "$(cat store/swarms/main/head)" out
diff -r --no-dereference out last3/merged
[ "$(cat out/gen)" = 50 ] && [ ! -e out/redo/20 ] && [ -e out/redo/50 ]
"$bin" drop --store store last3
for i in 1 2; do "$bin" fork --store store --ns main g; echo 20 > g/merged/gen; "$bin" join --store store g; done
"$bin" gc --store store --keep-heads 1
"$bin" fork --store store --ns main after-gc
[ "$(cat after-gc/merged/gen)" = 20 ]
"$bin" drop --store store after-gc

# A publish over the network between two swarm generations is part of the next fork and checked by `join`.
"$bin" fork --store store --ns main before
echo stale > before/merged/redo/new
echo secret > secret
"$bin" token --secret-file secret --ns main --perm rw > token
"$bin" serve --store store --listen 127.0.0.1:8177 --secret-file secret &
server=$!
for _ in $(seq 50); do "$bin" pull --url http://127.0.0.1:8177 --token-file token --root pulled --index index && break; sleep 0.1; done
echo pushed > pulled/redo/new
"$bin" push --url http://127.0.0.1:8177 --token-file token --root pulled --index index redo
kill $server; wait $server || true
"$bin" fork --store store --ns main net
[ "$(cat net/merged/redo/new)" = pushed ]
status=0
"$bin" join --store store before || status=$?
[ "$status" = 3 ] || { echo "a fork older than the push must conflict, got $status"; exit 1; }
"$bin" drop --store store before net
echo "swarm fork: ok"
