#!/bin/sh
# splittarget.sh [--enforce] - where the 0.7.5.5 split stands against its targets (test/split-target).
# Reports always; fails only when enforced: --enforce, or the tree tagged v0.7.5.5 exactly (the release,
# not a candidate) - so the release cannot be published half split.
set -u
cd "$(dirname "$0")/.." || exit 1
enf=0
[ "${1:-}" = --enforce ] && enf=1
tag=$(git describe --tags --exact-match HEAD 2>/dev/null || true)
[ "$tag" = v0.7.5.5 ] && enf=1
over=0 left=0
while read -r f target; do
	case "$f" in ''|\#*) continue ;; esac
	n=$(wc -l < "$f")
	if [ "$target" = TBD ]; then
		echo "  TBD  $f: $n lines, no target set yet"
		over=$((over + 1))
	elif [ "$n" -gt "$target" ]; then
		echo "  over $f: $n lines, target $target - $((n - target)) to move"
		over=$((over + 1)); left=$((left + n - target))
	else
		echo "  ok   $f: $n of $target lines"
	fi
done < test/split-target
if [ $over -gt 0 ]; then
	echo "splittarget: $over file(s) not at target ($left lines still to move)"
	[ $enf = 1 ] && { echo "splittarget: REFUSED - 0.7.5.5 is the split release and the split is not done"; exit 1; }
else
	echo "splittarget: every file at its target"
fi
exit 0
