#!/bin/sh
# buildref.sh <ref> <out>: build perfcached at git <ref> (a tag) into <out>, for the mixed-fleet suite.
# The checkout may be shallow: the tag is fetched alone.  Exit 77 when the ref cannot be had.
set -u
REF=$1 OUT=$2
case "$OUT" in /*) ;; *) OUT=$(pwd)/$OUT;; esac
TOP=$(git rev-parse --show-toplevel 2>/dev/null) || { echo "buildref: not a git checkout"; exit 77; }
if ! git -C "$TOP" rev-parse -q --verify "$REF^{commit}" >/dev/null; then
	git -C "$TOP" fetch -q --depth 1 origin "refs/tags/$REF:refs/tags/$REF" 2>/dev/null ||
		{ echo "buildref: $REF not in this checkout and not fetchable"; exit 77; }
fi
W=$(mktemp -d /var/tmp/pcref.XXXXXX)
trap 'git -C "$TOP" worktree remove --force "$W" 2>/dev/null; rm -rf "$W"' EXIT
git -C "$TOP" worktree add -q --detach "$W" "$REF" || { echo "buildref: no worktree of $REF"; exit 1; }
# the reference is built plain: no sanitizer and no flags from the make that called this
env -u MAKEFLAGS -u MFLAGS -u MAKELEVEL -u SAN make -C "$W" -s -j4 PC_EDITION=clustered perfcached \
	> "$W.log" 2>&1 || { echo "buildref: $REF did not build"; tail -20 "$W.log"; rm -f "$W.log"; exit 1; }
rm -f "$W.log"
cp "$W/perfcached" "$OUT.tmp" && mv "$OUT.tmp" "$OUT"
echo "buildref: $REF -> $OUT ($("$OUT" -V | head -1))"
