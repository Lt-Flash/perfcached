#!/bin/sh
# mixedfleettest.sh - a fleet of this build and a released one (the reference, built by buildref.sh)
# must not be able to tell them apart: they form one fleet with no refusal, writes through either read
# back on the other, both keep the same /stats keys, mastership moves between them, and a node that
# returns as the other build rejoins.  Usage: test/mixedfleettest.sh [./perfcached] [./perfcached.ref]
set -u
T=$(cd "$(dirname "$0")" && pwd); PYTHONPATH=$T${PYTHONPATH:+:$PYTHONPATH}; export PYTHONPATH
NEW=${1:-./perfcached} OLD=${2:-./perfcached.ref}
case "$NEW" in /*) ;; *) NEW=$(pwd)/$NEW;; esac
case "$OLD" in /*) ;; *) OLD=$(pwd)/$OLD;; esac
[ -x "$OLD" ] || { echo "mixedfleettest: no reference build $OLD"; [ -n "${CI:-}" ] && exit 1; echo "mixedfleettest: SKIP"; exit 0; }
D=$(mktemp -d /var/tmp/pcmix.XXXXXX)
trap 'kill -9 $(cat "$D"/*.pid 2>/dev/null) 2>/dev/null; [ -n "${KEEP:-}" ] && echo "kept $D" || rm -rf "$D"' EXIT
trap 'exit 1' INT TERM
pass=0 fail=0
ok()  { pass=$((pass+1)); echo "  ok   $1"; }
bad() { fail=$((fail+1)); echo "  FAIL $1"; }
MC=239.255.77.150
MP=27001
for p in 17121 17122 17123; do
	ss -ltn 2>/dev/null | grep -qE ":$p[[:space:]]" && { echo "mixedfleettest: port $p already bound" >&2; exit 1; }
done
echo "new: $("$NEW" -V | head -1)"
echo "reference: $("$OLD" -V | head -1)"

conf() {
	mkdir -p "$D/s$1"
	cat > "$D/n$1.conf" <<EOF
[daemon]
workers = 2
log_level = notice
state_dir = $D/s$1
allow_create = yes
[memory]
arena_mb = 64
[secrets]
client = mix-client-secret
cluster = mix-cluster-secret
enable = mix-enable-secret
[listen]
tcp = 127.0.0.1:1712$1
plaintext = loopback
[cluster]
multicast = $MC:$MP
advertise = 127.0.56.$1
mode = eager
collections = c
[collection c]
buckets_log2 = 12
EOF
	chmod 600 "$D/n$1.conf"
}
# start <n> <old|new>: this start's own log section, ready within 15 s
start() {
	eval "B$1=$2"
	[ "$2" = old ] && bin=$OLD || bin=$NEW
	o=$(($(wc -c 2>/dev/null < "$D/n$1.log" || echo 0) + 1))
	echo "=== start as $2" >> "$D/n$1.log"
	"$bin" -f "$D/n$1.conf" >> "$D/n$1.log" 2>&1 &
	echo $! > "$D/n$1.pid"
	i=0
	while [ $i -lt 150 ]; do
		tail -c +$o "$D/n$1.log" | grep -q "perfcached ready" && return 0
		kill -0 "$(cat "$D/n$1.pid")" 2>/dev/null || break
		sleep 0.1; i=$((i+1))
	done
	echo "node $1 ($2) did not start: $(tail -2 "$D/n$1.log" | tr '\n' ' ')"; return 1
}
kill9() { p=$(cat "$D/n$1.pid" 2>/dev/null); [ -n "$p" ] && kill -9 "$p" 2>/dev/null; [ -n "$p" ] && wait "$p" 2>/dev/null; rm -f "$D/n$1.pid"; }
mf() { timeout 60 python3 "$T/mixedfleet.py" "$@" 2>/dev/null; }
st() { mf st "1712$1" || echo "? ? ? ? ?"; }
w() { echo "$1" | cut -d' ' -f"$2"; }
bin_of() { eval "echo \$B$1"; }
# formed <nodes...>: each READY with every other up and one master named alike, within 40 s
formed() {
	i=0
	while [ $i -lt 80 ]; do
		good=1 m=
		for n in "$@"; do
			s=$(st $n)
			[ "$(w "$s" 5)" = ready ] && [ "$(w "$s" 4)" = $(($# - 1)) ] || good=0
			[ -z "$m" ] && m=$(w "$s" 3)
			[ "$(w "$s" 3)" = "$m" ] && [ "$m" != 0 ] || good=0
		done
		[ $good = 1 ] && return 0
		sleep 0.5; i=$((i+1))
	done
	return 1
}
# master <nodes...>: the node number among them that is master, or empty
master() { for n in "$@"; do [ "$(w "$(st $n)" 1)" = master ] && { echo $n; return; }; done; }
# seen <port> <prefix> <n>: all n read back within 20 s
seen() { i=0; while [ $i -lt 40 ]; do [ "$(mf check "$1" "$2" "$3")" = "$3" ] && return 0; sleep 0.5; i=$((i+1)); done; return 1; }
norefuse() { # norefuse <what> <nodes...>
	what=$1; shift
	for n in "$@"; do
		a=$(mf alert "1712$n" cluster.peer_refused)
		[ -z "$a" ] && ok "$what: node $n ($(bin_of $n)) refuses nobody" ||
			bad "$what: node $n ($(bin_of $n)) refuses: $a"
	done
}

conf 1; conf 2; conf 3
# ---- A: the reference founds, this build joins between two of them
start 1 old || exit 1
sleep 1
start 2 new || exit 1
start 3 old || exit 1
formed 1 2 3 && ok "A: reference, this build, reference: one fleet, all READY, one master" ||
	bad "A: no single fleet: $(st 1) | $(st 2) | $(st 3)"
norefuse A 1 2 3

# ---- B: writes through each build read back on the other
[ "$(mf fill 17122 n 300)" = 300 ] && ok "B: 300 written through this build" || bad "B: writes through this build refused"
seen 17121 n 300 && seen 17123 n 300 && ok "B: ... all 300 read back on both reference nodes" ||
	bad "B: this build's writes on the reference: $(mf check 17121 n 300) and $(mf check 17123 n 300) of 300"
[ "$(mf fill 17123 o 300)" = 300 ] && ok "B: 300 written through the reference" || bad "B: writes through the reference refused"
seen 17122 o 300 && ok "B: ... all 300 read back on this build" ||
	bad "B: the reference's writes on this build: $(mf check 17122 o 300) of 300"

# ---- C: the same /stats keys from both builds, compared member to member (a master's keys are
# its own); tried here, after D and after E - wherever a member of each build first exists
CDONE=
keycmp() { # keycmp <when>
	[ -n "$CDONE" ] && return
	NM= OM=
	for n in 1 2 3; do
		case "$(w "$(st $n)" 1)" in member|backup) ;; *) continue;; esac   # a follower: 0.7.5.7 says backup for the standby
		[ "$(bin_of $n)" = new ] && NM=${NM:-$n} || OM=${OM:-$n}
	done
	[ -n "$NM" ] && [ -n "$OM" ] || return
	CDONE=1
	mf keydiff "1712$OM" "1712$NM" > "$D/keys.diff"
	nk=$(head -1 "$D/keys.diff")
	if [ "${nk:-0}" -gt 0 ] 2>/dev/null && [ "$(wc -l < "$D/keys.diff")" = 1 ]; then
		ok "C ($1): members node $NM (this build) and node $OM (reference): the same $nk /stats keys"
	else
		bad "C ($1): /stats keys differ between member $NM (this build) and member $OM (reference) (- reference, + this build):"
		tail -n +2 "$D/keys.diff" | sed 's/^/  /' | head -20
	fi
}
keycmp "after B"

# ---- D: the master killed: the other two elect; it returns as this build (so both builds stay)
M=$(master 1 2 3)
[ -n "$M" ] || { bad "D: no master to kill"; M=1; }
MB=$(bin_of $M); NB=new
REST=$(echo 1 2 3 | tr ' ' '\n' | grep -v "^$M$" | tr '\n' ' ')
kill9 $M
# shellcheck disable=SC2086
formed $REST && ok "D: master node $M ($MB) killed: nodes $REST elect one master" ||
	bad "D: no master after node $M died: $(for n in $REST; do printf '%s | ' "$(st $n)"; done)"
S=$(echo $REST | cut -d' ' -f1)
[ "$(mf fill "1712$S" d 200)" = 200 ] && ok "D: 200 written through node $S ($(bin_of $S)) under the new master" ||
	bad "D: writes refused after the election"
start $M $NB || exit 1
formed 1 2 3 && ok "D: node $M back as $NB: one fleet of three again" ||
	bad "D: node $M ($NB) did not rejoin: $(st 1) | $(st 2) | $(st 3)"
seen "1712$M" d 200 && seen "1712$M" n 300 && ok "D: ... and it holds what was written before and while it was away" ||
	bad "D: node $M ($NB) holds $(mf check "1712$M" n 300)/300 and $(mf check "1712$M" d 200)/200"
norefuse D 1 2 3
keycmp "after D"

# ---- E: mastership on this build: every reference node is killed, so only this build can elect
# (the standby, else the highest address, wins); the reference nodes return as members of its fleet
OLDS= NEWS=
for n in 1 2 3; do [ "$(bin_of $n)" = old ] && OLDS="$OLDS $n" || NEWS="$NEWS $n"; done
for n in $OLDS; do kill9 $n; done
# shellcheck disable=SC2086
formed $NEWS || bad "E: this build's nodes$NEWS did not elect after the reference nodes died"
for n in $OLDS; do start $n old || exit 1; done
formed 1 2 3 || bad "E: the reference nodes$OLDS did not rejoin: $(st 1) | $(st 2) | $(st 3)"
M=$(master 1 2 3)
if [ -n "$M" ] && [ "$(bin_of $M)" = new ]; then
	ok "E: node $M (this build) is master"
	for n in 1 2 3; do [ "$(bin_of $n)" = old ] && R=$n; done
	[ "$(mf fill "1712$R" e 200)" = 200 ] && seen "1712$M" e 200 &&
		ok "E: written through node $R (reference) under it: read back on the master" ||
		bad "E: the reference's writes under this build's master: $(mf check "1712$M" e 200) of 200"
else
	bad "E: this build never took mastership: $(st 1) | $(st 2) | $(st 3)"
fi

keycmp "after E"
[ -n "$CDONE" ] || bad "C: no moment with a member of each build to compare: $(st 1) | $(st 2) | $(st 3)"

# ---- F: nothing in any log a mixed fleet should not cause
for n in 1 2 3; do
	bads() { grep -E " (ERROR|CRIT)|FLEET SPLIT|interchange config differs" "$D/n$1.log" | grep -v ' alert: ' | grep -v 'an fsync has been stuck'; }
	c=$(bads $n | wc -l)
	[ "$c" = 0 ] && ok "F: node $n's log: no CRIT, ERROR or refusal" ||
		{ bad "F: node $n's log has $c CRIT/ERROR/refusal line(s):"; bads $n | head -5; }
done

echo "mixedfleettest: $pass passed, $fail failed"
[ $fail = 0 ]
