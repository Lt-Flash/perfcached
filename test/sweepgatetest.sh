#!/bin/sh
# sweepgatetest.sh - the repair sweep compares slot digests before it re-sends: after a burst the peers
# refuse almost nothing as older, yet a node that missed pushes is still repaired.
set -u
PYTHONPATH=$(cd "$(dirname "$0")" && pwd)${PYTHONPATH:+:$PYTHONPATH}; export PYTHONPATH
BIN=${1:-./perfcached}
SHIM=$(cd "$(dirname "${2:-./netcutshim.so}")" && pwd)/$(basename "${2:-./netcutshim.so}")
D=
trap '[ -n "$D" ] && { kill -9 $(cat "$D"/*.pid 2>/dev/null) 2>/dev/null; rm -rf "$D"; }' EXIT
trap 'exit 1' INT TERM
pass=0 fail=0
ok()  { pass=$((pass+1)); echo "  ok   $1"; }
bad() { fail=$((fail+1)); echo "  FAIL $1"; }
for p in 18881 18882 18883 18891 18892 18893; do
	ss -ltn 2>/dev/null | grep -q ":$p[[:space:]]" && { echo "sweepgatetest: port $p busy" >&2; exit 1; }
done
[ -f "$SHIM" ] || { echo "sweepgatetest: no shim at $SHIM" >&2; exit 1; }
# a dynamic sanitizer runtime must come first in the preload list
SANRT=$(ldd "$BIN" 2>/dev/null | awk '/libasan|libclang_rt\.asan/ { print $3; exit }')
PRELOAD="${SANRT:+$SANRT }$SHIM"

conf() { # conf <n> <cluster lines> <collection lines>
	mkdir -p "$D/s$1/wal"
	cat > "$D/n$1.conf" <<C
[daemon]
workers = 2
log_level = notice
state_dir = $D/s$1
[memory]
arena_mb = 64
[secrets]
client = sg-client-secret
cluster = sg-cluster-secret
[listen]
tcp = 127.0.0.1:1888$1
http = 127.0.0.1:1889$1
plaintext = loopback
[cluster]
multicast = 239.255.78.4:18885
advertise = 127.0.22.$1
$2
[collection c]
buckets_log2 = 12
autoscale = off
$3
[wal]
dir = $D/s$1/wal
probe = no
fsync = everysec
segment_mb = 8
segments = 4
save = off
C
	chmod 600 "$D/n$1.conf"
}
start() {
	: > "$D/n$1.log"
	LD_PRELOAD="$PRELOAD${PC_NOSYNC_LIB:+ $PC_NOSYNC_LIB}" PC_NETCUT_CTL="$D/cut$1" PC_NETCUT_LOG="$D/cutlog$1" \
		"$BIN" -f "$D/n$1.conf" >> "$D/n$1.log" 2>&1 &
	echo $! > "$D/n$1.pid"
	i=0; while [ $i -lt 150 ]; do grep -q "perfcached ready" "$D/n$1.log" && return 0; sleep 0.1; i=$((i+1)); done
	echo "node $1 did not start: $(tail -2 "$D/n$1.log" | tr '\n' ' ')"; return 1
}
st() { curl -s "http://127.0.0.1:1889$1/stats" | python3 -c '
import json, sys
r = json.load(sys.stdin); x = r["cluster"]; c = [y for y in r["collections"] if y["name"] == "c"][0]
print(eval(sys.argv[1]))' "$2" 2>/dev/null; }
ready3() {
	i=0; while [ $i -lt 120 ]; do
		[ "$(st 1 'r["state"]')$(st 2 'r["state"]')$(st 3 'r["state"]')" = readyreadyready ] && \
			[ "$(st 1 'sum(1 for p in x["peers"] if p.get("up"))')$(st 2 'sum(1 for p in x["peers"] if p.get("up"))')$(st 3 'sum(1 for p in x["peers"] if p.get("up"))')" = 222 ] && return 0
		sleep 0.5; i=$((i+1))
	done
	return 1
}
fill() { python3 - "18881" "$1" "$2" <<'PY'
import json, pcnative, socket, sys
port, a, b = int(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3])
f = pcnative.wrap(socket.create_connection(("127.0.0.1", port), timeout=30))
ok = 0
for x in range(a, b, 500):
    for i in range(x, min(b, x + 500)):
        f.write((json.dumps({"jsonrpc": "2.0", "id": i, "method": "set", "params": {"col": "c", "key": "k%05d" % i, "value": "v%05d" % i}}) + "\n").encode())
    f.flush()
    for i in range(x, min(b, x + 500)):
        ok += 1 if (json.loads(f.readline()).get("result") or {}).get("stored") else 0
print(ok)
PY
}
older() { st $1 'x.get("recv_older", 0)'; }
gate() { st 1 'json.dumps(x.get("sweep_gate"))'; }
ent() { st $1 'c["entries"]'; }
# short <copies> <keys>: how many of k00000.. are on fewer than <copies> nodes, by each node's own
# scan; surplus copies are allowed, a key short of its copies is not
short() { python3 - "$1" "$2" <<'PY'
import json, pcnative, socket, sys
want, n = int(sys.argv[1]), int(sys.argv[2])
seen = {}
for port in (18881, 18882, 18883):
    f = pcnative.wrap(socket.create_connection(("127.0.0.1", port), timeout=30))
    cur = 0
    while True:
        f.write((json.dumps({"jsonrpc": "2.0", "id": 1, "method": "scan", "params": {"col": "c", "cursor": cur, "count": 512}}) + "\n").encode()); f.flush()
        r = json.loads(f.readline())["result"]
        for it in r["items"]:
            k = it["k"] if isinstance(it, dict) else it
            seen[k] = seen.get(k, 0) + 1
        cur = r["cursor"]
        if not cur:
            break
print(sum(1 for i in range(n) if seen.get("k%05d" % i, 0) < want))
PY
}

clean() { st 1 'x.get("sweep_gate", {}).get("clean", 0)'; }
asked() { st 1 '(x.get("sweep_gate") or {}).get("asked", 0)'; }
judged() { st 1 '(lambda g: g.get("answered", 0) + g.get("unanswered", 0))(x.get("sweep_gate") or {})'; }
judged_reach() { # judged_reach <n> <s>: until node 1 has judged <n> gate rounds, then 1 s for a walk one began
	k=0; while [ $k -lt $2 ]; do
		[ "$(judged)" -ge "$1" ] 2>/dev/null && { sleep 1; return 0; }
		sleep 1; k=$((k+1))
	done
	return 1
}
steady() { # once the one-time re-send has drained, two more sweep rounds refuse almost nothing
	P=; i=0; while [ $i -lt 30 ]; do
		Q="$(older 2)/$(older 3)"; [ "$Q" = "$P" ] && break
		P=$Q; sleep 2; i=$((i+2))
	done
	O2=$(older 2); O3=$(older 3); C0=$(clean)
	i=0; while [ $i -lt 45 ]; do
		[ "$(clean)" -ge $(( ${C0:-0} + 2 )) ] 2>/dev/null && break
		sleep 1; i=$((i+1))
	done
	R2=$(( $(older 2) - O2 )); R3=$(( $(older 3) - O3 ))
	[ "$R2" -lt 150 ] && [ "$R3" -lt 150 ] \
		&& ok "$1: two more sweep rounds once that drained: the peers refused $R2 / $R3 as older" \
		|| bad "$1: two more sweep rounds refused $R2 / $R3 as older - the sweep keeps re-sending what the peers hold"
}

run() { # run <label> <copies> <cluster lines> <collection lines> [walk]
	D=$(mktemp -d /var/tmp/pcsweepgate.XXXXXX)
	echo "--- $1"
	for n in 1 2 3; do conf $n "$3" "$4"; done
	for n in 1 2 3; do start $n || { bad "$1: node $n did not start"; return; }; done
	ready3 || { bad "$1: the fleet did not form"; return; }
	F=$(fill 0 3000); [ "$F" = 3000 ] && ok "$1: 3,000 keys stored through node 1" || bad "$1: stored $F of 3,000"
	# a round a peer answers before the burst reached it re-sends what was in flight: the count
	# starts once every copy has landed and every round asked so far is judged and walked
	i=0; while [ $i -lt 30 ] && [ "$(short $2 3000)" != 0 ]; do sleep 1; i=$((i+1)); done
	A1=$(asked)
	judged_reach "${A1:-0}" 30
	O2=$(older 2); O3=$(older 3)
	# then two rounds asked after the burst (10 s ticks: the question, then its answer)
	judged_reach $(( ${A1:-0} + 2 )) 45
	R2=$(( $(older 2) - O2 )); R3=$(( $(older 3) - O3 ))
	# spread re-sends a node's share once when the map first places it: one share, no more
	A2=150; A3=150; [ "${5:-}" = walk ] && { A2=$(( $(ent 2) + 150 )); A3=$(( $(ent 3) + 150 )); }
	[ "$R2" -lt "$A2" ] && [ "$R3" -lt "$A3" ] \
		&& ok "$1: after the sweep, the peers refused $R2 / $R3 copies as older (under $A2 / $A3)" \
		|| bad "$1: the peers refused $R2 / $R3 copies as older (not under $A2 / $A3) - the sweep re-sent what the push delivered"
	[ "${5:-}" = walk ] && steady "$1"
	G=$(gate)
	case "$G" in *'"clean": '[1-9]*) ok "$1: node 1's sweep rounds answered clean: $G";; *) bad "$1: no clean round on node 1: $G";; esac
	SH=$(short $2 3000)
	[ "$SH" = 0 ] && ok "$1: every one of 3,000 keys has its $2 copies" \
		|| bad "$1: $SH of 3,000 keys are short of their $2 copies"
	# 2: pushes to node 3 lost, then healed by the gated sweep
	echo "cut 127.0.22.1 rst" > "$D/cut3"; echo "cut 127.0.22.3 rst" > "$D/cut1"
	sleep 0.5
	F=$(fill 3000 3500); [ "$F" = 500 ] || bad "$1: stored $F of the 500"
	: > "$D/cut3"; : > "$D/cut1"
	i=0; while [ $i -lt 60 ]; do
		[ "$(short $2 3500)" = 0 ] && break
		sleep 2; i=$((i+2))
	done
	SH=$(short $2 3500)
	[ "$SH" = 0 ] && ok "$1: node 3 cut off for 500 writes, then healed: every one of 3,500 keys has its $2 copies after ${i} s - the gate sent what differed" \
		|| bad "$1: $SH of 3,500 keys still short of $2 copies after the heal - gate $(gate)"
	# gone before the next arm binds the same ports
	for p in $(cat "$D"/*.pid); do kill -9 "$p"; wait "$p"; done 2>/dev/null
	rm -rf "$D"; D=
}

run "eager" 3 "" "mode = eager"
run "spread K=2" 2 "mode = spread
replicas = 2
collections = c" "" walk
echo "sweepgatetest: $pass passed, $fail failed"
[ $fail -eq 0 ]
