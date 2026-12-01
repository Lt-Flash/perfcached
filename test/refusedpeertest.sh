#!/bin/sh
# refusedpeertest.sh - a node the fleet refuses (its interchange config differs) cannot move the fleet's
# mastership, takes none of its own while it hears the fleet's master (a second master is a split
# fleet), and both sides raise cluster.peer_refused naming the other - over a multicast group and over
# unicast seeds alike.  Then a collection dropped at runtime leaves no name behind in the digest a
# 0.7.5 peer compares: a restarted member rejoins.  Usage: test/refusedpeertest.sh [./perfcached]
set -u
PYTHONPATH=$(cd "$(dirname "$0")" && pwd)${PYTHONPATH:+:$PYTHONPATH}; export PYTHONPATH
BIN=${1:-./perfcached}
D=$(mktemp -d /var/tmp/pcrp.XXXXXX)
trap 'kill -9 $(cat "$D"/*.pid 2>/dev/null) 2>/dev/null; rm -rf "$D"' EXIT
trap 'exit 1' INT TERM
pass=0 fail=0
ok()  { pass=$((pass+1)); echo "  ok   $1"; }
bad() { fail=$((fail+1)); echo "  FAIL $1"; }
MC=239.255.77.97
MP=17197
UP=17198
for p in 17371 17372 17373; do
	ss -ltn 2>/dev/null | grep -qE ":$p[[:space:]]" && { echo "refusedpeertest: port $p already bound" >&2; exit 1; }
done
TR=mcast
conf() { # conf <n> <wal: 1|0>
	mkdir -p "$D/s$1/wal"
	cat > "$D/n$1.conf" <<EOF
[daemon]
workers = 2
log_level = notice
state_dir = $D/s$1
allow_create = yes
[memory]
arena_mb = 64
[secrets]
client = rp-client-secret
cluster = rp-cluster-secret
enable = rp-enable-secret
[listen]
tcp = 127.0.0.1:1737$1
plaintext = loopback
[cluster]
$( [ $TR = mcast ] && echo "multicast = $MC:$MP" || printf 'discovery = unicast\nport = %s\nseeds = 127.0.15.1,127.0.15.2,127.0.15.3\n' $UP )
advertise = 127.0.15.$1
mode = eager
collections = c
[collection c]
buckets_log2 = 12
EOF
	[ "$2" = 1 ] && cat >> "$D/n$1.conf" <<EOF
[wal]
dir = $D/s$1/wal
probe = no
fsync = everysec
segment_mb = 8
segments = 4
save = off
EOF
	chmod 600 "$D/n$1.conf"
}
start() {
	: > "$D/n$1.log"
	env $SENV "$BIN" -f "$D/n$1.conf" >> "$D/n$1.log" 2>&1 &
	echo $! > "$D/n$1.pid"
	i=0
	while [ $i -lt 150 ]; do
		grep -q "perfcached ready" "$D/n$1.log" && return 0
		kill -0 "$(cat "$D/n$1.pid")" 2>/dev/null || break
		sleep 0.1; i=$((i+1))
	done
	echo "node $1 did not start: $(tail -2 "$D/n$1.log" | tr '\n' ' ')"; return 1
}
st() { # st <n>: "role node mapterm peers unadmitted"
	printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"stats"}' | timeout 10 python3 -c '
import json, socket, sys, pcnative
try:
    s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=5); f = pcnative.wrap(s)
    f.write(sys.stdin.read().encode()); f.flush()
    c = json.loads(f.readline())["result"]["cluster"]; m = c["map"]
    print(c.get("role"), c.get("master_id", c.get("master", "?")), m.get("term"), c.get("peers_up"), m.get("unadmitted", "-"))
except Exception: print("? ? ? ? ?")' "1737$1" 2>/dev/null || echo "? ? ? ? ?"; }
w() { echo "$1" | cut -d' ' -f"$2"; }
rdy() { # rdy <n>: the node's state
	printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"stats"}' | timeout 10 python3 -c '
import json, socket, sys, pcnative
try:
    s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=5); f = pcnative.wrap(s)
    f.write(sys.stdin.read().encode()); f.flush()
    print(json.loads(f.readline())["result"].get("state"))
except Exception: print("?")' "1737$1" 2>/dev/null || echo "?"; }

# al <n> <key>: the text of alert <key> active on node <n>, "" when none; rf <n>: /stats cluster.refused
al() { printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"stats"}' | timeout 10 python3 -c '
import json, socket, sys, pcnative
try:
    s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=5); f = pcnative.wrap(s)
    f.write(sys.stdin.read().encode()); f.flush()
    r = json.loads(f.readline())["result"]
    print(" ".join(a.get("text", "") for a in (r.get("alerts") or {}).get("active", []) if a.get("key") == sys.argv[2]))
except Exception: print("")' "1737$1" "$2" 2>/dev/null; }
rf() { printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"stats"}' | timeout 10 python3 -c '
import json, socket, sys, pcnative
try:
    s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=5); f = pcnative.wrap(s)
    f.write(sys.stdin.read().encode()); f.flush()
    print(" ".join("%s%s" % (x["addr"].split(":")[0], "+master" if x["master"] else "") for x in json.loads(f.readline())["result"]["cluster"].get("refused", [])))
except Exception: print("?")' "1737$1" 2>/dev/null; }
priv() { python3 - "1737$1" "$2" "$3" <<'PY'
import json, pcnative, socket, sys
f = pcnative.wrap(socket.create_connection(("127.0.0.1", int(sys.argv[1])), timeout=30))
for i, (m, p) in enumerate([("enable", {"secret": "rp-enable-secret"}), (sys.argv[2], json.loads(sys.argv[3]))]):
    f.write((json.dumps({"jsonrpc": "2.0", "id": i, "method": m, "params": p}) + "\n").encode()); f.flush()
    last = f.readline().decode().strip()
print(last)
PY
}
stop() { kill -TERM "$(cat "$D/n$1.pid")" 2>/dev/null; i=0; while [ $i -lt 100 ] && kill -0 "$(cat "$D/n$1.pid")" 2>/dev/null; do sleep 0.1; i=$((i+1)); done; kill -9 "$(cat "$D/n$1.pid")" 2>/dev/null; rm -f "$D/n$1.pid"; }

# node 1 compares by the digest of every collection name, as a 0.7.5 member does (the last section)
run_case() {
TR=$1
PT=$MP; [ $TR = unicast ] && PT=$UP
rm -rf "$D"/s1 "$D"/s2 "$D"/s3
SENV=PERFCACHED_TEST_FULL_DIGEST=1
conf 1 1; conf 2 1; conf 3 0
start 1 || { bad "$TR: node 1 did not start"; return; }
SENV=
sleep 1; start 2 || { bad "$TR: node 2 did not start"; return; }
i=0; while [ $i -lt 40 ]; do [ "$(w "$(st 1)" 4)" = 1 ] && [ "$(w "$(st 2)" 4)" = 1 ] && break; sleep 0.5; i=$((i+1)); done
# peers_up counts a joiner still CONNECTING: then up to 30 s for both to be ready
i=0; while [ $i -lt 60 ] && [ "$(rdy 1)$(rdy 2)" != readyready ]; do sleep 0.5; i=$((i+1)); done
A=$(st 1); B=$(st 2)
M0=""; [ "$(w "$A" 1)" = master ] && M0=1; [ "$(w "$B" 1)" = master ] && M0=2
T0=$(w "$A" 3)
[ -n "$M0" ] && [ "$T0" = "$(w "$B" 3)" ] || { bad "$TR: the fleet did not form ('$A' | '$B')"; return; }
echo "  $TR: fleet formed: master node $M0, map term $T0"

start 3 || { bad "$TR: node 3 did not start"; return; }
changes=0 maxterm=$T0 s3peers=0 s3master=0
i=0
while [ $i -lt 15 ]; do
	sleep 2
	A=$(st 1); B=$(st 2); C3=$(st 3)
	m=""; [ "$(w "$A" 1)" = master ] && m=1; [ "$(w "$B" 1)" = master ] && m="${m}2"
	[ "$m" = "$M0" ] || changes=$((changes + 1))
	for t in "$(w "$A" 3)" "$(w "$B" 3)"; do [ "$t" -gt "$maxterm" ] 2>/dev/null && maxterm=$t; done
	[ "$(w "$C3" 4)" = 0 ] || s3peers=$((s3peers + 1))
	[ "$(w "$C3" 1)" = master ] && s3master=$((s3master + 1))
	i=$((i + 1))
done
SD=$(cat "$D/n1.log" "$D/n2.log" | grep -c "stepping down")
[ $changes = 0 ] && [ "$maxterm" = "$T0" ] && [ "$SD" = 0 ] \
	&& ok "$TR: 30 s beside a refused node: the fleet kept master node $M0 and map term $T0, and never stepped down" \
	|| bad "$TR: the refused node moved the fleet: $changes sample(s) with another master, term $T0 -> $maxterm, $SD step-down line(s)"
[ $s3peers = 0 ] && ok "$TR: the refused node stayed alone (0 peers in every sample): $(st 3)" \
	|| bad "$TR: the refused node was seen with peers in $s3peers sample(s)"
# the split: before 0.7.5.2 the refused node founded a fleet of its own beside the live one (prod 12-01)
[ $s3master = 0 ] && grep -q "not taking mastership - .* is a master of this cluster that this node refuses" "$D/n3.log" \
	&& ok "$TR: the refused node took no mastership while it heard the fleet's master, and said why" \
	|| bad "$TR: the refused node was master in $s3master of 15 samples - a second master, the fleet split; $(grep -c 'not taking mastership' "$D/n3.log") 'not taking' line(s)"
UA=$(w "$(st 1)" 5); UB=$(w "$(st 2)" 5)
[ "$UA" = 0 ] && [ "$UB" = 0 ] \
	&& ok "$TR: and so it published no map (map.unadmitted 0 / 0)" \
	|| bad "$TR: map.unadmitted $UA / $UB - the refused node published maps, so it was a master"
A1=$(al 1 cluster.peer_refused); A2=$(al 2 cluster.peer_refused); A3=$(al 3 cluster.peer_refused)
case "$A1|$A2" in *127.0.15.3*) ok "$TR: the fleet raises cluster.peer_refused naming the refused node: $(echo "$A1$A2" | cut -c1-120)";;
	*) bad "$TR: no cluster.peer_refused naming 127.0.15.3 on node 1 or 2: '$A1' '$A2'";; esac
case "$A3" in "FLEET SPLIT"*"127.0.15.$M0:$PT master"*) ok "$TR: the refused node raises it too, as FLEET SPLIT naming the master: $(echo "$A3" | cut -c1-120)";;
	*) bad "$TR: node 3's cluster.peer_refused: '$A3' (want FLEET SPLIT naming 127.0.15.$M0 as master)";; esac
R3=$(rf 3)
case " $R3 " in *" 127.0.15.$M0+master "*) ok "$TR: /stats cluster.refused on node 3: $R3";;
	*) bad "$TR: /stats cluster.refused on node 3: '$R3' (want 127.0.15.$M0+master)";; esac
L=$(grep -h "our full interchange config" "$D/n1.log" "$D/n2.log" | head -1)
case "$L" in *"wal=on"*"MATCH"*)
	ok "$TR: S242: the refusal names our WAL posture and says mode and eager match: $(echo "$L" | sed 's/.*REFUSING peer //' | cut -c1-90)...";;
	*) bad "$TR: S242: the refusal line does not name the WAL posture or the match: '$(grep -h "REFUSING" "$D/n1.log" "$D/n2.log" | head -1 | cut -c1-160)'";; esac
stop 3

# a collection created and dropped at runtime: node 1 (comparing as 0.7.5 does) must not keep its name
# in the digest - a restarted node 2 rejoins.  Before 0.7.5.2 node 1 refused it for good (prod 12-01)
R=$(priv 1 create '{"col": "d", "buckets_log2": 8}')
case "$R" in *'"created":true'*|*'"created": true'*) ;; *) bad "$TR: create d refused: $R";; esac
sleep 3
R=$(priv 1 drop '{"col": "d", "force": true}')
case "$R" in *'"dropped":true'*|*'"dropped": true'*) ;; *) bad "$TR: drop d refused: $R";; esac
sleep 3
L1=$(wc -l < "$D/n1.log")
stop 2; start 2 || { bad "$TR: node 2 did not restart"; return; }
i=0; while [ $i -lt 60 ] && { [ "$(w "$(st 1)" 4)" != 1 ] || [ "$(w "$(st 2)" 4)" != 1 ]; }; do sleep 0.5; i=$((i+1)); done
RF=$(tail -n +$((L1 + 1)) "$D/n1.log" | grep -c "REFUSING peer 127.0.15.2")
[ "$(w "$(st 1)" 4)" = 1 ] && [ "$(w "$(st 2)" 4)" = 1 ] && [ "$RF" = 0 ] \
	&& ok "$TR: after a runtime create and drop, a restarted member rejoins a node comparing as 0.7.5 does" \
	|| bad "$TR: the restarted member was refused: peers $(w "$(st 1)" 4) / $(w "$(st 2)" 4), $RF REFUSING line(s) on node 1: $(tail -n +$((L1 + 1)) "$D/n1.log" | grep -m1 'our full interchange' | sed 's/.*collections=//' | cut -c1-80)"
stop 1; stop 2
}

run_case mcast
run_case unicast
echo "refusedpeertest: $pass passed, $fail failed"
[ $fail -eq 0 ]
