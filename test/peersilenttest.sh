#!/bin/sh
# peersilenttest.sh - S536: a node serves nothing until READY, and a silent peer is never "cluster busy".
# For eager, store, shard, spread and proxy, a fleet of three under steady reads (misses and hits) on two
# survivors while the third restarts: no read is refused as busy (TRYAGAIN) and none waits on the
# returning node (pull_timeout_ms is 400, so a wait would show as a read over 250 ms); the survivors hear
# its READY at once.  Then the third is stopped (SIGSTOP): once its heartbeats are missed, a read whose
# only holder it is fails at once with -CLUSTERDOWN naming it (shard, proxy), a spread read takes the
# other holder, a store miss is answered without a wait and is not cached (the key held on the stopped
# node reads back once it answers), no read times out, a conditional write is still refused, and its
# next heartbeat after SIGCONT lets reads reach it again.
# Usage: test/peersilenttest.sh [./perfcached]
set -u
BIN=${1:-./perfcached}
D=$(mktemp -d /var/tmp/pcpsil.XXXXXX)
PIDS=""
trap 'for p in $PIDS; do kill -CONT "$p" 2>/dev/null; kill -9 "$p" 2>/dev/null; done; sleep 0.2; for p in $(pgrep -x perfcached 2>/dev/null); do grep -qa -- "$D" /proc/$p/cmdline 2>/dev/null && { kill -CONT "$p"; kill -9 "$p"; }; done; [ -n "${KEEP:-}" ] && echo "kept $D" || rm -rf "$D"' EXIT
trap 'exit 1' INT TERM
pass=0 fail=0
ok()  { pass=$((pass+1)); echo "  ok   $1"; }
bad() { fail=$((fail+1)); echo "  FAIL $1"; }
if "$BIN" -V 2>/dev/null | grep -q standalone; then
	echo "  SKIP the standalone edition refuses a [cluster] section"
	echo "peersilenttest: 0 passed, 0 failed, 1 skipped"; exit "${PC_SKIP_FAILS:-0}"
fi
for a in 1 2 3 4 5; do for n in 1 2 3; do for b in 295 296 297; do
	ss -ltn 2>/dev/null | grep -qE ":$b$a$n[[:space:]]" && { echo "peersilenttest: port $b$a$n already bound" >&2; exit 1; }
done; done; done

DRV=$D/drv.py
cat > "$DRV" <<'EOF'
import json, socket, sys, threading, time, urllib.request
def conn(port):
    s = socket.create_connection(("127.0.0.1", int(port)), 10); s.settimeout(20)
    return s, s.makefile("rb")
def cmd(sf, *a):
    s, f = sf
    out = b"*%d\r\n" % len(a)
    for x in a:
        x = x.encode() if isinstance(x, str) else x
        out += b"$%d\r\n%s\r\n" % (len(x), x)
    s.sendall(out)
    h = f.readline(); t, b = h[:1], h[1:].rstrip(b"\r\n")
    if t == b"+": return ("ok", b.decode())
    if t == b"-": return ("err", b.decode())
    if t == b":": return ("int", int(b))
    if t == b"$":
        n = int(b)
        return ("nil", None) if n < 0 else ("val", f.read(n + 2)[:-2].decode())
    return ("bad", h)
def classify(r):
    k, v = r
    if k == "val": return "val"
    if k == "nil": return "nil"
    if k == "err" and (v.startswith("TRYAGAIN") or "busy" in v): return "busy"
    if k == "err" and v.startswith("CLUSTERDOWN Hash slot not served (owner node "): return "down"
    return "other"
w = sys.argv[1]
if w == "stats":       # stats <http port> <python expr over r>
    try:
        r = json.loads(urllib.request.urlopen("http://127.0.0.1:%s/stats" % sys.argv[2], timeout=5).read())
        c = r.get("cluster") or {}
        print(eval(sys.argv[3]))
    except Exception as e:
        print("?")
elif w == "fill":      # fill <resp port> <prefix> <n>: SET p0..p(n-1) = v-<key>; prints refusals
    sf = conn(sys.argv[2]); bad = 0
    for i in range(int(sys.argv[4])):
        k = "%s%d" % (sys.argv[3], i)
        bad += cmd(sf, "SET", k, "v-" + k)[0] != "ok"
    print(bad)
elif w == "reads":     # reads <resp port> <prefix> <n>: one timed GET each, the classes and the slowest
    sf = conn(sys.argv[2]); cl = {}; mx = 0.0; nodes = set(); other = ""
    for i in range(int(sys.argv[4])):
        k = "%s%d" % (sys.argv[3], i)
        t = time.monotonic(); r = cmd(sf, "GET", k); dt = (time.monotonic() - t) * 1000
        mx = max(mx, dt); c = classify(r)
        if c == "val" and r[1] != "v-" + k: c = "other"
        cl[c] = cl.get(c, 0) + 1
        if c == "down": nodes.add(r[1].split("owner node ")[1].split()[0])
        if c == "other" and not other: other = str(r)[:80].replace(" ", "_")
    print("val=%d nil=%d down=%d busy=%d other=%d max_ms=%d nodes=%s first_other=%s" % (
        cl.get("val", 0), cl.get("nil", 0), cl.get("down", 0), cl.get("busy", 0), cl.get("other", 0),
        int(mx), ",".join(sorted(nodes)) or "-", other or "-"))
elif w == "one":       # one <resp port> <cmd...>: the raw reply
    print(cmd(conn(sys.argv[2]), *sys.argv[3:]))
elif w == "load":      # load <stop file> <resp port>...: GETs until the stop file appears
    stopf, ports = sys.argv[2], sys.argv[3:]
    lock = threading.Lock(); tot = {"n": 0, "busy": 0, "other": 0, "over": 0, "max": 0.0, "ex": ""}
    def run(port, idx):
        sf = conn(port); i = 0
        while True:
            try:
                open(stopf).close(); return
            except OSError:
                pass
            i += 1
            # four misses (a new key each time: no negative entry answers it) to one hit
            k = "h%d" % (i % 60) if i % 5 == 0 else "miss-%s-%d-%d" % (port, idx, i)
            t = time.monotonic()
            try:
                r = cmd(sf, "GET", k)
            except Exception as e:
                with lock: tot["other"] += 1; tot["ex"] = tot["ex"] or repr(e)[:60]
                time.sleep(0.05); sf = conn(port); continue
            dt = (time.monotonic() - t) * 1000; c = classify(r)
            with lock:
                tot["n"] += 1; tot["max"] = max(tot["max"], dt)
                if dt > 250: tot["over"] += 1
                if c == "busy": tot["busy"] += 1
                elif c == "other": tot["other"] += 1; tot["ex"] = tot["ex"] or str(r)[:60]
            time.sleep(0.005)
    th = [threading.Thread(target=run, args=(p, j)) for p in ports for j in range(2)]
    for t in th: t.start()
    for t in th: t.join()
    print("n=%d busy=%d other=%d over=%d max_ms=%d ex=%s" % (tot["n"], tot["busy"], tot["other"],
        tot["over"], int(tot["max"]), tot["ex"].replace(" ", "_") or "-"))
EOF
val() { echo "$1" | tr ' ' '\n' | sed -n "s/^$2=//p"; }

# node <arm> <n> <cluster lines> <collection lines>: 127.0.95.<arm><n>; native 295<a><n>,
# RESP 296<a><n>, HTTP 297<a><n>
node() {
	mkdir -p "$D/s$1$2/wal"
	cat > "$D/n$1$2.conf" <<EOF
[daemon]
workers = 2
log_level = notice
state_dir = $D/s$1$2
[memory]
arena_mb = 64
[secrets]
client = psil-client-secret
cluster = psil-cluster-secret
[listen]
tcp = 127.0.0.1:295$1$2
resp = 127.0.0.1:296$1$2
http = 127.0.0.1:297$1$2
plaintext = loopback
[cluster]
multicast = 239.255.95.$1:2959$1
advertise = 127.0.95.$1$2
pull_timeout_ms = 400
negative_ms = 5000
collections = 0
$3
[collection 0]
buckets_log2 = 10
$4
[wal]
dir = $D/s$1$2/wal
probe = no
fsync = everysec
save = off
EOF
	chmod 600 "$D/n$1$2.conf"
}
start() { # start <arm> <n>
	"$BIN" -f "$D/n$1$2.conf" >> "$D/n$1$2.log" 2>&1 &
	PIDS="$PIDS $!"
	eval "PID$1$2=\$!"
}
stats() { python3 "$DRV" stats 297$1$2 "$3"; }
formed() { # formed <arm>: all three READY, each seeing two peers
	i=0
	while [ $i -lt 300 ]; do
		r="$(stats $1 1 'r["state"]+str(c.get("peers_up"))') $(stats $1 2 'r["state"]+str(c.get("peers_up"))') $(stats $1 3 'r["state"]+str(c.get("peers_up"))')"
		[ "$r" = "ready2 ready2 ready2" ] && return 0
		sleep 0.2; i=$((i + 1))
	done
	echo "  arm $1: the fleet never formed: $r"
	return 1
}
stop_arm() {
	for p in $PIDS; do grep -qa -- "$D/n$1" /proc/$p/cmdline 2>/dev/null && { kill -CONT "$p"; kill -9 "$p"; }; done
	PIDS=""; sleep 0.3
}

# arm <a> <name> <cluster lines> <collection lines>
arm() {
	A=$1 NAME=$2
	for n in 1 2 3; do node $A $n "$3" "$4"; done
	for n in 1 2 3; do start $A $n; sleep 0.3; done
	formed $A || { bad "$NAME: the fleet did not form"; stop_arm $A; return; }
	sleep 2                              # one map everywhere before the fill
	# the member to restart and stop: not the master (its restart would be an election)
	M=3
	[ "$(stats $A 3 'c.get("role")')" = master ] && M=2
	S1=1; S2=$((5 - M))                  # the survivors: 1, and 2 or 3
	MID=$(stats $A $M 'c.get("node_id")')
	R=$(python3 "$DRV" fill 296$A$S1 h 60)
	[ "$R" = 0 ] && ok "$NAME: 60 keys written through node $S1" || bad "$NAME: the fill: $R refused"
	sleep 1

	# ---- the restart under steady reads on the survivors
	rm -f "$D/stop$A"
	python3 "$DRV" load "$D/stop$A" 296$A$S1 296$A$S2 > "$D/load$A.out" 2>&1 &
	LP=$!
	sleep 2
	kill -TERM "$(eval echo \$PID$A$M)"
	i=0; while [ $i -lt 200 ] && kill -0 "$(eval echo \$PID$A$M)" 2>/dev/null; do sleep 0.1; i=$((i+1)); done
	start $A $M
	# its READY, and when the survivors list it READY: told at once, not on a later beat
	i=0; while [ $i -lt 600 ] && [ "$(stats $A $M 'r["state"]')" != ready ]; do sleep 0.05; i=$((i+1)); done
	T0=$(date +%s%N)
	MID=$(stats $A $M 'c.get("node_id")')
	j=0; while [ $j -lt 60 ]; do
		[ "$(stats $A $S1 '[p["state"] for p in c.get("peers", []) if p["node"] == '"${MID:-0}"']')" = "['ready']" ] && break
		sleep 0.02; j=$((j+1))
	done
	T1=$(date +%s%N)
	LAG=$(( (T1 - T0) / 1000000 ))
	if [ $i -lt 600 ] && [ $j -lt 60 ] && [ $LAG -lt 700 ]; then
		ok "$NAME: node $MID READY again; node $S1 lists it READY $LAG ms after it said so (told at once, not on the next beat)"
	else
		bad "$NAME: node ${MID:-?} ready: $([ $i -lt 600 ] && echo yes || echo no); node $S1 lists it READY after $LAG ms (want under 700)"
	fi
	sleep 3
	: > "$D/stop$A"
	wait $LP
	L=$(cat "$D/load$A.out")
	N=$(val "$L" n); B=$(val "$L" busy); O=$(val "$L" over); X=$(val "$L" max_ms); E=$(val "$L" other)
	if [ "${N:-0}" -gt 200 ] 2>/dev/null && [ "$B" = 0 ] && [ "$O" = 0 ] && [ "$E" = 0 ]; then
		ok "$NAME: $N reads on the survivors across the restart: none busy, none over 250 ms (slowest $X ms)"
	else
		bad "$NAME: across the restart: $L - a read refused as busy or waiting on the returning node"
	fi
	formed $A || { bad "$NAME: the fleet did not re-form"; stop_arm $A; return; }
	MID=$(stats $A $M 'c.get("node_id")')

	# ---- the member stopped: its heartbeats stop, and nobody waits for it
	case $NAME in
	store|proxy) R=$(python3 "$DRV" fill 296$A$M o 30) ;;   # held on it alone
	*) R=$(python3 "$DRV" fill 296$A$S1 o 30) ;;
	esac
	[ "$R" = 0 ] || bad "$NAME: the second fill: $R refused"
	sleep 1
	T1S=$(stats $A $S1 'c.get("pull_timeouts")')
	kill -STOP "$(eval echo \$PID$A$M)"
	sleep 4                              # past peer_suspect_ms (2500) with a margin
	U=$(stats $A $S1 '[(p["unavailable"], p["unavailable_why"]) for p in c.get("peers", []) if p["node"] == '"$MID"']')
	[ "$U" = "[(True, 'silent')]" ] && ok "$NAME: node $S1's /stats: node $MID unavailable, its heartbeats stopped" \
		|| bad "$NAME: node $S1's /stats for the stopped node $MID: $U"
	R=$(python3 "$DRV" reads 296$A$S1 o 30)
	T2S=$(stats $A $S1 'c.get("pull_timeouts")')
	X=$(val "$R" max_ms)
	[ "$(val "$R" busy)" = 0 ] && [ "$(val "$R" other)" = 0 ] && [ "${X:-999}" -lt 200 ] && [ "$T2S" = "$T1S" ] &&
		ok "$NAME: 30 reads through node $S1 with node $MID stopped: none busy, the slowest $X ms, no pull timed out ($R)" ||
		bad "$NAME: reads with node $MID stopped: $R, pull_timeouts $T1S -> $T2S"
	case $NAME in
	shard)
		[ "$(val "$R" down)" -gt 0 ] && [ "$(val "$R" nil)" = 0 ] && [ "$(val "$R" nodes)" = "$MID" ] &&
			ok "shard: the stopped owner's keys fail at once with CLUSTERDOWN naming node $MID, the rest answer" ||
			bad "shard: the stopped owner's keys: $R (want down > 0 naming $MID, no nil)";;
	proxy)
		[ "$(val "$R" down)" = 30 ] && [ "$(val "$R" nodes)" = "$MID" ] &&
			ok "proxy: keys only the stopped node holds fail at once with CLUSTERDOWN naming node $MID" ||
			bad "proxy: keys held on the stopped node: $R (want 30 down naming $MID)"
		C=$(python3 "$DRV" one 296$A$S1 INCR "o-new-counter")
		case "$C" in *busy*) ok "proxy: an INCR of a new key with a holder silent is refused ($C), not placed";;
			*) bad "proxy: an INCR of a new key with node $MID silent: $C - a false absence would write";; esac;;
	spread)
		[ "$(val "$R" val)" = 30 ] &&
			ok "spread: every key answers from its other holder" || bad "spread: $R (want 30 values)";;
	store)
		[ "$(val "$R" nil)" = 30 ] &&
			ok "store: keys only the stopped node holds: a miss, no wait" || bad "store: $R (want 30 nil)";;
	esac
	kill -CONT "$(eval echo \$PID$A$M)"
	# its next heartbeat ends the mark: the reads reach it again within a beat and a half
	T0=$(date +%s%N); R=""
	i=0; while [ $i -lt 30 ]; do
		R=$(python3 "$DRV" reads 296$A$S1 o 30)
		[ "$(val "$R" val)" = 30 ] && break
		sleep 0.1; i=$((i+1))
	done
	LAG=$(( ($(date +%s%N) - T0) / 1000000 ))
	[ "$(val "$R" val)" = 30 ] && [ $LAG -lt 2000 ] &&
		ok "$NAME: SIGCONT - every key answers again through node $S1 after $LAG ms$( [ $NAME = store ] && echo ': the misses were never cached')" ||
		bad "$NAME: after SIGCONT: $R after $LAG ms (want 30 values within 2000 ms)"
	stop_arm $A
}

arm 1 eager "mode = eager" "pull = 1"
arm 2 store "mode = store" "pull = 1"
arm 3 shard "mode = shard" ""
arm 4 spread "mode = spread
replicas = 2" "pull = 1"
arm 5 proxy "mode = proxy" ""

echo "peersilenttest: $pass passed, $fail failed"
[ $fail -eq 0 ]
