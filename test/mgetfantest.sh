#!/bin/sh
# mgetfantest.sh - an mget across owners: the asked node reads what it holds and looks up the rest
# at once under one deadline.  A key no ready node answered (S536, the operator 12-12: "mget per
# mode: nil for eager/store, unavailable for shard") is nil under eager and store - never cached,
# so it reads back once its node answers - and under shard, proxy and spread (all of a key's
# holders silent) fails the whole mget "owner unavailable (node N)", at once when N is known silent.
set -u
PYTHONPATH=$(cd "$(dirname "$0")" && pwd)${PYTHONPATH:+:$PYTHONPATH}; export PYTHONPATH
BIN=${1:-./perfcached}
EX=${2:-./mgetextest}
D=$(mktemp -d /var/tmp/pcmgf.XXXXXX)
PIDS=""
trap 'for p in $PIDS; do grep -qa -- "$D" /proc/$p/cmdline 2>/dev/null && { kill -CONT "$p"; kill -9 "$p"; }; done; rm -rf "$D"' EXIT
trap 'exit 1' INT TERM   # a TERM trap that returns lets the script run on
pass=0 fail=0
ok()  { pass=$((pass+1)); echo "  ok   $1"; }
bad() { fail=$((fail+1)); echo "  FAIL $1"; }
PT=300                                  # pull_timeout_ms

DRV="$D/drv.py"
cat > "$DRV" <<'EOF'
# drv.py fill|nmget|rmget|rpipe|rgets|cstat|ent|state <port> ...: native and RESP fill,
# MGET and pipelining probes, each printing KEY=VALUE fields
import json, pcnative, socket, sys, time

def keys(prefix, n, m, absent="zz"):
    return ["%s%03d" % (prefix, i) for i in range(n)] + \
           ["%s%04d" % (absent, i) for i in range(m)]

def native(port):
    s = socket.create_connection(("127.0.0.1", int(port)), timeout=10)
    return pcnative.wrap(s)

def call(f, method, **p):
    f.write(json.dumps({"jsonrpc": "2.0", "id": 1, "method": method,
        "params": p}).encode() + b"\n"); f.flush()
    return json.loads(f.readline())

class R:
    def __init__(s, port):
        s.f = socket.create_connection(("127.0.0.1", int(port)), timeout=10).makefile("rwb")
    def send(s, *cmds):
        b = b""
        for a in cmds:
            b += ("*%d\r\n" % len(a)).encode()
            for x in a:
                b += ("$%d\r\n%s\r\n" % (len(x), x)).encode()
        s.f.write(b); s.f.flush()
    def reply(s):
        l = s.f.readline().decode("latin1").rstrip("\r\n")
        if l.startswith("$"):
            n = int(l[1:])
            return None if n < 0 else s.f.read(n + 2)[:-2].decode("latin1")
        if l.startswith("*"):
            return [s.reply() for _ in range(int(l[1:]))]
        return l

w = sys.argv[1]
if w == "fill":
    f = native(sys.argv[2]); st = 0
    for i in range(int(sys.argv[4]), int(sys.argv[5])):
        k = "%s%03d" % (sys.argv[3], i)
        st += bool((call(f, "set", col="0", key=k, value="v-" + k).get("result") or {}).get("stored"))
    print(st)
elif w == "nmget":
    ks = keys(sys.argv[3], int(sys.argv[4]), int(sys.argv[5]), *sys.argv[6:7])
    f = native(sys.argv[2]); t0 = time.time()
    r = call(f, "mget", col="0", keys=ks)
    ms = int((time.time() - t0) * 1000)
    if "result" not in r:
        print("err=%s ms=%d" % ((r.get("error") or {}).get("message", r), ms)); sys.exit()
    v = r["result"]["values"]; fo = ab = un = bd = 0
    for k, e in zip(ks, v):
        if e.get("found"):
            fo += 1; bd += e.get("value") != "v-" + k
        elif e.get("unanswered"):
            un += 1
        else:
            ab += 1
    bd += len(v) != len(ks)
    print("found=%d absent=%d unanswered=%d bad=%d ms=%d" % (fo, ab, un, bd, ms))
elif w == "rmget":
    ks = keys(sys.argv[3], int(sys.argv[4]), int(sys.argv[5]), *sys.argv[6:7])
    c = R(sys.argv[2]); t0 = time.time()
    c.send(["MGET"] + ks); r = c.reply()
    ms = int((time.time() - t0) * 1000)
    if not isinstance(r, list):
        print("err=%s ms=%d" % (r, ms)); sys.exit()
    fo = sum(1 for k, x in zip(ks, r) if x == "v-" + k)
    nil = sum(1 for x in r if x is None)
    print("found=%d nil=%d bad=%d ms=%d" % (fo, nil, len(ks) - fo - nil, ms))
elif w == "rpipe":
    ks = keys(sys.argv[3], int(sys.argv[4]), 0)
    c = R(sys.argv[2]); c.send(["MGET"] + ks, ["PING"])
    a = c.reply(); b = c.reply()
    first = "array%d" % sum(1 for k, x in zip(ks, a) if x == "v-" + k) if isinstance(a, list) else a
    print("first=%s second=%s" % (first, b))
elif w == "rgets":
    ks = keys(sys.argv[3], int(sys.argv[4]), 0)
    c = R(sys.argv[2]); c.send(*([["GET", k] for k in ks] + [["PING"]]))
    rs = [c.reply() for _ in range(len(ks) + 1)]
    n = 0
    for k, x in zip(ks, rs):
        if x != "v-" + k:
            break
        n += 1
    print("inorder=%d last=%s" % (n, rs[-1]))
elif w == "cstat":
    print((call(native(sys.argv[2]), "stats")["result"].get("cluster") or {}).get(sys.argv[3], "missing"))
elif w == "state":
    try:
        r = call(native(sys.argv[2]), "stats")["result"]
        print("%s/%s" % ((r.get("cluster") or {}).get("peers_up"), r.get("state")))
    except Exception as e:
        print("down/%s" % type(e).__name__)
elif w == "peers":     # peers <port>: each peer as node 1 sees it, for a failure's record
    try:
        r = call(native(sys.argv[2]), "stats")["result"]
        c = r.get("cluster") or {}
        print("node=%s state=%s master=%s" % (c.get("node"), r.get("state"), c.get("master")))
        for q in c.get("peers", []):
            print("  peer node=%s up=%s state=%s unavailable=%s unavailable_why=%s "
                  "unavailable_until_ms=%s pull_unanswered=%s degraded=%s beats_lost_pct=%s "
                  "answers_lost_pct=%s degraded_verdict=%s" % tuple(q.get(f) for f in (
                  "node", "up", "state", "unavailable", "unavailable_why", "unavailable_until_ms",
                  "pull_unanswered", "degraded", "beats_lost_pct", "answers_lost_pct",
                  "degraded_verdict")))
    except Exception as e:
        print("stats failed: %r" % e)
elif w == "ent":
    r = call(native(sys.argv[2]), "stats", col="0")["result"]
    print(r["collections"][0]["entries"])
EOF
val() { echo "$1" | tr ' ' '\n' | sed -n "s/^$2=//p"; }

# node <arm> <n> <cluster lines> <collection lines> - 127.0.91.<arm><n>,
# port 169<arm><n>
node() {
	cat > "$D/n$1$2.conf" <<EOF
[daemon]
workers = 2
log_level = notice
[memory]
arena_mb = 64
[secrets]
client = mgf-client-secret
cluster = mgf-cluster-secret
[listen]
tcp = 127.0.0.1:169$1$2
plaintext = loopback
[cluster]
multicast = 239.255.91.$1:1797$1
advertise = 127.0.91.$1$2
pull_timeout_ms = $PT
collections = 0
$3
[collection 0]
buckets_log2 = 10
$4
EOF
}
start() { # start <arm> <n>
	: > "$D/n$1$2.log"
	"$BIN" -f "$D/n$1$2.conf" > "$D/n$1$2.log" 2>&1 &
	PIDS="$PIDS $!"
	eval "PID$1$2=\$!"
	i=0
	while [ $i -lt 100 ]; do
		grep -q "perfcached ready" "$D/n$1$2.log" 2>/dev/null && return 0
		sleep 0.1; i=$((i + 1))
	done
	echo "node $1$2 did not start: $(grep -E "ERROR" "$D/n$1$2.log" | tail -1 | cut -c1-160)"
	return 1
}
fleet() { # fleet <arm> <cluster lines> [<collection lines>]
	for n in 1 2 3; do node "$1" $n "$2" "${3:-}"; done
	for n in 1 2 3; do start "$1" $n || return 1; done
	# a node takes data only once READY (a joiner recovers first, and its
	# peers' pulls wait on it), and each must see the other two
	i=0
	while [ $i -lt 150 ]; do
		r="$(python3 "$DRV" state 169${1}1) $(python3 "$DRV" state 169${1}2) $(python3 "$DRV" state 169${1}3)"
		[ "$r" = "2/ready 2/ready 2/ready" ] && return 0
		sleep 0.2; i=$((i + 1))
	done
	echo "  arm $1: the fleet never formed: $r"
	return 1
}
stop_arm() {
	for p in $PIDS; do grep -qa -- "$D/n$1" /proc/$p/cmdline 2>/dev/null && { kill -CONT "$p"; kill -9 "$p"; }; done
	PIDS=""; sleep 0.3
}

# ---- shard ---------------------------------------------------------------
if fleet 1 "mode = shard"; then
	S=$(python3 "$DRV" fill 16911 sk 0 60)
	E1=$(python3 "$DRV" ent 16911); E2=$(python3 "$DRV" ent 16912); E3=$(python3 "$DRV" ent 16913)
	[ "$S" = 60 ] && [ $((E1 + E2 + E3)) = 60 ] && [ "$E1" -lt 60 ] && [ "$E3" -gt 0 ] &&
		ok "shard: 60 written through node 1, held $E1 / $E2 / $E3 - $((60 - E1)) on other nodes" ||
		bad "shard: the fill: stored $S, held $E1 / $E2 / $E3"
	R=$(python3 "$DRV" nmget 16911 sk 60 5)
	[ "$(val "$R" found)" = 60 ] && [ "$(val "$R" absent)" = 5 ] && [ "$(val "$R" unanswered)" = 0 ] && [ "$(val "$R" bad)" = 0 ] &&
		ok "A. native mget through node 1: 60 found (exact), 5 absent ($(val "$R" ms) ms)" ||
		bad "A. native mget: $R"
	R=$(python3 "$DRV" rmget 16911 sk 60 5)
	[ "$(val "$R" found)" = 60 ] && [ "$(val "$R" nil)" = 5 ] && [ "$(val "$R" bad)" = 0 ] &&
		ok "B. RESP MGET: the 60 values and 5 nils, in order" || bad "B. RESP MGET: $R"
	R=$(python3 "$DRV" rpipe 16911 sk 60)
	[ "$R" = "first=array60 second=+PONG" ] &&
		ok "C. MGET then PING in one write: the array first, then +PONG" || bad "C. pipeline order: $R"
	R=$(python3 "$DRV" rgets 16911 sk 60)
	[ "$R" = "inorder=60 last=+PONG" ] &&
		ok "C. S332: 60 GETs ($((60 - E1)) waiting on other nodes) and a PING in one write: every value in order, PING last" ||
		bad "C. S332, GETs then PING in one write: $R"
	R=$("$EX" 16911 0 sk 60 5)
	[ "$(echo "$R" | cut -d'|' -f1 | tr -s ' ')" = "mget rc=0 kind=0 found=60 bad=0 " ] &&
		echo "$R" | grep -q "ex rc=0 found=60 absent=5 unanswered=0 bad=0" &&
		ok "D. libperfd: perfd_mget 60 found; perfd_mget_ex 60 found, 5 absent" || bad "D. libperfd: $R"
	F0=$(python3 "$DRV" cstat 16911 mget_fanout)
	[ "${F0:-0}" != missing ] && [ "${F0:-0}" -ge 4 ] &&
		ok "the node counted $F0 mgets that waited on other nodes" || bad "mget_fanout: $F0"
	R=$(python3 "$DRV" nmget 16911 cp 0 1600 cp)
	RF=$(python3 "$DRV" cstat 16911 mget_refused)
	case "$R" in "err=mget needs more than 1000 remote lookups - split it "*)
		[ "$RF" = 1 ] && ok "E. 1,600 keys, over 1,000 on other nodes: refused by name, counted" ||
			bad "E. refused, but mget_refused = $RF";;
		*) bad "E. the cap: $R";; esac

	# F: node 3 frozen - still a member for seconds, answering nothing.  Its keys only it can hold:
	# the whole mget fails naming it - after one pull_timeout_ms the first time, at once after
	N3=$(python3 "$DRV" cstat 16913 node)
	kill -STOP "$PID13"
	T0=$(date +%s%N)
	RN=$(python3 "$DRV" nmget 16911 sk 60 0)
	RR=$(python3 "$DRV" rmget 16911 sk 60 0)
	RX=$("$EX" 16911 0 sk 60 0)
	T1=$(date +%s%N)
	kill -CONT "$PID13"
	echo "  (node 3 = node $N3 frozen for $(( (T1 - T0) / 1000000 )) ms; it holds $E3 of the keys)"
	case "$RN" in "err=owner unavailable (node $N3) "*)
		[ "$(val "$RN" ms)" -lt $((PT * 2)) ] &&
			ok "F. native: the whole mget fails 'owner unavailable (node $N3)', no values beside it ($(val "$RN" ms) ms, pull_timeout_ms $PT)" ||
			bad "F. native failed as unavailable, but in $(val "$RN" ms) ms - pull_timeout_ms is $PT";;
		*) bad "F. native with node 3 frozen: $RN (want: err=owner unavailable (node $N3))";; esac
	case "$RR" in "err=-CLUSTERDOWN Hash slot not served (owner node $N3 unavailable) "*)
		[ "$(val "$RR" ms)" -lt "$PT" ] &&
			ok "F. RESP, node $N3 now known silent: -CLUSTERDOWN naming it, at once ($(val "$RR" ms) ms), not -TRYAGAIN" ||
			bad "F. RESP -CLUSTERDOWN, but in $(val "$RR" ms) ms - node $N3 was known silent, so no wait";;
		*) bad "F. RESP with node 3 frozen: $RR (want: -CLUSTERDOWN ... (owner node $N3 unavailable))";; esac
	echo "$RX" | grep -q "^mget rc=-1 kind=11 found=0 bad=0 | ex rc=-1 found=0 absent=0 unanswered=0 bad=0 ekind=11 | owner unavailable (node $N3)" &&
		ok "F. libperfd: perfd_mget and perfd_mget_ex fail PERFD_E_UNAVAILABLE naming node $N3" ||
		bad "F. libperfd with node 3 frozen: $RX"
	U=$(python3 "$DRV" cstat 16911 mget_unanswered)
	[ "${U:-0}" != missing ] && [ "${U:-0}" -ge 3 ] && ok "F. counted: mget_unanswered $U" || bad "F. mget_unanswered: $U"
	i=0; R=""
	while [ $i -lt 30 ]; do
		R=$(python3 "$DRV" nmget 16911 sk 60 0)
		[ "$(val "$R" found)" = 60 ] && break
		sleep 0.2; i=$((i + 1))
	done
	[ "$(val "$R" found)" = 60 ] && [ "$(val "$R" bad)" = 0 ] &&
		ok "F. node 3 answering again: all 60 found" || bad "F. after node 3 came back: $R"
else
	bad "shard: the fleet did not start"
fi
stop_arm 1

# ---- store ---------------------------------------------------------------
if fleet 2 "mode = store
max_pending = 64
negative_ms = 60000" "pull = 1"; then
	S=$(( $(python3 "$DRV" fill 16921 st 0 10) + $(python3 "$DRV" fill 16922 st 10 20) + $(python3 "$DRV" fill 16923 st 20 30) ))
	E1=$(python3 "$DRV" ent 16921)
	[ "$S" = 30 ] && [ "$E1" = 10 ] && ok "store: 10 written through each node, node 1 holds its own $E1" ||
		bad "store: the fill: stored $S, node 1 holds $E1"
	R=$(python3 "$DRV" nmget 16921 st 30 3)
	F1=$(python3 "$DRV" cstat 16921 mget_fanout)
	R2=$(python3 "$DRV" rmget 16921 st 30 0)
	F2=$(python3 "$DRV" cstat 16921 mget_fanout)
	[ "$(val "$R" found)" = 30 ] && [ "$(val "$R" absent)" = 3 ] && [ "$(val "$R" bad)" = 0 ] &&
		ok "store: through node 1 all 30 found, 3 absent" || bad "store: native mget: $R"
	[ "$(val "$R2" found)" = 30 ] && [ "$F2" = "$F1" ] &&
		ok "store: asked again, all 30 answered from node 1's copies - nobody asked (mget_fanout stays $F1)" ||
		bad "store: the second mget: $R2, mget_fanout $F1 -> $F2"
	# S536: node 3 frozen - its keys are nil beside node 2's values, and that miss is not
	# cached (negative_ms is 60 s here): once node 3 answers again the same mget reads them
	S2=$(( $(python3 "$DRV" fill 16922 su 0 5) + $(python3 "$DRV" fill 16923 su 5 10) ))
	kill -STOP "$PID23"
	RR=$(python3 "$DRV" rmget 16921 su 10 0)
	RN=$(python3 "$DRV" nmget 16921 su 10 0)
	kill -CONT "$PID23"
	[ "$S2" = 10 ] && [ "$(val "$RR" found)" = 5 ] && [ "$(val "$RR" nil)" = 5 ] && [ "$(val "$RR" bad)" = 0 ] &&
		[ "$(val "$RR" ms)" -lt $((PT * 2)) ] &&
		ok "store, node 3 frozen: RESP MGET gives node 2's 5 values and 5 nils, not -TRYAGAIN ($(val "$RR" ms) ms)" ||
		bad "store, node 3 frozen: stored $S2, RESP MGET $RR"
	[ "$(val "$RN" found)" = 5 ] && [ "$(val "$RN" absent)" = 5 ] && [ "$(val "$RN" unanswered)" = 0 ] &&
		[ "$(val "$RN" ms)" -lt "$PT" ] &&
		ok "store, node 3 known silent: native mget 5 found, 5 nil, none flagged, at once ($(val "$RN" ms) ms)" ||
		bad "store, node 3 known silent: native mget $RN"
	i=0; R=""
	while [ $i -lt 30 ]; do
		R=$(python3 "$DRV" rmget 16921 su 10 0)
		[ "$(val "$R" found)" = 10 ] && break
		sleep 0.2; i=$((i + 1))
	done
	[ "$(val "$R" found)" = 10 ] && [ "$(val "$R" bad)" = 0 ] &&
		ok "store, node 3 answering again: all 10 read - its nils were not cached" ||
		bad "store, after node 3 came back (negative_ms 60 s): $R - the unconfirmed misses were cached"
	kill -STOP "$PID22" "$PID23"
	R=$(python3 "$DRV" rmget 16921 st 0 60 sg)
	R2=$(python3 "$DRV" rmget 16921 st 0 40 sh)
	kill -CONT "$PID22" "$PID23"
	case "$R" in "err=-TRYAGAIN mget: the cluster's pending table is busy - retry, or split the mget "*)
		ok "store: 60 lookups, 64 pending slots, peers frozen: refused -TRYAGAIN, a quarter kept for everything else ($(val "$R" ms) ms)";;
		*) bad "store: the pending-slot guard: $R";; esac
	[ "$(val "$R2" found)" = 0 ] && [ "$(val "$R2" nil)" = 40 ] && [ "$(val "$R2" bad)" = 0 ] &&
		ok "store: 40 lookups fit beside the reserve: taken, and 40 nils with the peers frozen, not -TRYAGAIN" ||
		bad "store: 40 lookups with the peers frozen: $R2"
else
	bad "store: the fleet did not start"
fi
stop_arm 2

# ---- proxy ---------------------------------------------------------------
if fleet 3 "mode = proxy"; then
	S=$(( $(python3 "$DRV" fill 16931 px 0 10) + $(python3 "$DRV" fill 16932 px 10 20) + $(python3 "$DRV" fill 16933 px 20 30) ))
	E1=$(python3 "$DRV" ent 16931)
	R=$(python3 "$DRV" nmget 16931 px 30 2)
	R2=$(python3 "$DRV" nmget 16931 px 30 0)
	[ "$S" = 30 ] && [ "$E1" -lt 30 ] && [ "$(val "$R" found)" = 30 ] && [ "$(val "$R" absent)" = 2 ] && [ "$(val "$R" bad)" = 0 ] &&
		ok "proxy: node 1 holds $E1 of 30; through it all 30 found, 2 absent" ||
		bad "proxy: stored $S, node 1 holds $E1, mget $R"
	[ "$(val "$R2" found)" = 30 ] && ok "proxy: again, the locator steering: all 30 found" || bad "proxy: the second mget: $R2"
	# S536: the holder the locator names is the only one - frozen, the mget fails naming it
	E3=$(python3 "$DRV" ent 16933)
	N3=$(python3 "$DRV" cstat 16933 node)
	if [ "${E3:-0}" -gt 0 ]; then
		kill -STOP "$PID33"
		R=$(python3 "$DRV" rmget 16931 px 30 0)
		kill -CONT "$PID33"
		case "$R" in "err=-CLUSTERDOWN Hash slot not served (owner node $N3 unavailable) "*)
			ok "proxy, node 3 (holding $E3) frozen: -CLUSTERDOWN naming node $N3";;
			*) bad "proxy, node 3 frozen: $R (want -CLUSTERDOWN naming node $N3)";; esac
	else
		ok "proxy: node 3 holds none of the keys - nothing to freeze"
	fi
else
	bad "proxy: the fleet did not start"
fi
stop_arm 3

# ---- spread --------------------------------------------------------------
if fleet 4 "mode = spread
replicas = 2" "pull = 1"; then
	S=$(python3 "$DRV" fill 16941 sp 0 40)
	sleep 1
	E="$(python3 "$DRV" ent 16941) $(python3 "$DRV" ent 16942) $(python3 "$DRV" ent 16943)"
	R="$(python3 "$DRV" nmget 16941 sp 40 0) / $(python3 "$DRV" nmget 16942 sp 40 0) / $(python3 "$DRV" nmget 16943 sp 40 0)"
	[ "$S" = 40 ] && [ "$(echo "$R" | grep -o "found=40 absent=0 unanswered=0 bad=0" | wc -l)" = 3 ] &&
		ok "spread K=2: held $E, through each node all 40 found" || bad "spread: stored $S, held $E: $R"
	# S536: node 3 frozen - a key it holds with node 2 is read from node 2: one silent holder is
	# not all of them
	N3=$(python3 "$DRV" cstat 16943 node)
	kill -STOP "$PID43"
	R=$(python3 "$DRV" nmget 16941 sp 40 0)
	# node 1's view of its peers at the failure, read before node 3 is thawed
	PV=$(python3 "$DRV" peers 16941)
	kill -CONT "$PID43"
	if [ "$(val "$R" found)" = 40 ] && [ "$(val "$R" unanswered)" = 0 ] && [ "$(val "$R" bad)" = 0 ]; then
		ok "spread, node 3 frozen: through node 1 all 40 found - its keys from their other holder ($(val "$R" ms) ms)"
	else
		bad "spread, node 3 frozen (node $N3): $R"
		# 0.7.5.8-rc1, GitHub check repl2 once: 'owner unavailable (node 923) ms=5081', cause
		# not found from the CI log alone - keep what tells it next time
		K=$(mktemp -d /var/tmp/pcmgf-fail.XXXXXX)
		cp "$D"/n4?.log "$K"/ 2>/dev/null
		echo "  -- node 1's peers when it failed (node 3 = node $N3; kept in $K):"
		echo "$PV" | sed 's/^/     /'
		for n in 1 2 3; do
			echo "  -- node $n's log (last 80 lines):"
			tail -80 "$D/n4$n.log" | sed 's/^/     /'
		done
	fi
else
	bad "spread: the fleet did not start"
fi
stop_arm 4

# ---- eager, not yet settled -------------------------------------------------
if fleet 5 "mode = eager" "pull = 1"; then
	F0=$(python3 "$DRV" cstat 16951 mget_fanout)
	R=$(python3 "$DRV" nmget 16951 eg 0 10)
	F1=$(python3 "$DRV" cstat 16951 mget_fanout)
	[ "$(val "$R" absent)" = 10 ] && [ "$F1" = $((F0 + 1)) ] &&
		ok "eager, not settled: 10 keys nobody holds - the node asked (mget_fanout $F0 -> $F1), absent" ||
		bad "eager: $R, mget_fanout $F0 -> $F1"
	# S536: node 3 frozen - node 2 says no, node 3 nothing: a miss, not -TRYAGAIN
	kill -STOP "$PID53"
	R=$(python3 "$DRV" rmget 16951 eg 0 10 eh)
	kill -CONT "$PID53"
	F2=$(python3 "$DRV" cstat 16951 mget_fanout)
	[ "$(val "$R" nil)" = 10 ] && [ "$F2" = $((F1 + 1)) ] &&
		ok "eager, not settled, node 3 frozen: the node asked (mget_fanout $F1 -> $F2), 10 nils, not -TRYAGAIN ($(val "$R" ms) ms)" ||
		bad "eager, node 3 frozen: $R, mget_fanout $F1 -> $F2"
else
	bad "eager: the fleet did not start"
fi
stop_arm 5

echo "mgetfantest: $pass passed, $fail failed"
[ $fail -eq 0 ]
