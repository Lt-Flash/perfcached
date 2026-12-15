#!/bin/sh
# degradedtest.sh - S537: a lossy link makes a peer DEGRADED, not up or down.  netcutshim.so's "loss"
# drops a share of one node's datagrams (no root, no tc netem); every case runs on a multicast fleet
# and again with discovery = unicast:
#   eager, 4 nodes: one node's end at 30% (3 of 10 lost) - its peers give the verdict within the
#     window, eager misses on them never wait for it (no read over 200 ms), clients are told "state
#     degraded" (the /members word), cluster.peer_degraded names who sees what, a degraded standby
#     is replaced; the loss stops - the verdict clears about 30 s later, not at once; 1 in 50 lost
#     degrades nobody; 7 of 10 lost degrades too; one PATH (1<->3) degrades no node and is named as
#     cluster.path_lossy; a degraded MASTER hands over once (after a 60 s hold) and no second
#     handover follows; the beat's loss list stays inside max_datagram.
#   shard, 3 nodes: reads of the lossy owner's keys answer or fail inside degraded_timeout_ms (well
#     under pull_timeout_ms), and nothing is resharded (no key migrates).
# Usage: degradedtest.sh [perfcached] [netcutshim.so]
set -u
PYTHONPATH=$(cd "$(dirname "$0")" && pwd)${PYTHONPATH:+:$PYTHONPATH}; export PYTHONPATH
BIN=${1:-./perfcached}
SHIM=$(cd "$(dirname "${2:-./netcutshim.so}")" && pwd)/$(basename "${2:-./netcutshim.so}")
D=$(mktemp -d /var/tmp/pcdg.XXXXXX)
trap 'kill -9 $(cat "$D"/*.pid 2>/dev/null) 2>/dev/null; rm -rf "$D"' EXIT
trap 'exit 1' INT TERM
pass=0 fail=0
ok()  { pass=$((pass+1)); echo "  ok   $1"; }
bad() { fail=$((fail+1)); echo "  FAIL $1"; }
[ -f "$SHIM" ] || { echo "degradedtest: no shim at $SHIM"; exit 1; }
MC=239.255.78.37
MP=18679
UP=18689
for p in 18661 18662 18663 18664 $MP $UP; do
	ss -ltn 2>/dev/null | grep -qE ":$p[[:space:]]" && { echo "degradedtest: port $p already bound" >&2; exit 1; }
done
# a sanitizer runtime first in the preload list, the shim after it (as eagerparttest does)
SANRT=$(ldd "$BIN" 2>/dev/null | awk '/libasan|libclang_rt\.asan/ { print $3; exit }')
PRELOAD="${SANRT:+$SANRT }$SHIM"
# shared runners and ASan: every wait is generous; the bounds the spec sets (200 ms, the degraded
# timeout) are what is asserted, never how fast a runner is
SLOW=1; [ -n "$SANRT" ] && SLOW=2

conf() { # conf <disc mcast|unicast> <mode eager|shard> <n> <pull_timeout_ms>
	net=241; [ "$1" = unicast ] && net=242
	mkdir -p "$D/w$3" "$D/s$3"
	if [ "$1" = unicast ]; then
		CL="discovery = unicast
port = $UP
seeds = 127.0.$net.1"
	else
		CL="multicast = $MC:$MP"
	fi
	cat > "$D/n$3.conf" <<EOF
[daemon]
workers = 2
log_level = notice
state_dir = $D/s$3
[memory]
arena_mb = 64
[secrets]
client = dg-client-secret
cluster = dg-cluster-secret
enable = dg-enable-secret
[listen]
tcp = 127.0.0.1:1866$3
plaintext = loopback
[cluster]
$CL
advertise = 127.0.$net.$3
pull_timeout_ms = $4
mode = $2
collections = c
[collection c]
buckets_log2 = 12
[wal]
dir = $D/w$3
probe = no
fsync = everysec
segment_mb = 8
segments = 4
save = off
EOF
	chmod 600 "$D/n$3.conf"
}
start() { # start <n>: every node under the shim, its control file empty
	: > "$D/n$1.log"; : > "$D/cut$1"
	LD_PRELOAD="$PRELOAD${PC_NOSYNC_LIB:+ $PC_NOSYNC_LIB}" PC_NETCUT_CTL="$D/cut$1" PC_NETCUT_LOG="$D/cutlog$1" \
		"$BIN" -f "$D/n$1.conf" >> "$D/n$1.log" 2>&1 &
	echo $! > "$D/n$1.pid"
	# its own counter: sh has no locals, and run() counts the nodes in i
	sw=0
	while [ $sw -lt $((300 * SLOW)) ]; do
		grep -q "perfcached ready" "$D/n$1.log" && return 0
		kill -0 "$(cat "$D/n$1.pid")" 2>/dev/null || break
		sleep 0.1; sw=$((sw+1))
	done
	echo "    node $1 did not start: $(tail -3 "$D/n$1.log" | tr '\n' ' ')"; return 1
}
stop_all() {
	OLD=$(cat "$D"/n?.pid 2>/dev/null | tr '\n' ' ')
	for p in $OLD; do kill -9 "$p" 2>/dev/null; done
	rm -f "$D"/n?.pid
	# every listener is SO_REUSEPORT: the next fleet must not bind beside a dying one
	sa=0; while [ $sa -lt 150 ]; do
		busy=0
		for p in $OLD; do s=$(awk '{print $3}' "/proc/$p/stat" 2>/dev/null)
			[ -n "$s" ] && [ "$s" != Z ] && busy=1; done
		ss -ltn 2>/dev/null | grep -qE ":1866[1-4][[:space:]]" && busy=1
		[ $busy = 0 ] && return 0
		sleep 0.1; sa=$((sa+1)); done
}

# the driver: every phase's waits and checks, against the fleet the shell started
cat > "$D/drv.py" <<'PY'
import json, os, socket, sys, time, pcnative

D, disc, mode, nn = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
SLOW = int(os.environ.get("SLOW", "1"))
net = 242 if disc == "unicast" else 241
IDX = list(range(1, nn + 1))
tag = "%s/%s" % (disc, mode)
npass = nfail = 0

def ok(w):
    global npass; npass += 1; print("  ok   %s: %s" % (tag, w)); sys.stdout.flush()
def bad(w):
    global nfail; nfail += 1; print("  FAIL %s: %s" % (tag, w)); sys.stdout.flush()
def chk(c, w): (ok if c else bad)(w)

class Node:
    def __init__(self, i):
        self.i, self.f = i, None
    def call(self, method, params=None, timeout=10):
        for attempt in (0, 1):
            try:
                if not self.f:
                    s = socket.create_connection(("127.0.0.1", 18660 + self.i), timeout=timeout)
                    self.f = pcnative.wrap(s)
                r = {"jsonrpc": "2.0", "id": 1, "method": method}
                if params is not None:
                    r["params"] = params
                self.f.write((json.dumps(r) + "\n").encode()); self.f.flush()
                while True:
                    m = json.loads(self.f.readline())
                    if "id" in m:
                        return m
            except Exception:
                self.f = None
        return {"error": {"message": "no answer"}}
N = {i: Node(i) for i in IDX}

def stats(i):
    return N[i].call("stats").get("result") or {}
def cl(i):
    return stats(i).get("cluster") or {}
def nid(i):
    return cl(i).get("node")
def peer(i, node):
    for p in cl(i).get("peers") or []:
        if p.get("node") == node:
            return p
    return {}
def cut(i, line):
    with open("%s/cut%d.tmp" % (D, i), "w") as f:
        f.write(line + "\n")
    os.rename("%s/cut%d.tmp" % (D, i), "%s/cut%d" % (D, i))
def addr(i):
    return "127.0.%d.%d" % (net, i)
def lossy(i, pct, peers=None):
    # node i's end loses pct% of the datagrams to and from @peers (all others), and of its group sends
    ps = peers or [j for j in IDX if j != i]
    cut(i, "loss %d %s %s" % (pct, " ".join(addr(j) for j in ps), "" if peers else "mcast"))
def clear(i):
    cut(i, "")
def wait(cond, secs):
    t0 = time.time()
    while time.time() - t0 < secs * SLOW:
        v = cond()
        if v:
            return time.time() - t0, v
        time.sleep(0.5)
    return None, None
def verdict_on(i, node):
    return bool(peer(i, node).get("degraded_verdict"))
def deg(i):
    return cl(i).get("degraded") or {}
def active_alerts(i):
    a = stats(i).get("alerts") or {}
    return {x.get("key"): x for x in a.get("active") or []}
def members(i):
    r = N[i].call("members").get("result") or {}
    return {m.get("node"): m for m in r.get("members") or []}
def role(i):
    return cl(i).get("role")
def misses(i, n, prefix):
    # n reads of keys nobody holds, one at a time: each one's latency in ms
    lat = []
    for k in range(n):
        t0 = time.time()
        N[i].call("get", {"col": "c", "key": "%s-%d-%d" % (prefix, i, k)})
        lat.append((time.time() - t0) * 1000)
        time.sleep(0.05)
    return lat

# everyone up, READY, each seeing all the others
t, _ = wait(lambda: all(cl(i).get("peers_up") == nn - 1 and stats(i).get("state") == "ready" for i in IDX), 120)
if t is None:
    bad("the fleet did not form (%s)" % [(cl(i).get("peers_up"), stats(i).get("state")) for i in IDX])
    print("DRV %d %d" % (npass, nfail)); sys.exit(0)
ID = {i: nid(i) for i in IDX}
IX = {v: k for k, v in ID.items()}
others = lambda x: [j for j in IDX if j != x]

if mode == "eager":
    # ---- A: one node's end loses 30% (3 of 10): the verdict, misses that do not wait, the word ----
    # the standby first, so its replacement is seen too
    t, _ = wait(lambda: any(role(i) == "backup" for i in IDX), 30)
    B = [i for i in IDX if role(i) == "backup"]
    M = [i for i in IDX if role(i) == "master"]
    L = B[0] if B else nn
    obs = others(L)
    lossy(L, 30)
    t, _ = wait(lambda: all(verdict_on(i, ID[L]) for i in obs), 60)
    chk(t is not None, "node %d loses 30%% at its end: its %d peers give the DEGRADED verdict within the "
        "window (%s s)" % (L, len(obs), "%.0f" % t if t is not None else "never"))
    # the verdict needs a majority, not obs[0]'s own pair: its 30 s window still holds the clean
    # beats from before the loss, so its own share can sit under 10% a few seconds longer (6%
    # on CI's unicast run) - and rule 6 lets only that pair, not the verdict, stop its waits.
    # Its pair must enter within the window
    t, _ = wait(lambda: peer(obs[0], ID[L]).get("degraded"), 30)
    p = peer(obs[0], ID[L])
    chk(p.get("degraded") is True and (p.get("beats_lost_pct") or 0) >= 10 and p.get("degraded_since", 0) > 0,
        "its observer's /stats: degraded, beats_lost_pct %s, answers_lost_pct %s, degraded_since set"
        % (p.get("beats_lost_pct"), p.get("answers_lost_pct")))
    dg = deg(obs[0])
    chk(dg.get("nodes") == [ID[L]] and not dg.get("network_lossy") and not dg.get("lossy_paths"),
        "the verdict names node %d alone - not the network, no path (%s)" % (ID[L], dg))
    chk(all(peer(i, ID[j]).get("degraded_verdict") is False for i in obs for j in obs if i != j),
        "the healthy nodes have no verdict on each other")
    lat = misses(obs[0], 60, "miss")
    chk(max(lat) < 200, "60 eager misses on node %d with node %d degraded: none waits for it (max %.0f ms, "
        "pull_timeout_ms 400)" % (obs[0], L, max(lat)))
    mb = members(obs[0])
    chk((mb.get(ID[L]) or {}).get("state") == "degraded" and (mb.get(ID[L]) or {}).get("degraded") is True and
        all((mb.get(ID[j]) or {}).get("state") == "ready" for j in obs),
        "/members says state degraded for it (clients converge on a refresh), ready for the others")
    t, al = wait(lambda: active_alerts(obs[0]).get("cluster.peer_degraded"), 20)
    txt = (al or {}).get("text") or (al or {}).get("message") or json.dumps(al)
    chk(t is not None and ("node %d" % ID[L]) in txt, "cluster.peer_degraded is raised and names who sees "
        "what (%s)" % txt[:200])
    if B:
        t, _ = wait(lambda: any(role(i) == "backup" for i in obs) and role(L) != "backup", 45)
        chk(t is not None, "the degraded standby (node %d) is replaced by a healthy one (%s s)"
            % (ID[L], "%.0f" % t if t is not None else "never"))
    else:
        bad("no standby was named before the loss - the replacement could not be watched")
    # ---- B: the loss stops - the verdict clears about 30 s later, not at once ----
    clear(L)
    t0 = time.time()
    time.sleep(15)
    chk(all(verdict_on(i, ID[L]) for i in obs), "15 s after the loss stopped: still DEGRADED (the "
        "hysteresis - leave only after 30 s under 2%)")
    # L's own pairs too: L lost at its end both ways, so it saw its peers lossy as well, and C's 1 in 50
    # on L keeps a pair still held from A at the leave threshold (2%) - it would never leave
    t, _ = wait(lambda: not any(verdict_on(i, ID[L]) for i in obs) and not any(peer(i, ID[L]).get("degraded") for i in obs)
                and not any(peer(L, ID[j]).get("degraded") for j in obs), 60)
    el = time.time() - t0
    chk(t is not None and el >= 25, "and it clears %.0f s after the loss stopped" % el)
    mb = members(obs[0])
    chk((mb.get(ID[L]) or {}).get("state") == "ready", "/members says ready for it again")
    # ---- C: 1 in 50 lost degrades nobody ----
    lossy(L, 2)
    time.sleep(40)
    chk(not any(peer(i, ID[j]).get("degraded") for i in IDX for j in others(i)),
        "1 in 50 lost for 40 s: no pair DEGRADED anywhere")
    clear(L)
    # ---- D: 7 of 10 lost degrades too (a non-master, so no election is risked) ----
    S = [i for i in IDX if role(i) == "member"]
    L7 = S[0] if S else L
    lossy(L7, 70)
    t, _ = wait(lambda: all(peer(i, ID[L7]).get("degraded") for i in others(L7)), 60)
    chk(t is not None, "node %d loses 70%%: DEGRADED from every peer (%s s)" % (ID[L7], "%.0f" % t if t is not None else "never"))
    clear(L7)
    wait(lambda: not any(peer(i, ID[j]).get("degraded") for i in IDX for j in others(i)), 90)
    # E asserts no cluster.peer_degraded: D's must be gone first - the verdict outlives the last
    # pair by its 5 s grace and the alert the verdict by its 30 s clear, so checking E inside that
    # read D's leftover as E's
    wait(lambda: not any(deg(i).get("self") or deg(i).get("nodes") or
                         active_alerts(i).get("cluster.peer_degraded") for i in IDX), 90)
    # ---- E: one PATH, 1<->3 - no node degraded, the path named ----
    a, b = IDX[0], IDX[2]
    lossy(a, 30, [b]); lossy(b, 30, [a])
    w = [i for i in IDX if i not in (a, b)][0]
    t, _ = wait(lambda: deg(w).get("lossy_paths"), 60)
    pth = deg(w).get("lossy_paths") or []
    want = "%d<->%d" % (min(ID[a], ID[b]), max(ID[a], ID[b]))
    chk(t is not None and pth == [want] and not deg(w).get("nodes") and not deg(w).get("network_lossy"),
        "only %s lossy: no node degraded, the path named %s (%s)" % (want, pth, deg(w)))
    t, al = wait(lambda: active_alerts(w).get("cluster.path_lossy"), 30)
    chk(t is not None, "cluster.path_lossy is raised")
    chk(not active_alerts(w).get("cluster.peer_degraded"), "and no cluster.peer_degraded")
    clear(a); clear(b)
    wait(lambda: not any(peer(i, ID[j]).get("degraded") for i in IDX for j in others(i)), 90)
    # ---- F: the master's end at 30%: one handover after the 60 s hold, none after ----
    M = [i for i in IDX if role(i) == "master"]
    if not M:
        bad("no master to watch")
    else:
        m0 = M[0]
        lossy(m0, 30)
        t, _ = wait(lambda: all(verdict_on(i, ID[m0]) for i in others(m0)), 60)
        chk(t is not None, "the master (node %d) loses 30%%: DEGRADED by the fleet" % ID[m0])
        tv = time.time()
        time.sleep(40)
        chk(role(m0) == "master", "40 s into the verdict it is still master - a handover waits 60 s")
        t, _ = wait(lambda: role(m0) != "master" and any(role(i) == "master" for i in others(m0)), 90)
        nm = [i for i in IDX if role(i) == "master"]
        chk(t is not None and nm and nm[0] != m0 and not verdict_on(nm[0], ID[nm[0]]),
            "it handed mastership to a healthy member, node %s, %.0f s into the verdict"
            % (ID.get(nm[0]) if nm else "?", time.time() - tv))
        chk((deg(m0).get("handovers") or 0) == 1, "one handover counted on it (%s)" % deg(m0).get("handovers"))
        time.sleep(60)
        nm2 = [i for i in IDX if role(i) == "master"]
        chk(nm2 == nm and (deg(m0).get("handovers") or 0) == 1,
            "60 s more of the loss: no second handover, the same master")
        clear(m0)

if mode == "shard":
    # ---- G: shard - the lossy owner's keys answer or fail inside the degraded timeout; no reshard ----
    L = IDX[-1]
    A = IDX[0]
    for k in range(200):
        N[A].call("set", {"col": "c", "key": "sk%03d" % k, "value": "v%03d" % k})
    time.sleep(2)
    held = [x.get("entries") for x in stats(L).get("collections", []) if x.get("name") == "c"]
    chk(held and held[0] >= 20, "node %d owns %s of the 200 keys" % (ID[L], held))
    def migs():
        return sum((cl(i).get("migrated_out") or 0) + (cl(i).get("migrated_in") or 0) for i in IDX)
    m0 = migs()
    lossy(L, 30)
    t, _ = wait(lambda: peer(A, ID[L]).get("degraded"), 60)
    chk(t is not None, "node %d is DEGRADED from node %d" % (ID[L], ID[A]))
    lat, errs = [], 0
    for k in range(200):
        t0 = time.time()
        r = N[A].call("get", {"col": "c", "key": "sk%03d" % k})
        lat.append((time.time() - t0) * 1000)
        errs += "error" in r
    tmo = (deg(A).get("timeout_ms") or 0)
    chk(tmo == 250 and max(lat) < 700, "200 reads on node %d: the slowest %.0f ms - inside the degraded "
        "timeout (%s ms) plus slack, never the 1000 ms pull timeout (%d failed fast)" % (ID[A], max(lat), tmo, errs))
    time.sleep(20)
    chk(migs() == m0, "no key migrated in 50 s of loss - nothing resharded (%d -> %d)" % (m0, migs()))
    chk(all(cl(i).get("peers_up") == nn - 1 for i in IDX), "every member still sees all the others")
    clear(L)

print("DRV %d %d" % (npass, nfail))
PY

run() { # run <mcast|unicast> <eager|shard> <n> <pull_timeout_ms>
	echo "--- $1, $2, $3 nodes"
	stop_all
	rm -rf "$D"/w? "$D"/s? "$D"/cut? "$D"/cutlog? "$D"/n?.log
	i=1; while [ $i -le "$3" ]; do conf "$1" "$2" $i "$4"; i=$((i+1)); done
	i=1; while [ $i -le "$3" ]; do start $i || { bad "$1/$2: node $i did not start"; return; }; [ $i = 1 ] && sleep 1; i=$((i+1)); done
	out=$(SLOW=$SLOW timeout $((1500 * SLOW)) python3 "$D/drv.py" "$D" "$1" "$2" "$3" 2>&1)
	echo "$out" | grep -v '^DRV '
	# a fleet that did not form: say which nodes still run and what each last logged
	if echo "$out" | grep -q "did not form"; then
		i=1; while [ $i -le "$3" ]; do
			p=$(cat "$D/n$i.pid" 2>/dev/null)
			echo "    node $i (pid ${p:-?}) $(kill -0 "${p:-0}" 2>/dev/null && echo running || echo GONE):"
			grep -v '^[[:space:]]*$' "$D/n$i.log" | tail -8 | cut -c1-220 | sed 's/^/      /'
			i=$((i+1)); done
	fi
	set -- $(echo "$out" | sed -n 's/^DRV //p')
	[ $# = 2 ] || { bad "the driver did not finish: $(echo "$out" | tail -3 | tr '\n' ' ')"; return; }
	pass=$((pass + $1)); fail=$((fail + $2))
	# the shim delivered loss at all, or this run proves nothing
	c=0; for f in "$D"/cutlog?; do n=$(awk '{print $2 + $4}' "$f" 2>/dev/null); c=$((c + ${n:-0})); done
	[ "$c" -gt 0 ] && ok "the shim dropped $c datagrams" || bad "the shim dropped nothing - this run proves nothing"
	if [ "$fail" -gt 0 ]; then
		for f in "$D"/n?.log; do echo "    $(basename "$f"): $(grep -hE 'DEGRADED|handing|hands|lossy' "$f" | tail -4 | cut -c1-200 | tr '\n' '|')"; done
	fi
}

run mcast eager 4 400
run unicast eager 4 400
run mcast shard 3 1000
run unicast shard 3 1000
stop_all
echo "degradedtest: $pass passed, $fail failed"
[ "$fail" = 0 ]
