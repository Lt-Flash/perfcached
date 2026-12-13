#!/bin/sh
# handovertest.sh - master_prefer moves mastership before a restart: the named member promotes at the
# next term with no masterless sample, and neither a stale beacon at the old term nor one claiming
# a large member count unseats it.
set -u
BIN=${1:-./perfcached}
CLI=${2:-./perfcli}
INJ=${3:-./clinject}
SEC=ho-client-secret
EN=ho-enable-secret
D=$(mktemp -d /var/tmp/pcho.XXXXXX)
PIDS=""
trap 'for p in $PIDS; do kill -9 "$p" 2>/dev/null; done; sleep 0.2; for p in $(pgrep -x perfcached 2>/dev/null); do grep -qa -- "$D" /proc/$p/cmdline 2>/dev/null && kill -9 "$p"; done; rm -rf "$D"' EXIT
trap 'exit 1' INT TERM
pass=0 fail=0
ok()  { pass=$((pass+1)); echo "  ok   $1"; }
bad() { fail=$((fail+1)); echo "  FAIL $1"; }
[ -x "$CLI" ] || { echo "handovertest: $CLI is missing (make perfcli)"; exit 1; }
[ -x "$INJ" ] || { echo "handovertest: $INJ is missing (make clinject)"; exit 1; }

# node <n>: 127.0.75.<n>:2475<n>; the founder gets the highest address (9)
conf() {
	cat > "$D/n$1.conf" <<EOF
[daemon]
workers = 2
log_level = notice
[memory]
arena_mb = 64
[secrets]
client = $SEC
cluster = ho-cluster-secret
enable = $EN
[listen]
tcp = 127.0.75.$1:2475$1
[cluster]
multicast = 239.255.81.9:24750
advertise = 127.0.75.$1
pull_timeout_ms = 400
mode = store
collections = c
[collection c]
buckets_log2 = 10
EOF
	chmod 600 "$D/n$1.conf"
}
wait_ready() {
	i=0
	while [ $i -lt 300 ]; do
		grep -q "perfcached ready" "$1" 2>/dev/null && return 0
		sleep 0.1; i=$((i + 1))
	done
	echo "no daemon: $(tail -2 "$1" | tr '\n' ' ')"; return 1
}

DRV="$D/drv.py"
cat > "$DRV" <<'EOF'
import json, subprocess, sys, time
cli, sec, en = sys.argv[1], sys.argv[2], sys.argv[3]
def node(n): return ("127.0.75.%d" % n, "2475%d" % n)
M, A, B = node(9), node(1), node(2)
def call(n, req, priv=False):
    # perfcli prints the result alone on stdout, an error on stderr
    try:
        o = subprocess.run([cli, "-h", n[0], "-p", n[1], "-a", sec, "-q"] + (["-E", en] if priv else []),
                           input=(json.dumps(req) + "\n").encode(),
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=15)
        out = o.stdout.decode().strip()
        return json.loads(out.splitlines()[0]) if out else {"_err": o.stderr.decode().strip() or "no reply"}
    except Exception as e:
        return {"_err": type(e).__name__}
def stats(n): r = call(n, {"method": "stats"}); return r.get("result", r)
def cl(n): return stats(n).get("cluster") or {}
def role(n): return cl(n).get("role")
# not the master: cluster.role is master, backup or member - a follower is either of the last two
def fol(n): return role(n) in ("member", "backup")
def members(n): r = call(n, {"method": "members"}); r = r.get("result", r); return r.get("members") or []
def out(k, v): print("%s=%s" % (k, str(v).replace("\n", " "))); sys.stdout.flush()
def err(r): return str(r.get("_err", ""))[:70]
def until(pred, secs):
    t = time.time()
    while time.time() - t < secs:
        if pred(): return time.time() - t
        time.sleep(0.2)
    return -1

if len(sys.argv) > 4:                  # the second fleet: the stale beacon
    until(lambda: role(M) == "master" and fol(A) and fol(B)
          and len(members(A)) == 3 and len(members(B)) == 3, 40)
    out("ROLES0", "%s/%s/%s" % (role(M), role(A), role(B)))
    cM, idA = cl(M), cl(A).get("node")
    def beacon(term, n, gap, frm="127.0.75.8:24758", node="77", count="3"):
        return subprocess.Popen([sys.argv[4], "-s", "ho-cluster-secret", "-c", cM.get("cluster_id"),
                                 "-f", frm, "-t", "127.0.75.1:24750", "-n", str(n), "-i", str(gap),
                                 "malive", node, count, str(term)], stdout=subprocess.DEVNULL)
    ref0 = cl(A).get("sender_refused", 0)
    p = beacon((cM.get("map") or {}).get("term"), 1500, 20)
    out("REACHED", until(lambda: cl(A).get("sender_refused", 0) > ref0, 20) >= 0)
    r = call(M, {"method": "master_prefer", "params": {"node": idA}}, True)
    out("ASKED", r.get("handover_to") == idA)
    # the old master is a member again only through admission (CONNECTING): 15 s, as the first fleet
    done = until(lambda: role(A) == "master" and fol(M) and fol(B)
                 and cl(B).get("master") == idA, 15)
    out("DONE_MS", int(done * 1000) if done >= 0 else -1)
    time.sleep(2)
    p.kill(); p.wait()
    out("ROLES1", "%s/%s/%s" % (role(M), role(A), role(B)))
    # at its own term, from an address below it, claiming 1000 members: a count is the claimant's word
    beacon((cl(A).get("map") or {}).get("term", 0), 30, 100, "127.0.74.8:24758", "78", "1000").wait(timeout=30)
    time.sleep(1)
    out("INFLATED", role(A))
    beacon((cl(A).get("map") or {}).get("term", 0) + 1, 1, 0).wait(timeout=30)
    out("CONTROL", until(lambda: role(A) != "master", 5) >= 0)
    sys.exit(0)

until(lambda: role(M) == "master" and fol(A) and fol(B)
      and len(members(A)) == 3 and len(members(B)) == 3, 40)
out("ROLES0", "%s/%s/%s" % (role(M), role(A), role(B)))
# cluster.role names all three positions, and each node's own word matches the master's /members
def three():
    ms = {m.get("node"): m.get("role") for m in members(M)}
    cs = [cl(n) for n in (M, A, B)]
    return sorted(str(c.get("role")) for c in cs) == ["backup", "master", "member"] and \
        all(ms.get(c.get("node")) == c.get("role") for c in cs)
out("THREE", until(three, 15) >= 0)
out("ROLESB", "%s/%s/%s" % (role(M), role(A), role(B)))
idM, idA, idB = cl(M).get("node"), cl(A).get("node"), cl(B).get("node")
term0 = (cl(M).get("map") or {}).get("term")
call(M, {"method": "set", "params": {"col": "c", "key": "before", "value": "v0"}})
time.sleep(0.5)

out("NOPRIV", err(call(M, {"method": "master_prefer", "params": {"node": idA}})))
out("ONMEMBER", err(call(A, {"method": "master_prefer", "params": {"node": idB}}, True)))
out("NOTMEMBER", err(call(M, {"method": "master_prefer", "params": {"node": 999}}, True)))
out("STILL_MASTER", role(M))

t0 = time.time()
r = call(M, {"method": "master_prefer", "params": {"node": idA}}, True)
out("ASKED", r.get("handover_to") == idA)
gap = gap_max = 0.0; last = time.time(); double = samples = 0; done = -1
while time.time() - t0 < 15:
    rs = {n: cl(n) for n in (M, A, B)}
    now = time.time(); samples += 1
    nm = [n for n in rs if rs[n].get("role") == "master"]
    if len(nm) > 1: double += 1
    if not nm:
        gap += now - last; gap_max = max(gap_max, gap)
    else:
        gap = 0.0
    last = now
    if rs[A].get("role") == "master" and rs[M].get("role") in ("member", "backup") and \
            rs[B].get("role") in ("member", "backup") and \
            len(set(rs[n].get("master") for n in rs)) == 1 and rs[B].get("master") == idA:
        done = now - t0
        break
    time.sleep(0.1)
out("HANDOVER_MS", int(done * 1000) if done >= 0 else -1)
out("GAP_MS", int(gap_max * 1000)); out("DOUBLE", "%d of %d" % (double, samples))
cA, cM = cl(A), cl(M)
out("TERMS", "%s %s" % (term0, (cA.get("map") or {}).get("term")))
out("DEMOTIONS", cM.get("demotions"))
vals = []
call(A, {"method": "set", "params": {"col": "c", "key": "after", "value": "v1"}})
until(lambda: all(call(n, {"method": "get", "params": {"col": "c", "key": "after"}}).get("value") == "v1" for n in (M, A, B)), 10)
for k in ("before", "after"):
    for n in (M, A, B):
        vals.append(call(n, {"method": "get", "params": {"col": "c", "key": k}}).get("value"))
out("READS", "/".join(str(v) for v in vals))
r = call(A, {"method": "master_auto"}, True)
out("AUTO", r.get("handover_to"))
EOF
val() { sed -n "s/^$1=//p" "$D/out" | head -1; }
num() { case "${1:-}" in ''|*[!0-9]*) echo -1;; *) echo "$1";; esac; }

for n in 9 1 2; do conf $n; done
: > "$D/n9.log"
"$BIN" -f "$D/n9.conf" > "$D/n9.log" 2>&1 &
PIDS="$PIDS $!"
wait_ready "$D/n9.log" || { bad "the founder did not start"; echo "handovertest: $pass passed, $fail failed"; exit 1; }
sleep 1
for n in 1 2; do "$BIN" -f "$D/n$n.conf" > "$D/n$n.log" 2>&1 & PIDS="$PIDS $!"; done
wait_ready "$D/n1.log" && wait_ready "$D/n2.log" || { bad "the members did not start"; echo "handovertest: $pass passed, $fail failed"; exit 1; }
python3 "$DRV" "$CLI" "$SEC" "$EN" > "$D/out" 2>&1

val ROLES0 | grep -qxE 'master/(member|backup)/(member|backup)' && ok "three nodes: the founder (highest address) is master, the others follow it (the control): $(val ROLES0)" \
	|| bad "the fleet did not form as expected: $(val ROLES0) $(tail -1 "$D/out")"
[ "$(val THREE)" = True ] && ok "cluster.role names one master, one backup and one member ($(val ROLESB)), as the master's /members does" \
	|| bad "cluster.role is not master/backup/member or disagrees with /members: $(val ROLESB)"
[ -n "$(val NOPRIV)" ] && [ -n "$(val ONMEMBER)" ] && [ -n "$(val NOTMEMBER)" ] && [ "$(val STILL_MASTER)" = master ] \
	&& ok "refused without the enable secret ($(val NOPRIV | cut -c1-40)), on a member ($(val ONMEMBER | cut -c1-40)) and for node 999 - the master stays" \
	|| bad "the refusals: noprivilege '$(val NOPRIV)', on a member '$(val ONMEMBER)', node 999 '$(val NOTMEMBER)', master now $(val STILL_MASTER)"
H=$(num "$(val HANDOVER_MS)")
# done = the old master a member again, which it becomes through admission: 12 s, of the 15 polled
[ "$(val ASKED)" = True ] && [ "$H" -ge 0 ] && [ "$H" -le 12000 ] \
	&& ok "master_prefer: the named member is master in $H ms, the old master and the third node follow it" \
	|| bad "the handover: asked $(val ASKED), done after $(val HANDOVER_MS) ms"
G=$(num "$(val GAP_MS)")
[ "$H" -ge 0 ] && [ "$G" -ge 0 ] && [ "$G" -le 1500 ] \
	&& ok "the fleet was without a master for at most $G ms of samples (double: $(val DOUBLE)) - no election's silence" \
	|| bad "masterless for $(val GAP_MS) ms (double: $(val DOUBLE))"
T=$(val TERMS)
[ "$(num "${T##* }")" -gt "$(num "${T%% *}")" ] && [ "$(val DEMOTIONS)" = 1 ] \
	&& ok "the new master holds a later term ($T) and the old one counts one demotion" \
	|| bad "terms $T, old master's demotions $(val DEMOTIONS)"
grep -q "handing mastership to node" "$D/n9.log" && grep -q "hands mastership to this node" "$D/n1.log" \
	&& ok "both logs name the handover: $(grep -m1 'handing mastership' "$D/n9.log" | sed 's/.*cluster: //' | cut -c1-60)" \
	|| bad "the logs do not name the handover: $(grep -m1 'master' "$D/n9.log" | cut -c1-100)"
[ "$(val READS)" = "v0/v0/v0/v1/v1/v1" ] && ok "a key written before reads back on all three, and a write through the new master lands everywhere" \
	|| bad "reads: $(val READS)"
[ "$(val AUTO)" = 0 ] && ok "master_auto answers on the new master (nothing pending)" || bad "master_auto: $(val AUTO) $(tail -1 "$D/out")"

for p in $PIDS; do kill -9 "$p" 2>/dev/null; done; wait 2>/dev/null; PIDS=""
# no [cluster] collections: a beacon's config digest is not held against it
for n in 9 1 2; do
	conf $n
	sed -i -e '/^mode = store$/d' -e '/^collections = c$/d' "$D/n$n.conf"
	echo "mode = store" >> "$D/n$n.conf"
done
: > "$D/n9.log"
"$BIN" -f "$D/n9.conf" > "$D/n9.log" 2>&1 &
PIDS="$PIDS $!"
wait_ready "$D/n9.log" || { bad "the second founder did not start"; echo "handovertest: $pass passed, $fail failed"; exit 1; }
sleep 1
for n in 1 2; do "$BIN" -f "$D/n$n.conf" > "$D/n$n.log" 2>&1 & PIDS="$PIDS $!"; done
wait_ready "$D/n1.log" && wait_ready "$D/n2.log" || { bad "the second fleet's members did not start"; echo "handovertest: $pass passed, $fail failed"; exit 1; }
python3 "$DRV" "$CLI" "$SEC" "$EN" "$INJ" > "$D/out" 2>&1
val ROLES0 | grep -qxE 'master/(member|backup)/(member|backup)' && [ "$(val REACHED)" = True ] \
	&& ok "the second fleet formed, and the rival's beacons reach node 1 before the handover" \
	|| bad "the second fleet: $(val ROLES0), beacons reached it: $(val REACHED); $(tail -1 "$D/out")"
H=$(num "$(val DONE_MS)")
[ "$(val ASKED)" = True ] && [ "$H" -ge 0 ] && val ROLES1 | grep -qxE '(member|backup)/master/(member|backup)' \
	&& ok "a beacon at the old term moves no promoted master: named member master in $H ms, and stays" \
	|| bad "a beacon at the old term: asked $(val ASKED), done after $(val DONE_MS) ms, roles $(val ROLES1): $(grep -m1 'yielding mastership' "$D/n1.log" | sed 's/.*cluster: //' | cut -c1-90)"
[ "$(val INFLATED)" = master ] && ! grep -q "yielding mastership to node 78" "$D/n1.log" \
	&& ok "a beacon at its term claiming 1000 members moves no master" \
	|| bad "a beacon at its term claiming 1000 members: node 1 is $(val INFLATED): $(grep -m1 'yielding mastership to node 78' "$D/n1.log" | sed 's/.*cluster: //' | cut -c1-90)"
[ "$(val CONTROL)" = True ] && ok "the same beacon a term above it makes it step down (the control)" \
	|| bad "a beacon a term above moved nothing: these beacons tested nothing ($(val CONTROL))"

echo "handovertest: $pass passed, $fail failed"
[ $fail -eq 0 ]
