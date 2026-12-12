#!/bin/sh
# upwritethroughtest.sh - upstream_writes = through: collection 0 reads two fake replicas
# (test/fakeupstream.py) and writes through to their master M.
set -u
BIN=${1:-./perfcached}
case "$BIN" in /*) ;; *) BIN=$(pwd)/$BIN;; esac
T=$(cd "$(dirname "$0")" && pwd)
D=$(mktemp -d /var/tmp/pcupwt.XXXXXX)
PM=19881 P1=19882 P2=19883 TCP=19884 RESP=19885 HTTP=19886
TCPB=19887 RESPB=19888 HTTPB=19889       # AR14: a second node
FM= F1= F2= PID= PIDB=
CPID1= CPID2=                          # section 18's two members: in the trap from the start
trap 'for p in $PID $PIDB $FM $F1 $F2 $CPID1 $CPID2; do kill -9 $p 2>/dev/null; done; [ -n "${KEEP:-}" ] && echo "kept $D" || rm -rf "$D"' EXIT
trap 'exit 1' INT TERM
pass=0 fail=0
ok()  { pass=$((pass+1)); echo "  ok   $1"; }
bad() { fail=$((fail+1)); echo "  FAIL $1"; }
for p in $PM $P1 $P2 $TCP $RESP $HTTP $TCPB $RESPB $HTTPB; do
	ss -ltn 2>/dev/null | grep -qE ":$p[[:space:]]" && { echo "upwritethroughtest: port $p already bound" >&2; exit 1; }
done

ctl() { # ctl <m|1|2> <json>
	echo "$2" > "$D/up$1/ctl.json.tmp" && mv "$D/up$1/ctl.json.tmp" "$D/up$1/ctl.json"
}
fakes() { # fakes: start M, R1, R2 with an empty keyspace
	# a triplet still running is stopped first: a second call would overwrite the pids the
	# EXIT trap kills and leave three fakeupstream.py behind
	unfake
	for n in m 1 2; do
		rm -rf "$D/up$n"; mkdir -p "$D/up$n"; echo '{}' > "$D/up$n/data.json"
	done
	ctl m '{"role": "master", "accept_writes": true, "replicate_to": ["'"$D"'/up1", "'"$D"'/up2"]}'
	ctl 1 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM'}'
	ctl 2 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM'}'
	python3 "$T/fakeupstream.py" $PM "$D/upm" > "$D/fm.log" 2>&1 & FM=$!
	python3 "$T/fakeupstream.py" $P1 "$D/up1" > "$D/f1.log" 2>&1 & F1=$!
	python3 "$T/fakeupstream.py" $P2 "$D/up2" > "$D/f2.log" 2>&1 & F2=$!
	i=0; while [ $i -lt 50 ] && ! { [ -f "$D/upm/ready" ] && [ -f "$D/up1/ready" ] && [ -f "$D/up2/ready" ]; }; do sleep 0.1; i=$((i+1)); done
}
unfake() { for p in $FM $F1 $F2; do kill -9 $p 2>/dev/null; wait $p 2>/dev/null; done; FM= F1= F2=; }
conf() { # conf <name> [extra collection lines...]
	n=$1; shift
	{
		cat <<C
[daemon]
workers = 2
log_level = notice
state_dir = $D/state
[memory]
arena_mb = 64
[secrets]
client = upwt-client-secret
[listen]
tcp = 127.0.0.1:$TCP
resp = 127.0.0.1:$RESP
http = 127.0.0.1:$HTTP
plaintext = loopback
[collection 0]
buckets_log2 = 10
upstream = redis://127.0.0.1:$P1, redis://127.0.0.1:$P2, redis://127.0.0.1:$PM
upstream_role = replica
upstream_writes = through
upstream_prefixes = *
upstream_timeout_ms = 1000
upstream_negative_ms = 1000
C
		for l in "$@"; do echo "$l"; done
	} > "$D/$n.conf"
	chmod 600 "$D/$n.conf"
}
NS=0
start() { # start <conf> - its log is $D/<conf>.<n>.log, the last one $D/<conf>.log; KEEP=1 keeps the state
	[ -n "${KEEP:-}" ] || { rm -rf "$D/state"; mkdir -p "$D/state"; }
	NS=$((NS+1)); L="$D/$1.$NS.log"
	: > "$L"
	PERFCACHED_ALERT_FAST=60 "$BIN" -f "$D/$1.conf" > "$L" 2>&1 & PID=$!
	ln -sf "$L" "$D/$1.log"
	i=0; while [ $i -lt 100 ] && ! grep -q "perfcached ready" "$L"; do
		kill -0 $PID 2>/dev/null || break; sleep 0.1; i=$((i+1)); done
	grep -q "perfcached ready" "$L"
}
stop() { kill $PID 2>/dev/null; wait $PID 2>/dev/null; PID=; }
wt() { # wt <python expr over w (collection 0's write_through block)>
	python3 -c 'import json,sys,urllib.request
s=json.loads(urllib.request.urlopen("http://127.0.0.1:'$HTTP'/stats", timeout=5).read())
w=[c for c in s["collections"] if c["name"]=="0"][0]["upstream"]["write_through"]
print(eval(sys.argv[1]))' "$1" 2>"${DEBUG:-/dev/null}"
}
alert() { # alert <key> - its level, or none
	python3 -c 'import json,sys,urllib.request
s=json.loads(urllib.request.urlopen("http://127.0.0.1:'$HTTP'/stats", timeout=5).read())
print(next((a["level"] for a in s["alerts"]["active"] if a["key"]==sys.argv[1]), "none"))' "$1" 2>/dev/null
}
waitfor() { # waitfor <seconds> <shell condition>
	w=0; while [ $w -lt $(($1 * 10)) ]; do eval "$2" && return 0; sleep 0.1; w=$((w+1)); done; return 1
}
resp() { # resp <args...> - one command at the RESP door; prints its reply as python repr
	python3 - $RESP "$@" <<'PY'
import socket, sys
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), 10)
f = s.makefile("rb")
a = [x.encode() for x in sys.argv[2:]]
s.sendall(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a))
def rd():
    l = f.readline()
    t, body = l[:1], l[1:-2]
    if t == b"$":
        n = int(body)
        return None if n < 0 else f.read(n + 2)[:-2].decode("latin-1")
    if t == b"*":
        n = int(body)
        return None if n < 0 else [rd() for _ in range(n)]
    if t == b":":
        return int(body)
    return (t + body).decode("latin-1")
print(repr(rd()))
PY
}
mdata() { # mdata <dir> <key> <field> - a fake's stored entry field, or None
	python3 -c 'import json,sys
d=json.load(open(sys.argv[1]+"/data.json")); e=d.get(sys.argv[2])
print(None if e is None else e.get(sys.argv[3]))' "$D/up$1" "$2" "$3" 2>/dev/null
}
nbin() { # nbin <add|sub> <key> <by> <ttl> | nbin hcmd <key> <NAME> <args...> - one binary data verb
	python3 - $TCP "$T" "$@" <<'PY' 2>&1
import socket, struct, sys
sys.path.insert(0, sys.argv[2])
import pcnative
port, verb, key, args, col = int(sys.argv[1]), sys.argv[3], sys.argv[4].encode(), sys.argv[5:], b"0"
head = lambda v: bytes([v, len(col)]) + struct.pack("<H", len(key))
if verb in ("add", "sub"):
    pl = head(8 if verb == "add" else 9) + struct.pack("<qq", int(args[0]), int(args[1])) + col + key
else:
    a = [x.encode() for x in args]
    pl = head(18) + col + key + struct.pack("<H", len(a)) + b"".join(struct.pack("<I", len(x)) + x for x in a)
s = socket.create_connection(("127.0.0.1", port), 10)
s.sendall(pcnative.HDR.pack(0x9E, 1, 1, 0, len(pl), 7) + pl)
b = b""
while len(b) < 16 or len(b) < 16 + struct.unpack_from("<I", b, 4)[0]:
    d = s.recv(65536)
    if not d:
        break
    b += d
p = b[16:16 + struct.unpack_from("<I", b, 4)[0]]
if b[3] & 1:
    print("ERR " + p.decode("latin-1"))
elif verb in ("add", "sub"):
    print(struct.unpack_from("<q", p)[0])
else:
    print(pcnative.decode(p)[0])
PY
}
native() { # native <json request> - one CMD frame at the native door; prints the result
	python3 - $TCP "$1" "$T" <<'PY' 2>&1
import json, socket, sys
sys.path.insert(0, sys.argv[3])
import pcnative
f = pcnative.wrap(socket.create_connection(("127.0.0.1", int(sys.argv[1])), 10))
r = json.loads(sys.argv[2]); r["jsonrpc"] = "2.0"; r["id"] = 1
r.setdefault("params", {})["col"] = "0"
f.write((json.dumps(r) + "\n").encode()); f.flush()
m = json.loads(f.readline())
print(json.dumps(m.get("result", m.get("error"))))
PY
}

# ---- 1. the writer finds the master -------------------------------------------------
fakes
conf a
if ! start a; then
	bad "the node did not start: $(grep -m2 -E 'ERROR|CRIT' "$D/a.log")"
	echo "upwritethroughtest: $pass passed, $fail failed"; exit 1
fi
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ]'
[ "$(wt 'w["target"]')" = "127.0.0.1:$PM" ] && [ "$(wt 'w["json"]')" = yes ] &&
	ok "1. the writer found the master by ROLE, and RedisJSON there (COMMAND INFO)" ||
	bad "1. target $(wt 'w["target"]'), json $(wt 'w["json"]'), state $(wt 'w["state"]')"
grep -q "write-through to the master 127.0.0.1:$PM" "$D/a.log" && ok "1. the log names the write target" ||
	bad "1. log: $(grep -m2 'write-through' "$D/a.log")"

# ---- 2. RESP writes ---------------------------------------------------------------------
r=$(resp SET a:1 v1)
[ "$r" = "'+OK'" ] && [ "$(mdata m a:1 value)" = v1 ] && grep -q '^SET a:1 v1$' "$D/upm/writes" &&
	! grep -q 'SET' "$D/up1/writes" "$D/up2/writes" 2>/dev/null &&
	ok "2. SET reaches the master, never a replica (+OK)" || bad "2. SET: $r, M has $(mdata m a:1 value)"
[ "$(resp GET a:1)" = "'v1'" ] && ok "2. GET answers it here" || bad "2. GET: $(resp GET a:1)"
resp SET a:2 v2 EX 100 >/dev/null
t=$(resp TTL a:2)
[ "$t" -ge 95 ] 2>/dev/null && [ "$t" -le 100 ] && ok "2. SET ... EX 100: the TTL here is the master's ($t)" || bad "2. TTL a:2: $t"
r=$(resp SET a:1 other NX)
[ "$r" = "None" ] && [ "$(resp GET a:1)" = "'v1'" ] && ok "2. SET NX on a key that exists: the master's nil, nothing changed" ||
	bad "2. SET NX: $r, GET $(resp GET a:1)"
r=$(resp DEL a:1)
[ "$r" = "1" ] && [ "$(resp GET a:1)" = "None" ] && [ "$(mdata m a:1 value)" = None ] &&
	ok "2. DEL: the master's 1, gone there and here" || bad "2. DEL: $r, GET $(resp GET a:1), M $(mdata m a:1 value)"

# ---- 3. JSON.SET with perfcached's EX ------------------------------------------------------
r=$(resp JSON.SET d:1 '$' '{"x":1}' EX 50)
[ "$r" = "'+OK'" ] && grep -q '^JSON.SET d:1 \$ {"x":1}$' "$D/upm/writes" && grep -q '^EXPIRE d:1 50$' "$D/upm/writes" &&
	ok "3. JSON.SET ... EX 50: the document, then EXPIRE 50 (RedisJSON has no EX)" ||
	bad "3. JSON.SET: $r; M writes: $(grep 'd:1' "$D/upm/writes" | tr '\n' ' ')"
# a bad EX is the door's error, as without the upstream - not a document left with no expiry
for t in abc 0 -5 99999999999999999999999999; do
	r=$(resp JSON.SET d:3 '$' '{"z":3}' EX "$t")
	case "$r" in *"invalid expire time"*)
		grep -q '^JSON.SET d:3 ' "$D/upm/writes" &&
			bad "3. JSON.SET ... EX $t: $r, but the document went to the master" ||
			ok "3. JSON.SET ... EX $t: refused ($r), nothing sent";;
		*) bad "3. JSON.SET ... EX $t: $r - the bad TTL was not refused";; esac
done
# the document lands here with the write's read-back, which can trail the +OK on a loaded
# ASan runner
i=0; while [ $i -lt 20 ] && [ "$(resp JSON.GET d:1)" != "'{\"x\":1}'" ]; do sleep 0.25; i=$((i+1)); done
[ "$(resp JSON.GET d:1)" = "'{\"x\":1}'" ] && t=$(resp TTL d:1) && [ "$t" -ge 45 ] 2>/dev/null &&
	ok "3. JSON.GET answers the document here, TTL $t" || bad "3. JSON.GET: $(resp JSON.GET d:1), TTL $(resp TTL d:1)"

# ---- 4. the native door --------------------------------------------------------------------
r=$(native '{"method": "set", "params": {"key": "n:1", "value": "nv", "ttl": 60}}')
echo "$r" | grep -q '"stored": true' && [ "$(mdata m n:1 value)" = nv ] && grep -q '^SET n:1 nv EX 60$' "$D/upm/writes" &&
	ok "4. native set with a TTL: SET ... EX 60 on the master, {stored: true}" || bad "4. set: $r"
r=$(native '{"method": "setnx", "params": {"key": "n:1", "value": "nv2"}}')
echo "$r" | grep -q '"stored": false' && [ "$(mdata m n:1 value)" = nv ] &&
	ok "4. native setnx on a key that exists: {stored: false}, unchanged" || bad "4. setnx: $r"
r=$(native '{"method": "jset", "params": {"key": "n:2", "path": "$", "val": {"s": "Reachable"}, "ttl": 30}}')
echo "$r" | grep -q '"set": true' && grep -q '^JSON.SET n:2 \$ {"s":"Reachable"}$' "$D/upm/writes" &&
	ok "4. native jset (cachedb's JSON.SET): forwarded, {set: true}" || bad "4. jset: $r; M: $(grep 'n:2' "$D/upm/writes" | tr '\n' '|')"
# a path the handler cannot read is its refusal, never the root: not a number, not one past
# 512 bytes; and a 512-byte path the handler takes goes as that path, not as $
r=$(native '{"method": "jset", "params": {"key": "n:2", "path": 5, "val": 1}}')
echo "$r" | grep -q 'bad path' && ! grep -q '^JSON.SET n:2 \$ 1$' "$D/upm/writes" &&
	ok "4. native jset with a path that is not bytes: bad path, nothing forwarded" || bad "4. jset path 5: $r; M: $(grep 'n:2' "$D/upm/writes" | tr '\n' '|')"
LP=$(python3 -c 'print("$." + "a" * 600)')
r=$(native '{"method": "jdel", "params": {"key": "n:2", "path": "'"$LP"'"}}')
echo "$r" | grep -q 'bad path' && ! grep -q '^JSON.DEL n:2 \$$' "$D/upm/writes" &&
	ok "4. native jdel with a 602-byte path: bad path, the document not deleted" || bad "4. jdel long path: $r; M: $(grep 'n:2' "$D/upm/writes" | cut -c1-40 | tr '\n' '|')"
LP=$(python3 -c 'print("$." + "a" * 510)')
native '{"method": "jdel", "params": {"key": "n:2", "path": "'"$LP"'"}}' > /dev/null
! grep -q '^JSON.DEL n:2 \$$' "$D/upm/writes" && [ "$(mdata m n:2 value)" != None ] &&
	ok "4. native jdel with a 512-byte path: sent as that path, the document still on the master" ||
	bad "4. jdel 512-byte path: M: $(grep 'n:2' "$D/upm/writes" | cut -c1-40 | tr '\n' '|'), n:2 $(mdata m n:2 value)"
r=$(native '{"method": "expire", "params": {"key": "n:1", "ttl": 0}}')
echo "$r" | grep -q '"updated": true' && grep -q '^PERSIST n:1$' "$D/upm/writes" &&
	ok "4. native expire with ttl 0 is PERSIST" || bad "4. expire: $r"
r=$(native '{"method": "del", "params": {"key": "n:1"}}')
echo "$r" | grep -q '"deleted": true' && [ "$(mdata m n:1 value)" = None ] &&
	ok "4. native del: {deleted: true}, gone on the master" || bad "4. del: $r"
# counters, hash writes and mset - Redis's reply in the shape the verb promises
r=$(native '{"method": "add", "params": {"key": "n:3", "by": 5, "ttl": 60}}')
echo "$r" | grep -q '"value": 5' && [ "$(mdata m n:3 value)" = 5 ] && grep -q '^INCRBY n:3 5$' "$D/upm/writes" &&
	grep -q '^EXPIRE n:3 60$' "$D/upm/writes" &&
	ok "4. AR5: native add with a TTL - INCRBY, then EXPIRE, on the master; {value: 5}" ||
	bad "4. add: $r; M: $(grep 'n:3' "$D/upm/writes" | tr '\n' '|')"
r=$(native '{"method": "sub", "params": {"key": "n:3", "by": 2, "ttl": -1}}')
echo "$r" | grep -q '"value": 3' && grep -q '^DECRBY n:3 2$' "$D/upm/writes" &&
	[ "$(grep -c -E '^(EXPIRE|PERSIST) n:3' "$D/upm/writes")" = 1 ] &&
	ok "4. AR5: native sub with ttl -1 - DECRBY alone (the key's TTL kept); {value: 3}" ||
	bad "4. sub: $r; M: $(grep 'n:3' "$D/upm/writes" | tr '\n' '|')"
r=$(nbin add n:4 7 0)
[ "$r" = 7 ] && grep -q '^INCRBY n:4 7$' "$D/upm/writes" && grep -q '^PERSIST n:4$' "$D/upm/writes" &&
	ok "4. AR5: binary add with ttl 0 - INCRBY, then PERSIST; the reply is Redis's 7" ||
	bad "4. binary add: $r; M: $(grep 'n:4' "$D/upm/writes" | tr '\n' '|')"
r=$(nbin sub n:4 10 30)
[ "$r" = -3 ] && grep -q '^DECRBY n:4 10$' "$D/upm/writes" && grep -q '^EXPIRE n:4 30$' "$D/upm/writes" &&
	[ "$(mdata m n:4 value)" = -3 ] &&
	ok "4. AR5: binary sub with a TTL - DECRBY, then EXPIRE; -3" || bad "4. binary sub: $r"
r=$(native '{"method": "hcmd", "params": {"key": "h:1", "cmd": "hset", "args": ["f1", "a", "f2", "b"]}}')
[ "$r" = 2 ] && grep -q '^HSET h:1 f1 a f2 b$' "$D/upm/writes" && [ "$(mdata m h:1 value)" = "{'f1': 'a', 'f2': 'b'}" ] &&
	ok "4. AR5: native hcmd HSET - the H command on the master, Redis's 2 as the tree's integer" ||
	bad "4. hcmd hset: $r; M: $(mdata m h:1 value)"
r=$(native '{"method": "hcmd", "params": {"key": "h:1", "cmd": "hincrby", "args": ["n", "4"]}}')
[ "$r" = 4 ] && grep -q '^HINCRBY h:1 n 4$' "$D/upm/writes" && ok "4. AR5: native hcmd HINCRBY: 4" || bad "4. hcmd hincrby: $r"
r=$(nbin hcmd h:1 HDEL f1 n)
[ "$r" = 2 ] && [ "$(mdata m h:1 value)" = "{'f2': 'b'}" ] &&
	ok "4. AR5: binary hcmd HDEL - 2 removed on the master, the reply tree's integer" ||
	bad "4. binary hdel: $r; M: $(mdata m h:1 value)"
r=$(native '{"method": "hcmd", "params": {"key": "n:4", "cmd": "hset", "args": ["f", "v"]}}')
echo "$r" | grep -q '"error": "WRONGTYPE' && [ "$(mdata m n:4 value)" = -3 ] &&
	ok "4. AR5: hcmd on a string: Redis's WRONGTYPE as the tree's error item, as the hash core says it" ||
	bad "4. hcmd wrongtype: $r"
r=$(native '{"method": "mset", "params": {"items": [{"key": "m:1", "value": "x"}, {"key": "m:2", "value": "y", "ttl": 50}, {"key": "m:3"}]}}')
echo "$r" | grep -q '"stored": 2' && echo "$r" | grep -q '"dropped": 1' && grep -q '^MSET m:1 x m:2 y$' "$D/upm/writes" &&
	grep -q '^EXPIRE m:2 50$' "$D/upm/writes" && [ "$(mdata m m:1 value)" = x ] && [ "$(mdata m m:2 value)" = y ] &&
	! grep -q 'EXPIRE m:1' "$D/upm/writes" &&
	ok "4. AR5: native mset - one MSET, an EXPIRE for the item with a TTL, the item without a value dropped" ||
	bad "4. mset: $r; M: $(grep -E 'm:[123]' "$D/upm/writes" | tr '\n' '|')"
r=$(native '{"method": "setifeq", "params": {"key": "n:5", "value": "x", "cmp": "y"}}')
echo "$r" | grep -qi 'does not forward' && ok "4. a verb still not forwarded (setifeq) is refused, named" || bad "4. setifeq: $r"
r=$(native '{"method": "rlhit", "params": {"key": "r:1", "window_ms": 1000, "limit": 5}}')
echo "$r" | grep -qi 'does not forward' && ok "4. AR5: the CMD rlhit is refused too (it ran on the node in 0.6.3)" || bad "4. rlhit: $r"

# ---- 5. unknown commands --------------------------------------------------------------------
r=$(resp APPEND a:3 hello)
[ "$r" = "5" ] && [ "$(resp GET a:3)" = "'hello'" ] &&
	ok "5. APPEND (unknown here): the master's 5, and GET reads the value back here" ||
	bad "5. APPEND: $r, GET $(resp GET a:3)"
r=$(resp LPUSH l:1 a b)
r2=$(resp LRANGE l:1 0 -1)
[ "$r" = "2" ] && [ "$r2" = "['b', 'a']" ] &&
	ok "5. LPUSH, then LRANGE passed to a replica: $r2" || bad "5. LPUSH $r, LRANGE $r2"
grep -q '^LRANGE ' "$D/upm/counts" 2>/dev/null && bad "5. a passed READ reached the master" ||
	ok "5. the passed read never reached the master"
r=$(resp DEBUG OBJECT a:3); echo "$r" | grep -qi 'not passed - an admin' && ok "5. DEBUG (admin, unknown here) refused" || bad "5. DEBUG: $r"
r=$(resp BLPOP l:1 1); echo "$r" | grep -qi 'blocking' && ok "5. BLPOP (blocking) refused" || bad "5. BLPOP: $r"
r=$(resp EVAL 'return 1' 0); echo "$r" | grep -qi 'not forwarded' && ok "5. EVAL refused - it writes perfcached only" || bad "5. EVAL: $r"
w=$(wt '(w["passed_writes"], w["passed_reads"], w["pass_refused"])')
[ "$w" = "(2, 1, 2)" ] && ok "5. /stats: 2 passed writes, 1 passed read, 2 refused" || bad "5. pass counts: $w"

# ---- 5b. the write stats: by command, the last errors, one count a write -----------------------
r=$(resp HSET a:3 f v)                         # a string on the master: WRONGTYPE
echo "$r" | grep -q WRONGTYPE && ok "5b. HSET on a string: Redis's WRONGTYPE, relayed" || bad "5b. HSET: $r"
w=$(wt '{r["name"]: (r["applied"], r["not_applied"], r["redis_errors"], r["failed"], r["passed"]) for r in w["by_command"]}')
python3 -c 'import sys; d=eval(sys.argv[1]); sys.exit(0 if d.get("set")==(3,2,0,0,False) and d.get("del")==(2,0,0,0,False) and d.get("json.set")==(2,0,0,0,False) and d.get("persist")==(1,0,0,0,False) and d.get("append")==(1,0,0,0,True) and d.get("hset")==(1,0,2,0,False) and d.get("incrby")==(2,0,0,0,False) and d.get("mset")==(1,0,0,0,False) else 1)' "$w" &&
	ok "5b. by command: set 3 applied + 2 not (NX), del 2, json.set 2, persist 1, append passed, hset 1 + 2 Redis errors, incrby 2, mset 1" ||
	bad "5b. by_command: $w"
w=$(wt '[(e["kind"], e["command"], e["key"], e["message"][:9]) for e in w["last_errors"]]')
python3 -c 'import sys; l=eval(sys.argv[1]); sys.exit(0 if l and l[0]==("redis","hset","a:3","WRONGTYPE") and ("refused","eval") in [x[:2] for x in l] and ("refused","cmd:setifeq") in [x[:2] for x in l] else 1)' "$w" &&
	ok "5b. the last errors, newest first: hset a:3 WRONGTYPE; eval and cmd:setifeq refused here" || bad "5b. last_errors: $w"
[ "$(wt 'w["win_max_us"] > 0 and w["by_command"][0]["n"] > 0')" = True ] && ok "5b. the slowest write in 5 min is kept" ||
	bad "5b. win_max_us $(wt 'w["win_max_us"]')"
c=$(python3 -c 'import json,urllib.request
s=json.loads(urllib.request.urlopen("http://127.0.0.1:'$HTTP'/stats", timeout=5).read())
d={(r["dialect"], r["verb"]): r["calls"] for r in s["commands"]}
print(d.get(("resp","set")), d.get(("cmd","set")), d.get(("cmd","setnx")))')
[ "$c" = "3 1 1" ] && ok "5b. a write that waited for the master is one call in the commands table (resp set 3, cmd set 1, setnx 1)" ||
	bad "5b. commands table calls (resp set, cmd set, cmd setnx): $c - a parked write counted twice?"
# a passed write's nil is its old value, not "not applied": GETSET after a DEL - the read-back stands
resp SET g:1 old > /dev/null; resp DEL g:1 > /dev/null
r=$(resp GETSET g:1 new); r2=$(resp GET g:1)
[ "$r" = None ] && [ "$r2" = "'new'" ] && [ "$(mdata m g:1 value)" = new ] &&
	ok "5b. GETSET (passed) on a key just deleted: nil, and GET reads 'new' here at once" ||
	bad "5b. GETSET after DEL: $r, then GET $r2 (M $(mdata m g:1 value)) - the read-back dropped for the nil"
stop
conf b "upstream_unknown = refuse"
start b || bad "5. the node with upstream_unknown = refuse did not start"
r=$(resp APPEND a:3 x); echo "$r" | grep -qi 'unknown command' && ok "5. upstream_unknown = refuse: unknown command, as before" || bad "5. refuse: $r"
stop

# ---- 6. the master stops, a replica is promoted --------------------------------------------
start a || bad "6. restart"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ]'
resp SET b:1 v1 >/dev/null
ctl m '{"role": "master", "down": true}'
kill -9 $FM 2>/dev/null; wait $FM 2>/dev/null; FM=
resp SET b:2 x >/dev/null                      # finds the master gone
r=$(resp SET b:3 x)
echo "$r" | grep -qi 'no master reachable' && ok "6. the master gone: writes refused - $r" || bad "6. SET with no master: $r"
[ "$(resp GET b:1)" = "'v1'" ] && ok "6. reads are still served" || bad "6. GET b:1: $(resp GET b:1)"
waitfor 5 '[ "$(alert write.0)" = critical ]'
[ "$(alert write.0)" = critical ] && ok "6. the alert write.0 is critical: writes are refused" || bad "6. alert write.0: $(alert write.0)"
ctl 1 '{"role": "master", "accept_writes": true, "replicate_to": ["'"$D"'/up2"]}'
ctl 2 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$P1'}'
waitfor 12 '[ "$(resp SET b:4 promoted)" = "'"'"'+OK'"'"'" ]'
[ "$(mdata 1 b:4 value)" = promoted ] && [ "$(wt 'w["target"]')" = "127.0.0.1:$P1" ] &&
	ok "6. R1 promoted: writes go there" || bad "6. after the promotion: target $(wt 'w["target"]'), R1 b:4 $(mdata 1 b:4 value)"
stop

# ---- 7. two masters ---------------------------------------------------------------------------
unfake; fakes
ctl 1 '{"role": "master", "accept_writes": true}'
conf a
start a || bad "7. start"
waitfor 5 '[ "$(wt "w[\"target\"]")" != None ]'
[ "$(wt 'w["target"]')" = "127.0.0.1:$PM" ] && ok "7. two masters: the one the replica follows (M)" ||
	bad "7. target $(wt 'w["target"]'), state $(wt 'w["state"]')"
stop
ctl 2 '{"role": "replica", "master_host": "127.0.0.1", "master_port": 1}'
start a || bad "7. start"
sleep 2
[ "$(wt 'w["target"]')" = None ] && [ "$(wt 'w["state"]')" = "two masters, no replica names one" ] &&
	ok "7. nobody follows either: no target" || bad "7. target $(wt 'w["target"]'), state $(wt 'w["state"]')"
r=$(resp SET c:1 x); echo "$r" | grep -qi 'no master reachable' && ok "7. and writes are refused" || bad "7. SET: $r"
stop

# ---- 8. no RedisJSON ---------------------------------------------------------------------------
unfake; fakes
ctl m '{"role": "master", "accept_writes": true, "json": false}'
start a || bad "8. start"
waitfor 5 '[ "$(wt "w[\"json\"]")" = no ]'
r=$(resp JSON.SET d:2 '$' '{"y":2}')
echo "$r" | grep -qi 'no RedisJSON' && ! grep -q 'JSON.SET d:2' "$D/upm/writes" 2>/dev/null &&
	ok "8. no RedisJSON on the master: JSON.SET refused here, nothing sent" || bad "8. JSON.SET: $r"
[ "$(resp SET e:1 v)" = "'+OK'" ] && ok "8. other writes still go through" || bad "8. SET: $(resp SET e:1 v)"
grep -q "has no RedisJSON" "$D/a.log" && ok "8. the log says so" || bad "8. log"
waitfor 5 '[ "$(alert write.0.json)" = warning ]'
[ "$(alert write.0.json)" = warning ] && ok "8. the alert write.0.json is a warning" || bad "8. alert write.0.json: $(alert write.0.json)"
stop
unfake

# ---- 10. a slow master: the queue is bounded, a write's deadline runs from its queueing --------
# 40 writes at a master 3 s late, a 1 s timeout, 10 may wait: none waits in line, none answers OK
fakes
ctl m '{"role": "master", "accept_writes": true, "write_delay_ms": 3000, "replicate_to": ["'"$D"'/up1", "'"$D"'/up2"]}'
conf q "upstream_write_queue = 10"
start q || bad "10. the node with upstream_write_queue = 10 did not start: $(grep -m2 -E 'ERROR|CRIT' "$D/q.log")"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ]'
r=$(python3 - $RESP <<'PY'
import socket, sys, time, threading
port = int(sys.argv[1]); res = []
def one(i):
    t = time.time()
    try:
        s = socket.create_connection(("127.0.0.1", port), 10)
        s.sendall(b"*3\r\n$3\r\nSET\r\n$%d\r\nq:%d\r\n$1\r\nv\r\n" % (len("q:%d" % i), i))
        line = s.makefile("rb").readline().decode("latin-1", "replace").strip()
    except Exception as e:
        line = "EXC %s" % e
    res.append((time.time() - t, line))
th = [threading.Thread(target=one, args=(i,)) for i in range(40)]
for x in th: x.start()
for x in th: x.join()
full = sum("queue is full" in l for _, l in res)
expired = sum("waited too long for the master" in l for _, l in res)
maybe = sum("may or may not" in l for _, l in res)
print(full, expired, maybe, sum(l.startswith("+OK") for _, l in res), "%.1f" % max(t for t, _ in res))
PY
)
set -- $r
# "not applied" (never sent) or "may or may not" (sent, its deadline passed on the wire) is the
# runner's timing - one pipelined round may take all ten: together they are the ten queued
[ "${1:-0}" -ge 20 ] && [ $(( ${2:-0} + ${3:-0} )) -ge 5 ] && [ "${4:-1}" = 0 ] && ok "10. 40 writes at a 3 s master: $1 refused at once (the queue is full), $2 answered not applied after their deadline, $3 may-or-may-not, none OK" ||
	bad "10. full $1, expired $2, maybe $3, ok $4 (want >= 20 full, >= 5 expired or may-or-may-not, 0 OK)"
awk -v m="${5:-99}" 'BEGIN { exit !(m < 2.5) }' && ok "10. no client waited longer than its timeout and a half (slowest ${5}s)" ||
	bad "10. the slowest reply took ${5}s - writes waited in line past their deadline"
n=$(grep -c '^SET q:' "$D/upm/writes" 2>/dev/null)
[ "${n:-9}" -le 2 ] && ok "10. the master saw $n of the 40 - the expired and the refused were never sent" || bad "10. the master saw $n SETs"
w=$(wt '(w["queue_max"], w["queue_full"] >= 20, w["queue_expired"] == '"${2:-0}"', w["timeouts"] >= '"$(( ${3:-0} > 0 ))"')')
[ "$w" = "(10, True, True, True)" ] && ok "10. /stats: queue_max 10, the refusals counted, $2 expiries as the clients saw them, a round timed out if one was sent" || bad "10. /stats: $w (queue_max, queue_full >= 20, queue_expired = $2, timeouts >= 1 if $3 maybe)"
waitfor 15 '[ "$(alert write.0.queue)" = warning ]'
[ "$(alert write.0.queue)" = warning ] && ok "10. the alert write.0.queue is a warning" || bad "10. alert write.0.queue: $(alert write.0.queue)"
stop
unfake

# ---- 11. another Redis client's changes are seen (broadcast tracking) ---------------------------
# a key outside upstream_prefixes is the fleet's own and is not touched
rawm() { # rawm <args...> - one command straight to the fake MASTER, as another Redis client
	python3 - $PM "$@" <<'PY'
import socket, sys
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), 5)
a = [x.encode() for x in sys.argv[2:]]
s.sendall(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a))
print(s.makefile("rb").readline().decode("latin-1").strip())
PY
}
fakes
conf o "upstream_prefixes = o:*"
sed -i 's/^upstream_prefixes = \*$//' "$D/o.conf"
start o || bad "11. start: $(grep -m2 -E 'ERROR|CRIT' "$D/o.log")"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ] && [ "$(wt "w[\"bcast\"]")" = on ]'
[ "$(wt 'w["bcast"]')" = on ] && grep -q 'TRACKING ON BCAST PREFIX o:' "$D/up1/counts" &&
	ok "11. broadcast tracking on, asked for the prefix o: (upstream_prefixes = o:*)" ||
	bad "11. bcast $(wt 'w["bcast"]'); R1 heard: $(grep TRACKING "$D/up1/counts" | tail -2 | tr '\n' '|')"
r=$(resp SET o:1 mine); r2=$(resp SET x:1 ours)
[ "$r" = "'+OK'" ] && [ "$(resp GET o:1)" = "'mine'" ] && ok "11. o:1 written through: 'mine'" || bad "11. SET o:1: $r, GET $(resp GET o:1)"
r=$(rawm SET o:1 theirs)
waitfor 5 '[ "$(resp GET o:1)" = "'"'"'theirs'"'"'" ]'
[ "$(resp GET o:1)" = "'theirs'" ] && ok "11. another client's SET on the master: perfcached now reads 'theirs'" ||
	bad "11. after another client's SET ($r): GET o:1 = $(resp GET o:1) - still the record written through"
r=$(rawm DEL o:1)
waitfor 5 '[ "$(resp GET o:1)" = None ]'
[ "$(resp GET o:1)" = None ] && ok "11. another client's DEL: perfcached reads o:1 as gone" || bad "11. after DEL ($r): GET o:1 = $(resp GET o:1)"
rawm SET x:1 theirs > /dev/null
sleep 1
[ "$(resp GET x:1)" = "'ours'" ] && ok "11. x:1 (outside upstream_prefixes) is the fleet's own: still 'ours'" || bad "11. x:1 = $(resp GET x:1)"
# the SET dropped the record written through (1); the DEL found o:1 only in the read-through shadow,
# which on_push clears without counting - "invalidated" counts records written through
[ "$(wt 'w["invalidated"] >= 1')" = True ] && ok "11. /stats: the record written through, dropped on Redis's word, counted" || bad "11. invalidated $(wt 'w["invalidated"]')"
# a gap in the tracking: every key written through goes (it may have missed a change)
resp SET o:2 v2 > /dev/null; resp GET o:2 > /dev/null
f0=$(wt 'w["inval_flushes"]')
ctl 1 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM', "kill_seq": 1}'
ctl 2 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM', "kill_seq": 1}'
waitfor 8 '[ "$(wt "w[\"inval_flushes\"] > '$f0'")" = True ]'
[ "$(wt "w['inval_flushes'] > $f0")" = True ] &&
	ok "11. a tracking connection lost: the keys written through are dropped here (a flush counted)" ||
	bad "11. after the tracking was cut: inval_flushes $(wt 'w["inval_flushes"]') (was $f0)"
[ "$(resp GET o:2)" = "'v2'" ] && ok "11. and o:2 reads Redis's value again" || bad "11. GET o:2 = $(resp GET o:2)"
# a native mset goes to Redis only when every key is the upstream's
r=$(native '{"method": "mset", "params": {"items": [{"key": "o:7", "value": "a"}, {"key": "x:7", "value": "b"}]}}')
echo "$r" | grep -q 'mixes keys inside and outside' && [ "$(mdata m o:7 value)" = None ] && [ "$(resp GET x:7)" = None ] &&
	ok "11. AR5: an mset mixing o: and x: keys is refused whole - nothing sent, nothing stored" || bad "11. mixed mset: $r"
r=$(native '{"method": "mset", "params": {"items": [{"key": "x:8", "value": "c"}, {"key": "x:9", "value": "d"}]}}')
echo "$r" | grep -q '"stored": 2' && [ "$(resp GET x:8)" = "'c'" ] && [ "$(mdata m x:8 value)" = None ] &&
	ok "11. AR5: an mset of the fleet's own keys (outside upstream_prefixes) is stored here only" || bad "11. own mset: $r, M x:8 $(mdata m x:8 value)"
# a DEL naming one key inside and one outside the prefixes is refused whole: sent, it would
# delete the fleet's own key at Redis too
resp SET o:5 keep > /dev/null; resp SET x:5 ours > /dev/null
r=$(resp DEL o:5 x:5)
case "$r" in *"mixes keys inside and outside"*)
	[ "$(mdata m o:5 value)" = keep ] && [ "$(resp GET x:5)" = "'ours'" ] &&
	! grep -q '^DEL .*x:5' "$D/upm/writes" 2>/dev/null &&
	ok "11. DEL o:5 x:5 (one key outside upstream_prefixes): refused, nothing sent, both kept" ||
	bad "11. DEL o:5 x:5: $r but M o:5 $(mdata m o:5 value), x:5 $(resp GET x:5), writes: $(grep '^DEL' "$D/upm/writes" | tr '\n' '|')";;
	*) bad "11. DEL o:5 x:5 (one key outside upstream_prefixes): $r - forwarded whole";; esac
stop
unfake

# a BCAST answered past upstream_timeout_ms is asked again on a new connection, not taken as refused
fakes
# the tracking connection goes to a replica (R1 above): there the first BCAST is answered late
ctl 1 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM', "bcast_delay_ms": 1500, "bcast_delay_n": 1}'
ctl 2 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM', "bcast_delay_ms": 1500, "bcast_delay_n": 1}'
conf o "upstream_prefixes = o:*"
sed -i 's/^upstream_prefixes = \*$//' "$D/o.conf"
start o || bad "11. start (slow BCAST): $(grep -m2 -E 'ERROR|CRIT' "$D/o.log")"
waitfor 10 '[ "$(wt "w[\"bcast\"]")" = on ]'
nb=$(cat "$D"/up1/counts "$D"/up2/counts 2>/dev/null | grep -c 'TRACKING ON BCAST')
[ "$(wt 'w["bcast"]')" = on ] && [ "$nb" -ge 2 ] && grep -q "did not answer CLIENT TRACKING ON BCAST in time" "$D/o.log" &&
	ok "11. the first BCAST answered after the timeout: asked again on a new connection, on" ||
	bad "11. slow BCAST: bcast $(wt 'w["bcast"]'), the replicas heard $nb BCAST(s), log: $(grep -m2 'CLIENT TRACKING' "$D/o.log" | tr '\n' '|')"
stop
unfake

# ---- 12. a delete Redis confirms is a tombstone even where the key is not held -----------------
# a SET of the key pushed from the other node may be on its way: without the tombstone it stays
cnode() { # cnode <name> <n> <tcp> <resp> <http>
	{ cat <<C
[daemon]
workers = 2
log_level = notice
state_dir = $D/state$2
[memory]
arena_mb = 64
[secrets]
client = upwt-client-secret
cluster = upwt-cluster-secret
[listen]
tcp = 127.0.0.1:$3
resp = 127.0.0.1:$4
http = 127.0.0.1:$5
plaintext = loopback
[cluster]
multicast = 239.255.78.23:19890
advertise = 127.0.82.$2
mode = eager
collections = 0
[collection 0]
buckets_log2 = 10
upstream = redis://127.0.0.1:$P1, redis://127.0.0.1:$P2, redis://127.0.0.1:$PM
upstream_role = replica
upstream_writes = through
upstream_prefixes = *
upstream_timeout_ms = 1000
upstream_negative_ms = 1000
C
	} > "$D/$1.conf"; chmod 600 "$D/$1.conf"
	rm -rf "$D/state$2"; mkdir -p "$D/state$2"
}
cst() { # cst <http port> <python expr over s (the whole /stats)>
	python3 -c 'import json,sys,urllib.request
s=json.loads(urllib.request.urlopen("http://127.0.0.1:%s/stats" % sys.argv[1], timeout=5).read())
print(eval(sys.argv[2]))' "$1" "$2" 2>/dev/null
}
respb() { _r=$RESP; RESP=$RESPB; resp "$@"; RESP=$_r; }   # the same, at node B
fakes
cnode ca 1 $TCP $RESP $HTTP; cnode cb 2 $TCPB $RESPB $HTTPB
PERFCACHED_ALERT_FAST=60 "$BIN" -f "$D/ca.conf" > "$D/ca.log" 2>&1 & PID=$!
PERFCACHED_ALERT_FAST=60 "$BIN" -f "$D/cb.conf" > "$D/cb.log" 2>&1 & PIDB=$!
# peers_up counts a joiner still CONNECTING, whose RESP door answers -LOADING: both ready too
waitfor 30 '[ "$(cst $HTTP "s[\"cluster\"][\"peers_up\"]")" = 1 ] && [ "$(cst $HTTPB "s[\"cluster\"][\"peers_up\"]")" = 1 ] && [ "$(cst $HTTP "s[\"state\"]")" = ready ] && [ "$(cst $HTTPB "s[\"state\"]")" = ready ]'
[ "$(cst $HTTPB 's["cluster"]["peers_up"]')" = 1 ] && ok "12. two eager nodes writing through, joined" ||
	bad "12. the fleet did not form: A $(cst $HTTP 's["cluster"]["peers_up"]'), B $(cst $HTTPB 's["cluster"]["peers_up"]')"
waitfor 5 '[ "$(cst $HTTPB "[c for c in s[\"collections\"] if c[\"name\"]==\"0\"][0][\"upstream\"][\"write_through\"][\"target\"]")" = "127.0.0.1:'$PM'" ]'
t0=$(cst $HTTPB 's["cluster"]["tomb_sent"]')
r=$(respb DEL z:absent)
waitfor 5 '[ "$(cst $HTTPB "s[\"cluster\"][\"tomb_sent\"] > '"${t0:-0}"'")" = True ]'
[ "$r" = "0" ] && [ "$(cst $HTTPB "s['cluster']['tomb_sent'] > ${t0:-0}")" = True ] &&
	ok "12. DEL of a key no node holds: Redis says 0, and node B still sent a tombstone" ||
	bad "12. DEL z:absent: $r; B's tomb_sent $(cst $HTTPB 's["cluster"]["tomb_sent"]') (was $t0)"
# the race it is for, as near as a test can get: SET through A, DEL through B at once
python3 - $RESP $RESPB <<'PY'
import socket, sys
a = socket.create_connection(("127.0.0.1", int(sys.argv[1])), 5)
b = socket.create_connection(("127.0.0.1", int(sys.argv[2])), 5)
a.sendall(b"*3\r\n$3\r\nSET\r\n$3\r\nz:1\r\n$1\r\nv\r\n")
b.sendall(b"*2\r\n$3\r\nDEL\r\n$3\r\nz:1\r\n")
a.makefile("rb").readline(); b.makefile("rb").readline()
PY
sleep 2
ga=$(resp GET z:1); gb=$(respb GET z:1); gm=$(mdata m z:1 value)
agree=no
if [ "$ga" = "$gb" ]; then
	if [ "$gm" = None ]; then [ "$ga" = None ] && agree=yes; else [ "$ga" != None ] && agree=yes; fi
fi
[ $agree = yes ] && ok "12. SET through A and DEL through B at once: both nodes agree with Redis ($ga, Redis $gm)" ||
	bad "12. after SET via A + DEL via B: A $ga, B $gb, Redis $gm"
kill $PID $PIDB 2>/dev/null; wait $PID $PIDB 2>/dev/null; PID= PIDB=

# ---- 12b. members that disagree on a collection's upstream settings ----------------------------
# B on allow beside A on through: neither is the majority, so both raise config.0.writes
cnode ca 1 $TCP $RESP $HTTP; cnode cb 2 $TCPB $RESPB $HTTPB
sed -i 's/^upstream_writes = through$/upstream_writes = allow/' "$D/cb.conf"
PERFCACHED_ALERT_FAST=60 "$BIN" -f "$D/ca.conf" > "$D/ca2.log" 2>&1 & PID=$!
PERFCACHED_ALERT_FAST=60 "$BIN" -f "$D/cb.conf" > "$D/cb2.log" 2>&1 & PIDB=$!
waitfor 30 '[ "$(cst $HTTP "s[\"cluster\"][\"peers_up\"]")" = 1 ] && [ "$(cst $HTTPB "s[\"cluster\"][\"peers_up\"]")" = 1 ]'
cfga() { cst "$1" '[a["text"] for a in s["alerts"]["active"] if a["key"] == "config.0.writes"][:1]'; }
waitfor 20 '[ "$(cfga $HTTP)" != "[]" ] && [ "$(cfga $HTTPB)" != "[]" ]'
ta=$(cfga $HTTP); tb=$(cfga $HTTPB)
case "$ta" in *"upstream_writes differs on node "*"(127.0.82.2)"*"hold through"*) ok "12b. A raises config.0.writes naming B: $ta" ;;
*) bad "12b. A's config.0.writes: $ta" ;; esac
case "$tb" in *"upstream_writes differs on node "*"(127.0.82.1)"*"hold allow"*) ok "12b. and B raises it naming A: $tb" ;;
*) bad "12b. B's config.0.writes: $tb" ;; esac
r=$(python3 -c 'import json,sys,urllib.request
m=json.loads(urllib.request.urlopen("http://127.0.0.1:%s/members" % sys.argv[1], timeout=5).read())["members"]
print([x.get("config_differs") for x in m if not x.get("self")])' $HTTP 2>&1)
echo "$r" | grep -q '\[collection 0\] upstream_writes' && ok "12b. /members names the setting on B's entry: $r" ||
	bad "12b. A's /members config_differs: $r"
kill $PID $PIDB 2>/dev/null; wait $PID $PIDB 2>/dev/null; PID= PIDB=
unfake

# ---- 13. the writer's own credential ------------------------------------------------------------
# readers' credential only: NOPERM on a write; upstream_write_user: the writer alone writes
acl='"acl": {"reader": {"pw": "rpw"}, "writer": {"pw": "wpw", "write": true}}'
fakes
ctl m '{"role": "master", "accept_writes": true, "replicate_to": ["'"$D"'/up1", "'"$D"'/up2"], '"$acl"'}'
ctl 1 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM', '"$acl"'}'
ctl 2 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM', '"$acl"'}'
conf w1 "upstream_password = rpw"
sed -i 's#redis://127#redis://reader@127#g' "$D/w1.conf"
start w1 || bad "13. start w1: $(grep -m2 -E 'ERROR|CRIT' "$D/w1.log")"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ]'
r=$(resp SET w:1 v1)
echo "$r" | grep -q NOPERM && [ "$(mdata m w:1 value)" = None ] && grep -q '^reader SET$' "$D/upm/noperm" &&
	ok "13. the readers' credential only: the write meets Redis's NOPERM, nothing applied" ||
	bad "13. w1 SET: $r; M w:1 $(mdata m w:1 value)"
stop
conf w2 "upstream_password = rpw" "upstream_write_user = writer" "upstream_write_password = wpw"
sed -i 's#redis://127#redis://reader@127#g' "$D/w2.conf"
: > "$D/upm/auth"; : > "$D/up1/auth"; : > "$D/up2/auth"; rm -f "$D/upm/noperm"
start w2 || bad "13. start w2: $(grep -m2 -E 'ERROR|CRIT' "$D/w2.log")"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ]'
r=$(resp SET w:2 v2)
[ "$r" = "'+OK'" ] && [ "$(mdata m w:2 value)" = v2 ] && [ ! -s "$D/upm/noperm" ] && grep -q '^writer ok$' "$D/upm/auth" &&
	ok "13. upstream_write_user/password: the writer authenticates as writer, the write applied" ||
	bad "13. w2 SET: $r; M w:2 $(mdata m w:2 value); auth $(tr '\n' '|' < "$D/upm/auth")"
python3 - $PM <<'PY'                           # another client, as writer
import socket, sys
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), 5)
a = [[b"AUTH", b"writer", b"wpw"], [b"SET", b"w:3", b"there"]]
s.sendall(b"".join(b"*%d\r\n" % len(c) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in c) for c in a))
f = s.makefile("rb"); f.readline(); f.readline()
PY
r=$(resp GET w:3)
[ "$r" = "'there'" ] && cat "$D/up1/auth" "$D/up2/auth" | grep -q '^reader ok$' &&
	ok "13. reads still go to a replica as reader" || bad "13. GET w:3 $r; replicas: $(cat "$D/up1/auth" "$D/up2/auth" | sort | uniq -c | tr '\n' '|')"
grep -q -E 'wpw|rpw' "$D/w2.log" && bad "13. a password reached the log" || ok "13. neither password is in the log"
stop
unfake

# ---- 14. the keys the fleet owned before through: counted, and upfilled -------------------------
# upfill writes each with NX (a hash skipped, Redis's own value kept) and reports how each compared
upf() { # upf <0|1 privileged> [stop|check] - the upfill method; prints its result or error
	python3 - $TCP "$1" "$T" "${2:-}" <<'PY' 2>&1
import json, socket, sys
sys.path.insert(0, sys.argv[3])
import pcnative
f = pcnative.wrap(socket.create_connection(("127.0.0.1", int(sys.argv[1])), 10))
if sys.argv[2] == "1":
    pcnative.call(f, "enable", secret="upwt-enable")
p = {"col": "0"}
if sys.argv[4] == "stop":
    p["stop"] = True
if sys.argv[4] == "check":
    p["check"] = True
r = pcnative.call(f, "upfill", **p)
print(json.dumps(r.get("result", r.get("error"))))
PY
}
fakes
# a WAL: the keys written under allow must come back after the restart under through
rm -rf "$D/wal14"; mkdir -p "$D/wal14"
WAL14='[wal]
dir = '"$D"'/wal14
probe = no
fsync = always
save = off'
conf u1 "$WAL14"
sed -i -e 's/^upstream_writes = through$/upstream_writes = allow/' -e 's/^client = upwt-client-secret$/&\nenable = upwt-enable/' "$D/u1.conf"
start u1 || bad "14. start u1 (allow): $(grep -m2 -E 'ERROR|CRIT' "$D/u1.log")"
resp SET u:1 a > /dev/null; resp SET u:2 b EX 100 > /dev/null
resp JSON.SET u:3 '$' '{"x":1}' EX 100 > /dev/null; resp HSET u:4 f v > /dev/null
resp SET u:5 mine > /dev/null; resp JSON.SET u:6 '$' '{"y":"mine"}' EX 100 > /dev/null
resp SET u:7 same > /dev/null; resp SET u:8 lag EX 100 > /dev/null    # S400
resp JSON.SET u:9 '$' '{"a": 1, "b": [1, 2.0]}' > /dev/null
resp JSON.SET u:10 '$' '{"p": 1, "q": [1, 2], "r": "s"}' > /dev/null
resp JSON.SET u:11 '$' '{"a": 1, "b": 2, "c": 3, "d": 4}' > /dev/null
resp JSON.SET u:12 '$' '{"\u006e": "x", "m": 1}' > /dev/null
DEEP=$(python3 -c 'print("[" * 70 + "1.0" + "]" * 70)'); DEEPR=$(python3 -c 'print("[" * 70 + "1" + "]" * 70)')
resp JSON.SET u:13 '$' "$DEEP" > /dev/null                            # S402: past the depth limit
[ "$(mdata m u:1 value)" = None ] && [ "$(resp GET u:1)" = "'a'" ] && ok "14. under allow: u:1-u:6 are the fleet's own, none on the master" ||
	bad "14. allow writes: GET u:1 $(resp GET u:1), M $(mdata m u:1 value)"
r=$(upf 1); echo "$r" | grep -q 'needs upstream_writes = through' && ok "14. upfill on an allow collection is refused" || bad "14. upfill under allow: $r"
stop
rawm SET u:5 theirs > /dev/null                  # Redis gets these while the node is down
rawm JSON.SET u:6 '$' '{"y":"theirs"}' > /dev/null
rawm SET u:7 same > /dev/null; rawm SET u:8 lag EX 5000 > /dev/null   # S400: same, retimed
rawm JSON.SET u:9 '$' '{"a":1,"b":[1,2]}' > /dev/null                 # the same document
rawm JSON.SET u:10 '$' '{"p":1,"q":[1,2],"r":"s"}' > /dev/null         # spacing only
rawm JSON.SET u:11 '$' '{"d":4,"c":3,"b":2,"a":1}' > /dev/null         # the other order
rawm JSON.SET u:12 '$' '{"n":"x","m":1}' > /dev/null                   # the name unescaped
rawm JSON.SET u:13 '$' "$DEEPR" > /dev/null                           # the same, too deep to walk
conf u2 "$WAL14"
sed -i 's/^client = upwt-client-secret$/&\nenable = upwt-enable/' "$D/u2.conf"
KEEP=1 start u2 || bad "14. restart under through: $(grep -m2 -E 'ERROR|CRIT' "$D/u2.log")"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ]'
r=$(upf 0); echo "$r" | grep -qi -E 'privileg|enable' && ok "14. upfill without privilege is refused" || bad "14. unprivileged upfill: $r"
# check first - it reads the master and writes nothing
nw=$(wc -l < "$D/upm/writes")
r=$(upf 1 check); echo "$r" | grep -q '"upfill": "checking"' && ok "14. upfill check starts" || bad "14. upfill check: $r"
waitfor 10 '[ "$(wt "w[\"upfill\"][\"state\"]")" = done ]'
c=$(wt '(w["upfill"]["mode"], w["upfill"]["found"], w["upfill"]["missing"], w["upfill"]["skipped"], w["upfill"]["redis_had"], w["upfill"]["redis_same"], w["upfill"]["redis_retimed"], w["upfill"]["redis_differed"], w["upfill"]["written"], w["upfill"]["errors"], w["upfill"]["uncompared"], w["upfill"]["compared_text"], w["upfill"]["compared_walked"])')
cc=$(wt '(w["upfill"]["mode"], w["upfill"]["missing"], w["upfill"]["skipped"], w["upfill"]["written"], w["upfill"]["errors"], w["upfill"]["found"] == w["upfill"]["missing"] + w["upfill"]["skipped"] + w["upfill"]["redis_had"], w["upfill"]["redis_had"] == w["upfill"]["redis_same"] + w["upfill"]["redis_retimed"] + w["upfill"]["redis_differed"] + w["upfill"]["uncompared"], w["upfill"]["redis_had"] == w["upfill"]["compared_text"] + w["upfill"]["compared_walked"] + w["upfill"]["uncompared"])')
[ "$cc" = "('check', 3, 1, 0, 0, True, True, True)" ] &&
	ok "14. check: u:1-u:3 Redis lacks, the hash skipped, nothing written, no errors; found = missing + skipped + Redis had = same + retimed + differed + uncompared = text + walked + uncompared ($c)" ||
	bad "14. check (mode, found, missing, skipped, redis_had, same, retimed, differed, written, errors): $c"
[ "$(wc -l < "$D/upm/writes")" = "$nw" ] && [ "$(mdata m u:1 value)" = None ] && [ "$(mdata m u:5 value)" = theirs ] &&
	ok "14. check wrote nothing to the master" || bad "14. check wrote: $(tail -n +$((nw + 1)) "$D/upm/writes" | tr '\n' '|')"
r=$(upf 1); echo "$r" | grep -q '"upfill": "started"' && ok "14. upfill starts" || bad "14. upfill: $r"
waitfor 10 '[ "$(wt "w[\"upfill\"][\"state\"]")" = done ]'
u=$(wt '(w["upfill"]["state"], w["upfill"]["found"], w["upfill"]["written"], w["upfill"]["redis_had"], w["upfill"]["skipped"], w["upfill"]["errors"], w["fleet_owned"])')
# exact on the sweep (u:1-u:3 written, the hash skipped, no errors, the hash still the fleet's own)
# and on the arithmetic; the sweep may miss Redis's u:5 or u:6, their outcome right either way
u2c=$(wt '(w["upfill"]["state"], w["upfill"]["written"], w["upfill"]["skipped"], w["upfill"]["errors"], w["fleet_owned"], w["upfill"]["found"] == w["upfill"]["written"] + w["upfill"]["skipped"] + w["upfill"]["redis_had"], w["upfill"]["redis_had"] in range(10))')
[ "$u2c" = "('done', 3, 1, 0, 1, True, True)" ] &&
	ok "14. upfill done: 3 written, the hash skipped, no errors, 1 key still the fleet's own; found = written + skipped + Redis had ($u)" ||
	bad "14. upfill (state, found, written, redis_had, skipped, errors, fleet_owned): $u"
case "$u" in *"'done', "[4-9]","*|*"'done', 1"[0-2]","*)
	# likely the master's changes reached the restarted node as invalidations before the sweep;
	# Redis's value wins either way, and the fake's pushes and the node's lines say which
	echo "  info 14. not all of Redis's keys were found by the sweep () - NX lines on the master: $(grep -E '^(SET u:[578]|JSON.SET u:(9|1[0-3]))' "$D/upm/writes" | cut -c 1-80 | tr '\n' '|'); the fake's pushes naming u:5-u:13: $(grep -E 'u:([5-9]|1[0-3])' "$D/upm/pushes" 2>/dev/null | tr '\n' '|'); the node on them: $(grep -E 'u:([5-9]|1[0-3])' "$D/u2.log" 2>/dev/null | head -8 | cut -c 1-160 | tr '\n' '|')";;
esac
grep -q '^SET u:1 a NX$' "$D/upm/writes" && grep -q -E '^SET u:2 b NX PX [0-9]+$' "$D/upm/writes" &&
	[ "$(mdata m u:1 value)" = a ] && [ "$(mdata m u:2 value)" = b ] && [ "$(mdata m u:2 exp_ms)" != None ] &&
	ok "14. strings written with NX, the TTL as PX" || bad "14. strings: $(grep -E 'u:[12]' "$D/upm/writes" | tr '\n' '|')"
grep -q '^JSON.SET u:3 \$ {"x":1} NX$' "$D/upm/writes" && grep -q -E '^PEXPIRE u:3 [0-9]+$' "$D/upm/writes" &&
	[ "$(mdata m u:3 value)" = "{'x': 1}" ] &&
	ok "14. the document: JSON.SET \$ NX, then its PEXPIRE" || bad "14. u:3: $(grep 'u:3' "$D/upm/writes" | tr '\n' '|')"
[ "$(mdata m u:5 value)" = theirs ] && [ "$(mdata m u:6 value)" = "{'y': 'theirs'}" ] && ! grep -q 'PEXPIRE u:6' "$D/upm/writes" &&
	[ "$(resp GET u:5)" = "'theirs'" ] &&
	ok "14. NX respected: Redis's u:5 and u:6 kept (no PEXPIRE on u:6), and the node reads Redis's value" ||
	bad "14. NX: M u:5 $(mdata m u:5 value), u:6 $(mdata m u:6 value), GET u:5 $(resp GET u:5); $(grep 'u:6' "$D/upm/writes" | tr '\n' '|')"
[ "$(mdata m u:4 value)" = None ] && [ "$(resp HGET u:4 f)" = "'v'" ] && ok "14. the hash stays the fleet's own" || bad "14. u:4: M $(mdata m u:4 value)"
# how Redis's values compared: all thirteen found is exact; with fewer found (the info line
# above) the run must still agree with the check before it
f=$(wt '(w["upfill"]["mode"], w["upfill"]["found"], w["upfill"]["redis_had"] == w["upfill"]["redis_same"] + w["upfill"]["redis_retimed"] + w["upfill"]["redis_differed"] + w["upfill"]["uncompared"], w["upfill"]["redis_had"] == w["upfill"]["compared_text"] + w["upfill"]["compared_walked"] + w["upfill"]["uncompared"])')
s4=$(wt '(w["upfill"]["redis_same"], w["upfill"]["redis_retimed"], w["upfill"]["redis_differed"], w["upfill"]["uncompared"], w["upfill"]["compared_text"], w["upfill"]["compared_walked"])')
c4=$(echo "$c" | python3 -c 'import ast,sys; t=ast.literal_eval(sys.stdin.read()); print((t[5], t[6], t[7], t[10], t[11], t[12]))' 2>/dev/null)
case "$f" in
"('fill', 13, True, True)") [ "$s4" = "(5, 1, 2, 1, 4, 4)" ] && [ "$c4" = "$s4" ] &&
	ok "14. S400/S402: of what Redis had, 5 the same (the text pass, the walk, the lookup, an escape), 1 retimed, 2 different, 1 uncompared (too deep); 4 by their text, 4 walked - as the check said" ||
	bad "14. S400 (same, retimed, differed): run $s4, check $c4";;
"('fill', "*", True, True)") [ "$c4" = "$s4" ] &&
	ok "14. S400: not all found ($f); the run's (same, retimed, differed) $s4 agree with the check's" ||
	bad "14. S400: run $s4, check $c4 ($f)";;
*) bad "14. S400: (mode, found, Redis had = same + retimed + differed) $f";;
esac
nr=$(grep -c "upfill: Redis holds '" "$D/u2.log"); nc=$(grep -c "upfill check: Redis holds '" "$D/u2.log")
[ "$nr" = "$(echo "$s4" | python3 -c 'import ast,sys; print(ast.literal_eval(sys.stdin.read())[2])')" ] && [ "$nc" = "$(echo "$s4" | python3 -c 'import ast,sys; print(ast.literal_eval(sys.stdin.read())[2])')" ] &&
	! grep -q -E "upfill( check)?: Redis holds 'u:([1-4789]|1[0-3])'" "$D/u2.log" &&
	ok "14. S400: each key that differed is named once by the check and once by the run, no other" ||
	bad "14. S400 named: run $nr, check $nc, differed $s4: $(grep -E 'upfill( check)?: Redis holds' "$D/u2.log" | cut -c 1-200 | tr '\n' '|')"
grep -E 'upfill' "$D/u2.log" | grep -q -E 'theirs|mine|lag|"y"' && bad "14. S400: a value reached the log: $(grep -E 'upfill' "$D/u2.log" | grep -E 'theirs|mine|lag' | head -2 | cut -c 1-200)" ||
	ok "14. S400: no value is in the log"
stop
unfake

# ---- 15. writes in flight together, in order ----------------------------------------------------
# 48 clients behind a slow master: the writer sends each batch in one round, reads answers in order
fakes
ctl m '{"role": "master", "accept_writes": true, "write_delay_ms": 20, "replicate_to": ["'"$D"'/up1", "'"$D"'/up2"]}'
conf p
# 48 writes at 20 ms each are ~960 ms of the master's time and the deadline runs from the
# queueing: 5 s keeps the last write off its deadline
sed -i 's/^upstream_timeout_ms = 1000$/upstream_timeout_ms = 5000/' "$D/p.conf"
start p || bad "15. start: $(grep -m2 -E 'ERROR|CRIT' "$D/p.log")"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ]'
r=$(python3 - $RESP <<'PY'
import socket, sys, threading
port, res = int(sys.argv[1]), {}
def one(i):
    k = b"p:%d" % i if i < 40 else b"p:same"
    v = b"v%d" % i
    s = socket.create_connection(("127.0.0.1", port), 20)
    s.sendall(b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n" % (len(k), k, len(v), v))
    res[i] = s.makefile("rb").readline().strip()
t = [threading.Thread(target=one, args=(i,)) for i in range(48)]
[x.start() for x in t]; [x.join() for x in t]
print(sum(1 for v in res.values() if v == b"+OK"), "|".join(sorted(set(v.decode("latin-1")[:90] for v in res.values() if v != b"+OK"))))
PY
)
[ "${r%% *}" = 48 ] && ok "15. 48 writes at once: every one applied, answered OK" || bad "15. answered OK: $r of 48"
miss=""; for i in $(seq 0 39); do
	[ "$(mdata m p:$i value)" = "v$i" ] && [ "$(resp GET p:$i)" = "'v$i'" ] || miss="$miss p:$i"
done
[ -z "$miss" ] && ok "15. the master and the node hold all 40 values" || bad "15. missing or different:$miss"
ms=$(mdata m p:same value); ns=$(resp GET p:same)
[ "'$ms'" = "$ns" ] && ok "15. eight writers on one key: the node agrees with Redis ($ms)" || bad "15. p:same: Redis $ms, node $ns"
[ "$(wt 'w["pipelined"] > 0')" = True ] && ok "15. writes went in rounds with others (pipelined $(wt 'w["pipelined"]'))" ||
	bad "15. pipelined $(wt 'w["pipelined"]')"
stop
unfake

# ---- 16. a written-through key's mark without its record ----------------------------------------
# a lone "t" mark survives an invalidation (its record may still land); a read drops it, reads Redis
nativec() { # nativec <json request> - one CMD frame at the native door, its collection as given
	python3 - $TCP "$1" "$T" <<'PY' 2>&1
import json, socket, sys
sys.path.insert(0, sys.argv[3])
import pcnative
f = pcnative.wrap(socket.create_connection(("127.0.0.1", int(sys.argv[1])), 10))
r = json.loads(sys.argv[2]); r["jsonrpc"] = "2.0"; r["id"] = 1
f.write((json.dumps(r) + "\n").encode()); f.flush()
m = json.loads(f.readline())
print(json.dumps(m.get("result", m.get("error"))))
PY
}
mark() { # mark <key> - the companion's entry for it: its value, or None
	nativec '{"method": "get", "params": {"col": "0.nofall", "key": "'"$1"'"}}' |
		python3 -c 'import json, sys; r = json.loads(sys.stdin.read()); print(r.get("value") if isinstance(r, dict) and r.get("found") else None)'
}
fakes
rawm SET s:2 there > /dev/null         # (b)'s key: in Redis before the node subscribes - no invalidation
sleep 0.3
conf s
start s || bad "16. start: $(grep -m2 -E 'ERROR|CRIT' "$D/s.log")"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ] && [ "$(wt "w[\"bcast\"]")" = on ]'
# the node's own write comes back as an invalidation too (no NOLOOP; each fake pushes within
# ~50 ms), so on one node the usual path is: the record and its mark stored, then both dropped
has_rec() { # has_rec <key> - 1 when the collection ITSELF holds a record for it (the shadow not read)
	nativec '{"method": "scan", "params": {"col": "0", "match": "'"$1"'", "count": 1000}}' |
		python3 -c 'import json, sys; r = json.loads(sys.stdin.read()); print(1 if isinstance(r, dict) and any(i.get("k") == sys.argv[1] for i in r.get("items", [])) else 0)' "$1"
}
i0=$(wt 'w["invalidated"]')
r=$(resp SET s:1 mine)
[ "$r" = "'+OK'" ] && ok "16. s:1 written through" || bad "16. SET s:1: $r"
waitfor 5 '[ "$(wt "w[\"invalidated\"]")" != "'"$i0"'" ]'
sleep 0.3                              # every fake's push in: M, R1 and R2 each push the change
m1=$(mark s:1); h1=$(has_rec s:1); b0=$(wt 'w["bare_marks"]')
# both gone (the usual), or both still there (a push that beat the apply) - never the mark alone
{ { [ "$m1" = None ] && [ "$h1" = 0 ]; } || { [ "$m1" = t ] && [ "$h1" = 1 ]; }; } &&
	ok "16. (a) the node's own write came back as an invalidation: the record and its mark went together (mark $m1, record $h1)" ||
	bad "16. (a) after the invalidation: mark $m1, record $h1, invalidated $i0 -> $(wt 'w["invalidated"]')"
[ "$(resp GET s:1)" = "'mine'" ] && [ "$(wt 'w["bare_marks"]')" = "$b0" ] &&
	ok "16. (a) the next read cost nothing new: 'mine', bare_marks unchanged" ||
	bad "16. (a) GET s:1 $(resp GET s:1), bare_marks $b0 -> $(wt 'w["bare_marks"]')"
r=$(nativec '{"method": "set", "params": {"col": "0.nofall", "key": "s:2", "value": "t"}}')
[ "$(mark s:2)" = t ] && [ "$(resp GET s:2)" = "'there'" ] && [ "$(mark s:2)" = None ] &&
	[ "$(wt 'w["bare_marks"]')" = "$((b0 + 1))" ] &&
	ok "16. (b) a t mark planted with no record: the read drops it (bare_marks +1) and answers Redis's 'there' (rc7: nil)" ||
	bad "16. (b) planted ($r): GET s:2 $(resp GET s:2), mark $(mark s:2), bare_marks $(wt 'w["bare_marks"]')"
# (c) a t mark that landed before its record: the invalidation leaves it, the read drops it
nativec '{"method": "set", "params": {"col": "0.nofall", "key": "s:3", "value": "t"}}' > /dev/null
rawm SET s:3 x > /dev/null
waitfor 5 'grep -q "s:3" "$D/upm/pushes" 2>/dev/null'
sleep 0.3
[ "$(mark s:3)" = t ] && [ "$(wt 'w["bare_marks"]')" = "$((b0 + 1))" ] &&
	ok "16. (c) an invalidation found the t mark without its record and kept it (rc7 drops it)" ||
	bad "16. (c) after the invalidation: mark $(mark s:3), bare_marks $(wt 'w["bare_marks"]'); pushes: $(grep 's:3' "$D/upm/pushes" 2>/dev/null | tr '\n' '|')"
[ "$(resp GET s:3)" = "'x'" ] && [ "$(mark s:3)" = None ] && [ "$(wt 'w["bare_marks"]')" = "$((b0 + 2))" ] &&
	ok "16. (c) the read dropped it and answered Redis's 'x'" ||
	bad "16. (c) GET s:3 $(resp GET s:3), mark $(mark s:3), bare_marks $(wt 'w["bare_marks"]')"
# (d) a lone "1" (the fleet's own) still goes on an invalidation
nativec '{"method": "set", "params": {"col": "0.nofall", "key": "s:4", "value": "1"}}' > /dev/null
i1=$(wt 'w["invalidated"]')
rawm SET s:4 y > /dev/null
waitfor 5 '[ "$(wt "w[\"invalidated\"]")" != "'"$i1"'" ]'
[ "$(mark s:4)" = None ] && [ "$(wt 'w["invalidated"]')" != "$i1" ] &&
	ok "16. (d) a lone 1 mark went on the invalidation, as before" ||
	bad "16. (d) mark $(mark s:4), invalidated $i1 -> $(wt 'w["invalidated"]')"
stop
unfake

# ---- 17. the sweeps' byte rate ------------------------------------------------------------------
# 768 keys of 4 KB drained at upstream_drain_mb_rate 1 take at least 2 s: three batches, each waits
fakes
python3 - "$D" <<'PY'
import json, os, sys
d = {"d:%04d" % i: {"type": "string", "value": ("d%04d-" % i).ljust(4096, "x")} for i in range(768)}
for n in ("upm", "up1", "up2"):
    p = os.path.join(sys.argv[1], n, "data.json")
    json.dump(d, open(p + ".t", "w")); os.replace(p + ".t", p)
PY
conf b "upstream_drain_mb_rate = 1"
sed -i -e 's/^upstream_writes = through$/upstream_writes = allow/' -e 's/^client = upwt-client-secret$/&\nenable = upwt-enable/' "$D/b.conf"
start b || bad "17. start with upstream_drain_mb_rate = 1: $(grep -m2 -E 'ERROR|CRIT|unknown' "$D/b.log")"
dst() { python3 -c 'import json,sys,urllib.request
s=json.loads(urllib.request.urlopen("http://127.0.0.1:'$HTTP'/stats",timeout=5).read())
d=[c for c in s["collections"] if c["name"]=="0"][0]["upstream"]["drain"]
print(eval(sys.argv[1]))' "$1" 2>/dev/null; }
r=$(python3 - $TCP "$T" <<'PY' 2>&1
import json, socket, sys
sys.path.insert(0, sys.argv[2])
import pcnative
f = pcnative.wrap(socket.create_connection(("127.0.0.1", int(sys.argv[1])), 10))
pcnative.call(f, "enable", secret="upwt-enable")
r = pcnative.call(f, "updrain", col="0")
print(json.dumps(r.get("result", r.get("error"))))
PY
)
echo "$r" | grep -q started && ok "17. updrain starts at 1 MB a second" || bad "17. updrain: $r"
waitfor 30 '[ "$(dst "d[\"state\"]")" = done ]'
d17=$(dst '(d["state"], d["taken_over"], d["bytes"], d["errors"], d["finished"] - d["started"] >= 2)')
[ "$d17" = "('done', 768, 3145728, 0, True)" ] &&
	ok "17. 3 MB drained at 1 MB a second: all 768 taken over, 3,145,728 bytes counted, at least 2 s" ||
	bad "17. drain (state, taken_over, bytes, errors, took >= 2 s): $d17 - $(grep -m1 'drain sweep' "$D/b.log" | cut -c 1-200)"
grep -q 'at most 5000 keys and 1 MB a second' "$D/b.log" && ok "17. the sweep's start line names both caps" ||
	bad "17. start line: $(grep -m1 'drain sweep starts' "$D/b.log" | cut -c 1-200)"
stop
# ---- 18. a local drop is never replayed to a peer as a delete -----------------------------------
# a drop on invalidation, a startup flush or a lone mark is retained LOCAL, never replayed to a peer
cconf() { # cconf <n> - member n (1 or 2) of a two-node eager fleet, write-through to the fakes
	mkdir -p "$D/c$1/state" "$D/c$1/wal"
	cat > "$D/c$1.conf" <<C
[daemon]
workers = 2
log_level = notice
state_dir = $D/c$1/state
[memory]
arena_mb = 64
[secrets]
client = upwt-client-secret
cluster = upwt-cluster-secret
[listen]
tcp = 127.0.60.$1:20881
resp = 127.0.60.$1:20883
http = 127.0.60.$1:20885
plaintext = loopback
[cluster]
multicast = 239.255.80.60:18796
advertise = 127.0.60.$1
mode = eager
collections = 0
tombstone_retain_s = 900
[wal]
dir = $D/c$1/wal
probe = no
fsync = no
save = off
[collection 0]
buckets_log2 = 10
upstream = redis://127.0.0.1:$P1, redis://127.0.0.1:$P2, redis://127.0.0.1:$PM
upstream_role = replica
upstream_writes = through
upstream_prefixes = *
upstream_timeout_ms = 1000
upstream_negative_ms = 1000
C
	[ -n "${2:-}" ] && echo "$2" >> "$D/c$1.conf"   # (d): a [collection 0] line appended
	chmod 600 "$D/c$1.conf"
}
cstart() { # cstart <n> - its log $D/c<n>.log (appended across restarts: a NEW ready line is waited for)
	# grep -c gives one number either way (grep -c || echo 0 printed "0" twice on no match);
	# 30 s, as a member on a loaded runner can be slow to come up
	r0=$(cat "$D/c$1.log" 2>/dev/null | grep -c "perfcached ready")
	# CENV: extra environment for this start (section 23's test knob); env execs, so $! is the daemon
	env ${CENV:-PC_NO_EXTRA=1} PERFCACHED_ALERT_FAST=60 "$BIN" -f "$D/c$1.conf" >> "$D/c$1.log" 2>&1 & eval "CPID$1=\$!"
	i=0; while [ $i -lt 300 ] && [ "$(grep -c "perfcached ready" "$D/c$1.log")" -le "$r0" ]; do sleep 0.1; i=$((i+1)); done
	[ "$(grep -c "perfcached ready" "$D/c$1.log")" -gt "$r0" ]
}
cstop() { # cstop <n> - TERM, then KILL after 10 s: a stop must never hang the suite
	eval "p=\$CPID$1"; kill $p 2>/dev/null
	i=0; while [ $i -lt 100 ] && kill -0 $p 2>/dev/null; do sleep 0.1; i=$((i+1)); done
	kill -9 $p 2>/dev/null; wait $p 2>/dev/null; eval "CPID$1="
}
cst() { # cst <n> <python expr over s (stats), w (write_through), r (cluster.tombstones_retained)>
	timeout 20 python3 -c 'import json,sys,urllib.request
s=json.loads(urllib.request.urlopen("http://127.0.60.'$1':20885/stats", timeout=5).read())
w=[c for c in s["collections"] if c["name"]=="0"][0]["upstream"]["write_through"]
r=s["cluster"].get("tombstones_retained", {})
print(eval(sys.argv[1]))' "$2" 2>/dev/null
}
cresp() { # cresp <n> <args...> - one command at member n's RESP door (POSIX sh: no "${@:2}")
	_n=$1; shift
	timeout 20 python3 - 127.0.60.$_n "$@" <<'PY'
import socket, sys
s = socket.create_connection((sys.argv[1], 20883), 5)
a = [b"AUTH", b"upwt-client-secret"] , [x.encode() for x in sys.argv[2:]]
for c in a:
    s.sendall(b"*%d\r\n" % len(c) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in c))
f = s.makefile("rb"); f.readline()
l = f.readline()
if l.startswith(b"$") and l != b"$-1\r\n":
    print(repr(f.readline().rstrip(b"\r\n").decode("latin-1")))
else:
    print("None" if l == b"$-1\r\n" else l.decode("latin-1").strip())
PY
}
cmark() { # cmark <n> <key> - member n's companion entry for the key, or None
	timeout 20 python3 - 127.0.60.$1 "$2" "$T" <<'PY'
import json, socket, sys
sys.path.insert(0, sys.argv[3])
import pcnative
f = pcnative.wrap(socket.create_connection((sys.argv[1], 20881), 10))
r = pcnative.call(f, "get", col="0.nofall", key=sys.argv[2])
r = r.get("result", r)
print(r.get("value") if isinstance(r, dict) and r.get("found") else None)
PY
}
cplant() { # cplant <n> <key> <mark> - plant a companion entry on member n
	timeout 20 python3 - 127.0.60.$1 "$2" "$3" "$T" <<'PY' > /dev/null
import socket, sys
sys.path.insert(0, sys.argv[4])
import pcnative
f = pcnative.wrap(socket.create_connection((sys.argv[1], 20881), 10))
pcnative.call(f, "set", col="0.nofall", key=sys.argv[2], value=sys.argv[3])
PY
}
fakes
rm -rf "$D/c1" "$D/c2" "$D/c1.log" "$D/c2.log"
cconf 1; cconf 2
cstart 1 || bad "18. member 1 did not start: $(grep -m2 -E 'ERROR|CRIT' "$D/c1.log")"
cstart 2 || bad "18. member 2 did not start: $(grep -m2 -E 'ERROR|CRIT' "$D/c2.log")"
# both READY (a member reconciles with its peer first: the RESP door answers -LOADING until then),
# each with its peer, the writer's master found, broadcast tracking on
waitfor 30 '[ "$(cst 1 "s[\"state\"]")" = ready ] && [ "$(cst 2 "s[\"state\"]")" = ready ] && [ "$(cst 1 "s[\"cluster\"][\"peers_up\"]")" = 1 ] && [ "$(cst 2 "s[\"cluster\"][\"peers_up\"]")" = 1 ] && [ "$(cst 1 "w.get(\"target\")")" = "127.0.0.1:'$PM'" ] && [ "$(cst 1 "w.get(\"bcast\")")" = on ] && [ "$(cst 2 "w.get(\"bcast\")")" = on ]'
[ "$(cst 1 's["state"]')" = ready ] && [ "$(cst 2 's["state"]')" = ready ] && [ "$(cst 1 's["cluster"]["peers_up"]')" = 1 ] && [ "$(cst 2 's["cluster"]["peers_up"]')" = 1 ] &&
	ok "18. two members ready, each tracking Redis (broadcast) and writing through" ||
	bad "18. fleet: state $(cst 1 's["state"]') / $(cst 2 's["state"]'), peers $(cst 1 's["cluster"]["peers_up"]') / $(cst 2 's["cluster"]["peers_up"]'), target $(cst 1 'w.get("target")'), bcast $(cst 1 'w.get("bcast")') / $(cst 2 'w.get("bcast")'); $(tail -2 "$D/c1.log" | cut -c 1-160 | tr '\n' '|')"
# (a) a key written through on member 1: its own invalidation comes back within ~50 ms and drops the
# record and its mark - both retained, as local
i1=$(cst 1 'w["invalidated"]'); l1=$(cst 1 'r.get("local")'); p1=$(cst 1 'r.get("replayed")'); p2=$(cst 2 'r.get("replayed")')
# the replicas take the write 500 ms after the master, as a real replica lags: an echo pushed before
# the reply finds the mark without its record and rightly keeps it, which is no drop to retain
ctl m '{"role": "master", "accept_writes": true, "replicate_to": ["'"$D"'/up1", "'"$D"'/up2"], "replicate_delay_ms": 500}'
r=$(cresp 1 SET w:1 mine)
waitfor 5 '[ "$(cst 1 "w[\"invalidated\"]")" != "'"$i1"'" ]'
# wait for both retentions, bounded: on a loaded ASan runner the mark's drop can come later
waitfor 5 '[ "$(cst 1 "r.get(\"local\")")" = "'"$((l1 + 2))"'" ]'
[ "$r" = "+OK" ] && [ "$(cst 1 'w["invalidated"]')" != "$i1" ] && [ "$(cst 1 'r.get("local")')" = "$((l1 + 2))" ] &&
	ok "18. (a) w:1 written through on member 1, dropped on its own invalidation: the record and its mark retained as local (local $l1 -> $((l1 + 2)))" ||
	bad "18. (a) SET w:1 $r; invalidated $i1 -> $(cst 1 'w["invalidated"]'); local $l1 -> $(cst 1 'r.get("local")') (rc8: 0 - retained as deletes); $(tail -2 "$D/c1.log" | cut -c 1-160 | tr '\n' '|')"
ctl m '{"role": "master", "accept_writes": true, "replicate_to": ["'"$D"'/up1", "'"$D"'/up2"]}'
rawm SET w:1 theirs > /dev/null
waitfor 5 '[ "$(cresp 1 GET w:1)" = "'"'"'theirs'"'"'" ] && [ "$(cresp 2 GET w:1)" = "'"'"'theirs'"'"'" ]'
[ "$(cresp 1 GET w:1)" = "'theirs'" ] && [ "$(cresp 2 GET w:1)" = "'theirs'" ] && ok "18. (a) another client's change in Redis: both read 'theirs'" ||
	bad "18. (a) GET w:1: $(cresp 1 GET w:1) / $(cresp 2 GET w:1)"
# (b) a mark found alone, dropped by a read: retained local too
cplant 1 w:2 t
rawm SET w:2 there > /dev/null
l1=$(cst 1 'r.get("local")')
[ "$(cresp 1 GET w:2)" = "'there'" ] && [ "$(cmark 1 w:2)" = None ] && [ "$(cst 1 'r.get("local")')" = "$((l1 + 1))" ] &&
	ok "18. (b) a lone mark dropped by a read is retained as local (local $l1 -> $((l1 + 1)))" ||
	bad "18. (b) GET w:2 $(cresp 1 GET w:2), mark $(cmark 1 w:2), local $l1 -> $(cst 1 'r.get("local")')"
# (c) member 2 away, then back from a restart: member 1's catch-up replays NOTHING for its local
# drops
i1=$(cst 1 'w["invalidated"]')
r=$(cresp 1 SET w:3 ours)
waitfor 5 '[ "$(cst 1 "w[\"invalidated\"]")" != "'"$i1"'" ]'
[ "$r" = "+OK" ] || bad "18. (c) SET w:3 $r"
cstop 2
sleep 0.5
rawm SET w:3 changed > /dev/null
sleep 0.5
cstart 2 || bad "18. (c) member 2 did not come back: $(grep -m2 -E 'ERROR|CRIT' "$D/c2.log")"
waitfor 20 '[ "$(cst 2 "s[\"state\"]")" = ready ] && [ "$(cst 2 "s[\"cluster\"][\"peers_up\"]")" = 1 ] && [ "$(cst 1 "s[\"cluster\"][\"peers_up\"]")" = 1 ]'
waitfor 10 'grep -q "is back after" "$D/c1.log"'
sleep 3
[ "$(cst 1 'r.get("replayed")')" = "$p1" ] && [ "$(cst 1 'r.get("local")')" -ge 5 ] && ! grep -q "caught up - [1-9]" "$D/c1.log" &&
	ok "18. (c) member 2 back after a restart: member 1 replayed no delete for its $(cst 1 'r.get("local")') local drops (replayed $p1)" ||
	bad "18. (c) member 1 replayed $p1 -> $(cst 1 'r.get("replayed")'), local $(cst 1 'r.get("local")'); $(grep -E 'is back after|caught up - ' "$D/c1.log" | cut -c 17-140 | tr '\n' '|')"
[ "$(cresp 1 GET w:3)" = "'changed'" ] && ok "18. (c) member 1 reads Redis's 'changed'" || bad "18. (c) GET w:3 on member 1: $(cresp 1 GET w:3)"
# (d) a peer's copy of a through record is marked "t" on ARRIVAL (Redis confirmed it); tracking is
# OFF so the eager push delivers it - copies_premarked counts arrivals the author's mark beat
cstop 1; cstop 2
cconf 1 "upstream_tracking = off"; cconf 2 "upstream_tracking = off"
cstart 1 || bad "18. (d) member 1 did not start"
cstart 2 || bad "18. (d) member 2 did not start"
waitfor 30 '[ "$(cst 1 "s[\"state\"]")" = ready ] && [ "$(cst 2 "s[\"state\"]")" = ready ] && [ "$(cst 1 "s[\"cluster\"][\"peers_up\"]")" = 1 ] && [ "$(cst 2 "s[\"cluster\"][\"peers_up\"]")" = 1 ] && [ "$(cst 1 "w.get(\"target\")")" != None ]'
cmp() { cst 2 '(w.get("copies_marked") or 0) + (w.get("copies_premarked") or 0) if w.get("copies_premarked") is not None else None'; }
cm2=$(cmp)
r=$(cresp 1 SET w:5 copyme)
[ "$r" = "+OK" ] || bad "18. (d) SET w:5 $r"
waitfor 10 '[ "$(cmark 1 w:5)" = t ] && [ "$(cresp 2 GET w:5)" = "'"'"'copyme'"'"'" ] && [ "$(cmark 2 w:5)" = t ]'
[ "$(cmark 1 w:5)" = t ] && [ "$(cresp 2 GET w:5)" = "'copyme'" ] && [ "$(cmark 2 w:5)" = t ] && [ "$(cmp)" != None ] && [ "$(cmp)" -gt "${cm2:-0}" ] 2>/dev/null &&
	ok "18. (d) S418: w:5's copy on member 2 arrived marked (copies_marked + copies_premarked $cm2 -> $(cmp): marked $(cst 2 'w.get("copies_marked")'), premarked $(cst 2 'w.get("copies_premarked")'))" ||
	bad "18. (d) marks: member 1 $(cmark 1 w:5), member 2 $(cmark 2 w:5); GET on 2 $(cresp 2 GET w:5); copies_marked + copies_premarked $cm2 -> $(cmp) (rc3: None - the copy's mark is a push of its own, lost to a race)"
cstop 1; cstop 2
unfake

# ---- 19. the echo of a write-through refetches the key ------------------------------------------
# an invalidation inside upstream_echo_ms of this node's own write refetches instead of dropping
ust() { # ust <stat> - collection 0's upstream.<stat>
	python3 -c 'import json,sys,urllib.request
s=json.loads(urllib.request.urlopen("http://127.0.0.1:'$HTTP'/stats", timeout=5).read())
print([c for c in s["collections"] if c["name"]=="0"][0]["upstream"][sys.argv[1]])' "$1" 2>"${DEBUG:-/dev/null}"
}
fakes
conf e
start e || bad "19. start: $(grep -m2 -E 'ERROR|CRIT' "$D/e.log")"
# and every upstream TRACKED, not only the write target: the echo comes back on the tracking
# connections, and a write sent before they are up gets no echo
waitfor 10 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ] && [ "$(wt "w[\"bcast\"]")" = on ] && [ "$(ust tracking)" = True ]'
e0=$(wt 'w["echo_refetches"]'); f0=$(ust fetches)
r=$(resp SET e:1 one)
[ "$r" = "'+OK'" ] && ok "19. e:1 written through" || bad "19. SET e:1: $r"
waitfor 5 '[ "$(wt "w[\"echo_refetches\"]")" != "'"$e0"'" ]'
sleep 0.5                              # every fake's echo in
ec=$(( $(wt 'w["echo_refetches"]') - e0 )); f1=$(ust fetches)
# a second echo arriving while the first refetch is under way joins it (one fetch, two asks)
[ $ec -ge 1 ] && [ $ec -le 3 ] && [ $((f1 - f0)) -ge 1 ] && [ $((f1 - f0)) -le $ec ] &&
	ok "19. (a) the echo of the write refetched e:1 ($ec refetches asked - one per tracked upstream that echoed - $((f1 - f0)) fetched)" ||
	bad "19. (a) echo_refetches +$ec, fetches $f0 -> $f1"
g=$(resp GET e:1); f2=$(ust fetches)
[ "$(has_rec e:1)" = 0 ] && [ "$(ust shadow_entries)" -ge 1 ] && [ "$g" = "'one'" ] && [ "$f2" = "$f1" ] &&
	ok "19. (a) the record went with the echo and its copy answers the read: 'one', no new fetch" ||
	bad "19. (a) record $(has_rec e:1), shadow_entries $(ust shadow_entries), GET $g, fetches $f1 -> $f2"
# (b) a change racing the write, inside the window: the copy that comes back is Redis's
r=$(resp SET e:2 ours); rawm SET e:2 theirs > /dev/null
sleep 0.8
[ "$(resp GET e:2)" = "'theirs'" ] && [ "$(mdata m e:2 value)" = theirs ] &&
	ok "19. (b) a change racing the write inside the window: the copy that came back is Redis's ('theirs')" ||
	bad "19. (b) GET e:2 $(resp GET e:2), master $(mdata m e:2 value)"
# (c) outside the window a change is an invalidation: dropped, the next read fetches
resp SET e:3 old > /dev/null
sleep 2.6                              # past upstream_echo_ms
e1=$(wt 'w["echo_refetches"]'); f3=$(ust fetches); i0=$(ust invalidations)
rawm SET e:3 new > /dev/null
waitfor 5 '[ "$(ust invalidations)" != "'"$i0"'" ]'
sleep 0.3
[ "$(wt 'w["echo_refetches"]')" = "$e1" ] && [ "$(ust fetches)" = "$f3" ] && [ "$(has_rec e:3)" = 0 ] &&
	ok "19. (c) a change 2.6 s after the write is no echo: dropped, not refetched (echo_refetches $e1, fetches $f3)" ||
	bad "19. (c) echo_refetches $e1 -> $(wt 'w["echo_refetches"]'), fetches $f3 -> $(ust fetches), record $(has_rec e:3)"
[ "$(resp GET e:3)" = "'new'" ] && [ "$(ust fetches)" = $((f3 + 1)) ] &&
	ok "19. (c) the next read fetched 'new' (fetches $f3 -> $((f3 + 1)))" ||
	bad "19. (c) GET e:3 $(resp GET e:3), fetches $f3 -> $(ust fetches)"
stop
# (d) upstream_echo_ms = 0: the echo drops the record, the next read fetches
conf z "upstream_echo_ms = 0"
start z || bad "19. (d) start: $(grep -m2 -E 'ERROR|CRIT' "$D/z.log")"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ] && [ "$(wt "w[\"bcast\"]")" = on ]'
i0=$(ust invalidations); f4=$(ust fetches)
resp SET e:4 v4 > /dev/null
waitfor 5 '[ "$(ust invalidations)" != "'"$i0"'" ]'
sleep 0.5
[ "$(wt 'w["echo_refetches"]')" = 0 ] && [ "$(has_rec e:4)" = 0 ] && [ "$(ust fetches)" = "$f4" ] && [ "$(resp GET e:4)" = "'v4'" ] && [ "$(ust fetches)" = $((f4 + 1)) ] &&
	ok "19. (d) upstream_echo_ms = 0: the echo dropped e:4 and the read fetched it (fetches $f4 -> $((f4 + 1)))" ||
	bad "19. (d) echo_refetches $(wt 'w["echo_refetches"]'), record $(has_rec e:4), fetches $f4 -> $(ust fetches), GET $(resp GET e:4), invalidations $i0 -> $(ust invalidations)"
stop
unfake

allheld() { # S434: every rw:1..40 answered from a held copy - its own value, and no fetch for it
	f0=$(ust fetches)
	n=$(python3 - $RESP <<'PY'
import socket, sys
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), 10); f = s.makefile("rwb"); n = 0
for i in range(1, 41):
    k = b"rw:%d" % i
    f.write(b"*2\r\n$3\r\nGET\r\n$%d\r\n%s\r\n" % (len(k), k)); f.flush()
    l = f.readline().strip()
    v = f.readline().strip() if l.startswith(b"$") and l != b"$-1" else None
    n += v == b"v%d" % i
print(n)
PY
)
	echo "$n $(( $(ust fetches) - f0 ))"
}
rwdiag() { # S431: on a failure - each upstream's copies, fetches, flushes, tracking; the run; the log's order
	python3 -c 'import json,urllib.request
s=json.loads(urllib.request.urlopen("http://127.0.0.1:'$HTTP'/stats", timeout=5).read())
u=[c for c in s["collections"] if c["name"]=="0"][0]["upstream"]
print("      per upstream: " + "; ".join("%s shadow %s fetches %s flushes %s tracking %s" % (x.get("addr"), x.get("shadow_entries"), x.get("fetches"), x.get("flushes"), x.get("tracking")) for x in u.get("upstreams", [])))
print("      untracked fills %s, flushes %s, rewarm %s" % (u.get("untracked_fills"), u.get("flushes"), u.get("rewarm")))
print("      fetches %s, fill_failed %s, errors %s, timeouts %s, absent %s, too_big %s, inflight_invalidated %s, inflight_kept %s" % tuple(u.get(k) for k in ("fetches", "fill_failed", "errors", "timeouts", "absent", "too_big", "inflight_invalidated", "inflight_kept")))' 2>&1
	grep -E 'tracking on|tracking connection|tracking of|CLIENT ID|re-warm|gap' "$D/r.log" | tail -10 | cut -c1-170 | sed 's/^/      log: /'
	grep -E 'WARNING|ERROR|CRIT' "$D/r.log" | grep -vE 'tls_verify|mlock|identity' | tail -8 | cut -c1-200 | sed 's/^/      warn: /'
}
# ---- 20. the re-warm after a tracking gap -------------------------------------------------------
# names of records dropped at a gap are refetched in the background, bounded by upstream_rewarm_max
fakes
mkdir -p "$D/wal20"                   # the WAL dir must exist (storage identity)
conf r "[wal]" "dir = $D/wal20" "probe = no" "fsync = no" "save = off"
start r || bad "20. start: $(grep -m2 -E 'ERROR|CRIT' "$D/r.log")"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ] && [ "$(wt "w[\"bcast\"]")" = on ]'
for k in $(seq 1 40); do resp SET "rw:$k" "v$k" > /dev/null; done
# the echo race splits the 40 between records kept and copies refetched (held = both); the scan
# is paged, so the cursor is followed to 0 or a record in the last buckets is missed
nrec() { python3 - $TCP "$T" <<'PY' 2>&1
import json, socket, sys
sys.path.insert(0, sys.argv[2])
import pcnative
f = pcnative.wrap(socket.create_connection(("127.0.0.1", int(sys.argv[1])), 10))
cur, n = 0, 0
while True:
    f.write((json.dumps({"jsonrpc": "2.0", "id": 1, "method": "scan", "params": {"col": "0", "match": "rw:*", "cursor": cur, "count": 1000}}) + "\n").encode()); f.flush()
    r = json.loads(f.readline()).get("result")
    if not isinstance(r, dict):
        break
    n += len(r.get("items", []))
    cur = r.get("cursor", 0)
    if not cur:
        break
print(n)
PY
}
# quiet: the fetches stop moving - the sum above counts a key twice while its record and its
# refetched copy overlap, so it can read 40 with one key still in the air
quiet() {
	q=0; f0=$(ust fetches)
	while [ $q -lt 20 ]; do sleep 0.5; f1=$(ust fetches); [ "$f1" = "$f0" ] && break; f0=$f1; q=$((q+1)); done
}
waitfor 10 '[ $(( $(ust shadow_entries) + $(nrec) )) -ge 40 ]'
quiet
sleep 0.5
# and again: on ASan the key in the air can still land after the quiet
waitfor 10 '[ $(( $(ust shadow_entries) + $(nrec) )) -ge 40 ]'
R0=$(nrec); S0=$(ust shadow_entries)
[ $((R0 + S0)) -ge 40 ] && ok "20. 40 keys written through and held: $R0 records (the echo beat the apply) + $S0 copies refetched after the echo" || bad "20. held before the restart: $R0 records + $S0 copies"
stop
grep -q "key name(s) held saved for the re-warm" "$D/r.log" && ok "20. (a) the clean stop saved the names of the copies held ($(grep -o '[0-9]* key name(s) held saved' "$D/r.log" | tail -1))" || bad "20. (a) no save line: $(tail -3 "$D/r.log" | cut -c1-120 | tr '\n' '|')"
KEEP=1 start r || bad "20. (a) restart: $(grep -m2 -E 'ERROR|CRIT' "$D/r.log")"
rw() { python3 -c 'import json,sys,urllib.request
s=json.loads(urllib.request.urlopen("http://127.0.0.1:'$HTTP'/stats", timeout=5).read())
print([c for c in s["collections"] if c["name"]=="0"][0]["upstream"]["rewarm"][sys.argv[1]])' "$1" 2>"${DEBUG:-/dev/null}"; }
waitfor 15 '[ "$(rw state)" = idle ] && [ "$(rw started)" != 0 ] && [ "$(ust shadow_entries)" -ge 40 ]'
st=$(rw started); sk=$(rw skipped); sh=$(ust shadow_entries); f=$(ust fetches); rn=$(rw runs); rq=$(rw requeued)
# the stop's own count, which a key landing after the read above can move by one
grep -q "the tracking had a gap - [0-9]* record" "$D/r.log" && grep -q "re-warming" "$D/r.log" && grep -q "the re-warm is done" "$D/r.log" &&
	ok "20. (a) the restart dropped the $R0 replayed records at the gap and re-warmed every name - no client asked (log)" ||
	bad "20. (a) log: $(grep -h -E 'tracking had a gap|re-warm|saved' "$D/r.log" | tail -4 | cut -c1-140 | tr '\n' '|')"
# a name whose copy landed untracked is queued again (requeued) and fetched once more.  A key held
# as a record AND its refetched copy at the stop (S435's overlap) is named by both lists - the saved
# names and the gap's drop - so the re-warm meets it twice: skipped, or started and joined to the
# fetch in flight; fetched once either way (ASan core1 115318: 9 + 32, 115323: 17 + 24)
sv=$(grep -o '[0-9]* key name(s) held saved' "$D/r.log" | tail -1 | cut -d' ' -f1)
dr=$(grep -o 'the tracking had a gap - [0-9]* record' "$D/r.log" | tail -1 | grep -o '[0-9]*')
dup=$(( ${sv:-0} + ${dr:-0} - 40 )); [ $dup -lt 0 ] && dup=0
[ $((st + sk)) = $((40 + ${rq:-0} + dup)) ] && [ "$sk" -le "$dup" ] && [ "$f" = $((40 + ${rq:-0})) ] && [ "$sh" = 40 ] &&
	ok "20. (a) all 40 fetched again with no client read: 40 copies back (started $st, skipped $sk, fetches $f, requeued $rq, named twice $dup, runs $rn)" ||
	{ bad "20. (a) started $st, skipped $sk, fetches $f, requeued $rq, shadow_entries $sh, runs $rn"; rwdiag; }
set -- $(allheld)
[ "$1" = 40 ] && [ "$2" = 0 ] && ok "20. (a) all 40 read back from the held copies, no fetch (the data, beside the entries gauge)" ||
	bad "20. (a) read back: $1 of 40 right, $2 fetched"
[ "$(resp GET rw:7)" = "'v7'" ] && [ "$(ust fetches)" = "$f" ] && ok "20. (a) a read after the re-warm hits the copy: 'v7', no fetch" || bad "20. (a) GET rw:7 $(resp GET rw:7), fetches $f -> $(ust fetches)"
[ "$(nrec)" = 0 ] && ok "20. (a) the replayed records are gone (Redis's keys live in the shadow now)" || bad "20. (a) $(nrec) records still in the collection"
stop
# (b) upstream_rewarm_max = 0: cold after the restart (the saved names are discarded)
grep -q "40 key name(s) held saved" "$D/r.log" || echo "   (a)'s stop saved: $(grep -o '[0-9]* key name(s) held saved' "$D/r.log" | tail -1)"
conf z0 "upstream_rewarm_max = 0" "[wal]" "dir = $D/wal20" "probe = no" "fsync = no" "save = off"
KEEP=1 start z0 || bad "20. (b) start: $(grep -m2 -E 'ERROR|CRIT' "$D/z0.log")"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ] && [ "$(wt "w[\"bcast\"]")" = on ]'
sleep 2
[ "$(rw max)" = 0 ] && [ "$(rw started)" = 0 ] && [ "$(ust fetches)" = 0 ] && [ "$(ust shadow_entries)" = 0 ] && ! grep -q "re-warming" "$D/z0.log" && [ ! -f "$D/state/upstream-rewarm-0" ] &&
	ok "20. (b) upstream_rewarm_max = 0: the saved names are discarded, nothing fetched - cold, as before" ||
	bad "20. (b) max $(rw max), started $(rw started), fetches $(ust fetches), shadow $(ust shadow_entries), file $(ls "$D/state/" 2>/dev/null | grep -c rewarm); log: $(grep -h -E 'gap|re-warm' "$D/z0.log" | tail -2 | cut -c1-120 | tr '\n' '|')"
stop
# (c) R2's tracking comes up 2 s late at the start: the re-warm waits for a tracked server and
# fetches there - all 40 held 3 s on, past an untracked copy's life
fakes
rm -rf "$D/wal20"; mkdir -p "$D/wal20"
conf r "[wal]" "dir = $D/wal20" "probe = no" "fsync = no" "save = off"
# past upstream_timeout_ms without a CLIENT ID the server stays untracked for good: 5 s lets
# R2's 2-s-late answer in, so its tracking comes up late
sed -i 's/^upstream_timeout_ms = 1000$/upstream_timeout_ms = 5000/' "$D/r.conf"
start r || bad "20. (c) start: $(grep -m2 -E 'ERROR|CRIT' "$D/r.log")"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ] && [ "$(wt "w[\"bcast\"]")" = on ]'
for k in $(seq 1 40); do resp SET "rw:$k" "v$k" > /dev/null; done
# an invalidation of a key's own write can drop its record before the stop: a read fetches it back
for k in $(seq 1 40); do resp GET "rw:$k" > /dev/null; done
waitfor 10 '[ $(( $(ust shadow_entries) + $(nrec) )) -ge 40 ]'
quiet
sleep 0.5
R0=$(nrec); S0=$(ust shadow_entries)
[ $((R0 + S0)) -ge 40 ] || echo "   (c) before the stop, quiet: $R0 records + $S0 copies - fewer than 40 held, so a key was lost before the restart, not by it"
stop
ctl 2 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM', "client_id_delay_ms": 2000}'
KEEP=1 start r || bad "20. (c) restart: $(grep -m2 -E 'ERROR|CRIT' "$D/r.log")"
waitfor 15 '[ "$(rw state)" = idle ] && [ "$(rw started)" != 0 ] && [ "$(ust shadow_entries)" -ge 40 ]'
sleep 3
sh=$(ust shadow_entries); st=$(rw started); rq=$(rw requeued)
up2=$(python3 -c 'import json,urllib.request
s=json.loads(urllib.request.urlopen("http://127.0.0.1:'$HTTP'/stats", timeout=5).read())
u=[c for c in s["collections"] if c["name"]=="0"][0]["upstream"]
print(" ".join("%s:%s" % (x.get("addr"), x.get("shadow_entries")) for x in u.get("upstreams", [])))' 2>&1)
[ "$sh" = 40 ] && grep -q "tracking on - 127.0.0.1:$P2" "$D/r.log" &&
	ok "20. (c) R2's tracking 2 s late at the start: all 40 re-warmed from a tracked server and still held 3 s on (started $st, requeued $rq; copies by upstream: $up2)" ||
	{ bad "20. (c) R2's tracking late: $sh copies held 3 s after the run (started $st, requeued $rq; by upstream: $up2)"; rwdiag; }
set -- $(allheld)
[ "$1" = 40 ] && [ "$2" = 0 ] && ok "20. (c) all 40 read back from the held copies, no fetch" || bad "20. (c) read back: $1 of 40 right, $2 fetched"
# (d) a lost tracking connection (R1 closes it): its shadow is flushed and the names it held are
# fetched again in the background, as a restart's are
ctl 2 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM'}'
q0=$(rw requeued)
ctl 1 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM', "kill_seq": 1}'
waitfor 10 'grep -q "the tracking of 127.0.0.1:$P1 changed" "$D/r.log"'
waitfor 15 '[ "$(rw state)" = idle ] && [ "$(ust shadow_entries)" -ge 40 ]'
sleep 1
sh=$(ust shadow_entries); q1=$(rw requeued)
ln=$(grep -h "the tracking of 127.0.0.1:$P1 changed" "$D/r.log" | head -1 | sed 's/.*the tracking/the tracking/' | cut -c1-120)
[ "$sh" = 40 ] && [ "${q1:-0}" -gt "${q0:-0}" ] && [ -n "$ln" ] &&
	ok "20. (d) R1's tracking connection lost: its copies flushed and fetched again in the background - 40 held (requeued $q0 -> $q1; $ln)" ||
	{ bad "20. (d) after R1's tracking was lost: $sh copies held, requeued $q0 -> $q1; log: ${ln:-none}"; rwdiag; }
set -- $(allheld)
[ "$1" = 40 ] && [ "$2" = 0 ] && ok "20. (d) all 40 read back from the held copies, no fetch" || bad "20. (d) read back: $1 of 40 right, $2 fetched"
# (e) both replicas refuse CLIENT TRACKING ... REDIRECT (an ACL): a re-warmed copy can never be
# tracked, so its name leaves the list after one fetch instead of going round for ever
ctl 1 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM', "redirect_refused": true, "kill_seq": 2}'
ctl 2 '{"role": "replica", "master_host": "127.0.0.1", "master_port": '$PM', "redirect_refused": true, "kill_seq": 1}'
waitfor 10 'grep -q "TRACKING REFUSED" "$D/up1/counts" "$D/up2/counts" 2>/dev/null'
sleep 4
q0=$(rw requeued); f0=$(ust fetches); n0=$(grep -c "the re-warm is done" "$D/r.log")
sleep 3
q1=$(rw requeued); f1=$(ust fetches); n1=$(grep -c "the re-warm is done" "$D/r.log")
[ "$q1" = "$q0" ] && [ "$f1" = "$f0" ] && [ "$n1" = "$n0" ] && [ "$(rw state)" = idle ] &&
	ok "20. (e) tracking refused on both replicas: the re-warm settles (requeued $q0, fetches $f0, no new run in 3 s)" ||
	{ bad "20. (e) tracking refused: the names go round for ever - requeued $q0 -> $q1, fetches $f0 -> $f1, 're-warm is done' $n0 -> $n1 in 3 s"; rwdiag; }
stop
unfake

# ---- 21. a value no record holds --------------------------------------------------------------
# refused before Redis applies it, as on any collection; one that grows past a record only at Redis
# (APPEND) drops the copy here, so the older value never answers for it.  Tracking off: Redis's
# invalidation would drop that copy on its own, and only the read-back is under test
rbig() { # rbig <args...> - one RESP command, an argument @<n> being n x's; a long bulk prints len:<n>
	python3 - $RESP "$@" <<'PY'
import socket, sys
s = socket.create_connection(("127.0.0.1", int(sys.argv[1])), 10)
f = s.makefile("rb")
a = [b"x" * int(x[1:]) if x[:1] == "@" else x.encode() for x in sys.argv[2:]]
s.sendall(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a))
l = f.readline()
t, body = l[:1], l[1:-2]
if t == b"$":
    n = int(body)
    v = None if n < 0 else f.read(n + 2)[:-2].decode("latin-1")
    print(v if v is None or len(v) <= 64 else "len:%d" % len(v))
else:
    print((body if t == b":" else t + body).decode("latin-1"))
PY
}
nbig() { # nbig set <key> <bytes> | nbig mset <key> <value> <key> <bytes> - x's made here, not in argv
	python3 - $TCP "$T" "$@" <<'PY' 2>&1
import json, socket, sys
sys.path.insert(0, sys.argv[2])
import pcnative
f = pcnative.wrap(socket.create_connection(("127.0.0.1", int(sys.argv[1])), 10))
a = sys.argv[3:]
if a[0] == "set":
    p = {"col": "0", "key": a[1], "value": "x" * int(a[2])}
else:
    p = {"col": "0", "items": [{"key": a[1], "value": a[2]}, {"key": a[3], "value": "x" * int(a[4])}]}
r = {"jsonrpc": "2.0", "id": 1, "method": a[0], "params": p}
f.write((json.dumps(r) + "\n").encode()); f.flush()
m = json.loads(f.readline())
print(json.dumps(m.get("result", m.get("error"))))
PY
}
mlen() { # mlen <dir> <key> - the length of a fake's stored value (a hash: its fields), or None
	python3 -c 'import json,sys
e=json.load(open(sys.argv[1]+"/data.json")).get(sys.argv[2])
print(None if e is None else len(e.get("value")))' "$D/up$1" "$2" 2>/dev/null
}
fakes
conf a "upstream_tracking = off"
start a || bad "21. start: $(grep -m2 -E 'ERROR|CRIT' "$D/a.log")"
waitfor 5 '[ "$(wt "w[\"target\"]")" = "127.0.0.1:'$PM'" ]'
rf0=$(wt 'w["refused"]')
rbig SET b:1 v1 > /dev/null
waitfor 5 '[ "$(rbig GET b:1)" = v1 ]'
r=$(rbig SET b:1 @300000)
[ "$r" = "-ERR value too large" ] && [ "$(mlen m b:1)" = 2 ] && [ "$(rbig GET b:1)" = v1 ] &&
	ok "21. SET of 300,000 bytes: refused before the master (value too large) - the master and this node keep v1" ||
	bad "21. SET of 300,000 bytes: $r; the master holds $(mlen m b:1) bytes, a read here answers $(rbig GET b:1) (want the refusal, 2 and v1)"
r=$(nbig set b:6 300000)
echo "$r" | grep -q "value too large" && [ "$(mlen m b:6)" = None ] &&
	ok "21. a native set of 300,000 bytes: refused the same way, nothing on the master" ||
	bad "21. a native set of 300,000 bytes: $r; the master holds $(mlen m b:6)"
# an mset item over 262,080 bytes is dropped before the gate (section 4); 262,060 passes that and,
# with its key and header, still no record holds it
r=$(nbig mset b:2 small b:3 262060)
echo "$r" | grep -q "value too large" && [ "$(mlen m b:2)/$(mlen m b:3)" = None/None ] &&
	ok "21. a native mset with one item past a record (262,060 bytes and its key): refused whole, neither key on the master" ||
	bad "21. a native mset with one item past a record: $r; the master holds b:2 $(mlen m b:2), b:3 $(mlen m b:3)"
r=$(rbig HSET b:4 f @300000)
[ "$r" = "-ERR value too large" ] && [ "$(mlen m b:4)" = None ] &&
	ok "21. HSET of a 300,000-byte field: refused, no hash on the master" ||
	bad "21. HSET of a 300,000-byte field: $r; the master holds $(mlen m b:4) field(s)"
rf1=$(wt 'w["refused"]')
[ $((rf1 - rf0)) = 4 ] 2>/dev/null && ok "21. the four counted as refused writes ($rf0 -> $rf1)" ||
	bad "21. refused writes $rf0 -> $rf1 (want 4 more)"
rbig SET b:5 @200000 > /dev/null
waitfor 5 '[ "$(rbig GET b:5)" = len:200000 ]'
rr0=$(wt 'w["read_back_released"]')
r=$(rbig APPEND b:5 @100000)
waitfor 5 '[ "$(rbig GET b:5)" != len:200000 ]'
g=$(rbig GET b:5); rr1=$(wt 'w["read_back_released"]')
case "$g" in *"larger than"*|len:300000) gok=1 ;; *) gok= ;; esac
[ "$r" = 300000 ] && [ "$(mlen m b:5)" = 300000 ] && [ -n "$gok" ] && [ "${rr1:-0}" -gt "${rr0:-0}" ] 2>/dev/null &&
	ok "21. APPEND past a record at the master (300,000 bytes): the copy here dropped (read-backs released $rr0 -> $rr1) - a read answers '$g', never the old 200,000 bytes" ||
	bad "21. APPEND past a record: $r, the master holds $(mlen m b:5) bytes; a read here answers '$g' (want no len:200000), read-backs released $rr0 -> $rr1"
stop
unfake

# ---- 22. a member whose restart drops its records at the gap gets them back from its peer --------
# T600: the peer tracked on, so what it holds is current - the restarted member asks for the
# collection whole (M_ASKFILL) instead of fetching each key from Redis when read.  The master
# replicates to no replica here, so no invalidation drops a record: both members keep all 40
crec() { # crec <n> - member n's records in collection 0 named a:*, the scan's cursor followed to 0
	timeout 30 python3 - 127.0.60.$1 "$T" <<'PY' 2>&1
import json, socket, sys
sys.path.insert(0, sys.argv[2])
import pcnative
f = pcnative.wrap(socket.create_connection((sys.argv[1], 20881), 10))
cur, n = 0, 0
while True:
    f.write((json.dumps({"jsonrpc": "2.0", "id": 1, "method": "scan", "params": {"col": "0", "match": "a:*", "cursor": cur, "count": 1000}}) + "\n").encode()); f.flush()
    r = json.loads(f.readline()).get("result")
    if not isinstance(r, dict):
        break
    n += len(r.get("items", []))
    cur = r.get("cursor", 0)
    if not cur:
        break
print(n)
PY
}
fakes
ctl m '{"role": "master", "accept_writes": true}'
rm -rf "$D/c1" "$D/c2" "$D/c1.log" "$D/c2.log"
cconf 1; cconf 2
cstart 1 || bad "22. member 1 did not start: $(grep -m2 -E 'ERROR|CRIT' "$D/c1.log")"
cstart 2 || bad "22. member 2 did not start: $(grep -m2 -E 'ERROR|CRIT' "$D/c2.log")"
waitfor 30 '[ "$(cst 1 "s[\"state\"]")" = ready ] && [ "$(cst 2 "s[\"state\"]")" = ready ] && [ "$(cst 1 "s[\"cluster\"][\"peers_up\"]")" = 1 ] && [ "$(cst 2 "s[\"cluster\"][\"peers_up\"]")" = 1 ] && [ "$(cst 1 "w.get(\"target\")")" = "127.0.0.1:'$PM'" ] && [ "$(cst 2 "w.get(\"bcast\")")" = on ]'
# written through member 2 itself: member 1 holds received copies, which its sweep never re-sends
for k in $(seq 1 40); do cresp 2 SET "a:$k" "v$k" > /dev/null; done
waitfor 15 '[ "$(crec 1)" = 40 ] && [ "$(crec 2)" = 40 ] && [ "$(cmark 1 a:40)" = t ]'
[ "$(crec 1)" = 40 ] && [ "$(crec 2)" = 40 ] && [ "$(cmark 1 a:7)" = t ] &&
	ok "22. 40 keys written through on member 2: both members hold all 40 as records, marked" ||
	bad "22. records before the restart: member 1 $(crec 1), member 2 $(crec 2), member 1's mark of a:7 $(cmark 1 a:7)"
cstop 2
cstart 2 || bad "22. member 2 did not come back: $(grep -m2 -E 'ERROR|CRIT' "$D/c2.log")"
waitfor 20 'grep -q "the tracking had a gap - [0-9]* record" "$D/c2.log"'
g=$(grep -o "the tracking had a gap - [0-9]* record" "$D/c2.log" | tail -1)
[ -n "$g" ] && ok "22. member 2 back from its restart dropped its records at the gap ($g(s))" ||
	bad "22. no gap drop on member 2: $(grep -E 'tracking|gap' "$D/c2.log" | tail -2 | cut -c 17-160 | tr '\n' '|')"
# the peer sends the collection whole on its next sweep: no client reads a key meanwhile
waitfor 40 '[ "$(crec 2)" = 40 ] && [ "$(cmark 2 a:7)" = t ]'
[ "$(crec 2)" = 40 ] && [ "$(cmark 2 a:7)" = t ] &&
	ok "22. member 2 holds all 40 as records again, marked, with no read - its peer sent them" ||
	bad "22. member 2 holds $(crec 2) of 40 as records, mark of a:7 $(cmark 2 a:7) (0.7.5: the records stay gone, each fetched from Redis when read)"
grep -q "asked 1 peer(s) for collection '0' whole" "$D/c2.log" && grep -q "asks for collection '0' whole" "$D/c1.log" &&
	grep -q "sent collection '0' whole to node" "$D/c1.log" &&
	ok "22. the logs: member 2 asked for '0' whole, member 1 sent it" ||
	bad "22. logs: $(grep -h -E "collection '[^']*' whole" "$D/c1.log" "$D/c2.log" | cut -c 17-150 | tr '\n' '|')"
# the replicas never took the writes, so a read answers 'v9' only from the record the peer sent
[ "$(cresp 2 GET a:9)" = "'v9'" ] && ok "22. a read of a:9 on member 2 answers 'v9' - the record (Redis' replicas never had it)" ||
	bad "22. GET a:9 on member 2: $(cresp 2 GET a:9)"
cstop 1; cstop 2
unfake

# ---- 23. a read that missed the record never drops the mark of a write landing meanwhile --------
# T594: a write stores its record, then its "t"; a read on member 2 that missed the record and then
# found the "t" took it for a lone mark and dropped it - the record stayed, unmarked (PROD .67: 14
# keys "the fleet owned").  PERFCACHED_TEST_BARE_GAP_US holds member 2's read 300 ms in that window
# while the key is written through member 1; no replica takes the write, so no invalidation drops it
fakes
ctl m '{"role": "master", "accept_writes": true}'
rm -rf "$D/c1" "$D/c2" "$D/c1.log" "$D/c2.log"
cconf 1; cconf 2
cstart 1 || bad "23. member 1 did not start: $(grep -m2 -E 'ERROR|CRIT' "$D/c1.log")"
CENV=PERFCACHED_TEST_BARE_GAP_US=300000 cstart 2 || bad "23. member 2 did not start: $(grep -m2 -E 'ERROR|CRIT' "$D/c2.log")"
waitfor 30 '[ "$(cst 1 "s[\"state\"]")" = ready ] && [ "$(cst 2 "s[\"state\"]")" = ready ] && [ "$(cst 1 "s[\"cluster\"][\"peers_up\"]")" = 1 ] && [ "$(cst 2 "s[\"cluster\"][\"peers_up\"]")" = 1 ] && [ "$(cst 1 "w.get(\"target\")")" = "127.0.0.1:'$PM'" ]'
for i in 1 2 3 4 5; do
	cresp 2 GET "b:$i" > "$D/b$i.get" &      # misses the record, then waits in the window
	gp=$!; sleep 0.05
	cresp 1 SET "b:$i" "v$i" > /dev/null    # record and mark reach member 2 meanwhile
	wait $gp                                 # not a bare wait: the daemons are children too
done
sleep 1
# the knob logs at the first read that reaches the window, so it is read after the reads
grep -q "PERFCACHED_TEST_BARE_GAP_US=300000" "$D/c2.log" && ok "23. member 2 holds a read 300 ms between a missed record and its mark (the test knob)" ||
	bad "23. member 2 never said it runs with the knob"
n1=0; n2=0; r2=0
for i in 1 2 3 4 5; do
	[ "$(cmark 1 b:$i)" = t ] && n1=$((n1 + 1))
	[ "$(cmark 2 b:$i)" = t ] && n2=$((n2 + 1))
	[ "$(cresp 2 GET b:$i)" = "'v$i'" ] && r2=$((r2 + 1))
done
[ "$n1" = 5 ] && [ "$r2" = 5 ] && ok "23. member 1 marked all 5, member 2 reads all 5" || bad "23. member 1 marked $n1 of 5, member 2 reads $r2 of 5"
[ "$n2" = 5 ] && ok "23. member 2 kept the mark of all 5 written while its read waited" ||
	bad "23. member 2 kept $n2 of 5 marks - the read dropped the rest, their records left unmarked (0.7.5: fleet_owned)"
cstop 1; cstop 2
unfake

# ---- 9. config --------------------------------------------------------------------------------
cfgerr() { # cfgerr <name> <expected> <collection lines...>
	n=$1 msg=$2; shift 2
	{ printf '[daemon]\nstate_dir = %s/state\n[secrets]\nclient = x\n[listen]\ntcp = 127.0.0.1:%s\nplaintext = loopback\n[collection 0]\nbuckets_log2 = 8\n' "$D" $TCP
	  for l in "$@"; do echo "$l"; done; } > "$D/$n.conf"; chmod 600 "$D/$n.conf"
	"$BIN" -C -f "$D/$n.conf" > "$D/$n.out" 2>&1
	[ $? -ne 0 ] && grep -qF "$msg" "$D/$n.out"
}
cfgerr c1 "upstream_writes needs upstream" "upstream_writes = through" &&
	ok "9. upstream_writes = through without an upstream is refused" || bad "9. c1: $(tail -1 "$D/c1.out")"
cfgerr c2 "upstream_unknown needs upstream_writes = through" "upstream = redis://127.0.0.1:$PM" "upstream_prefixes = *" "upstream_unknown = pass" &&
	ok "9. upstream_unknown without write-through is refused" || bad "9. c2: $(tail -1 "$D/c2.out")"
cfgerr c3 "upstream_write_queue needs upstream_writes = through" "upstream = redis://127.0.0.1:$PM" "upstream_prefixes = *" "upstream_write_queue = 100" &&
	ok "9. upstream_write_queue without write-through is refused (AR2)" || bad "9. c3: $(tail -1 "$D/c3.out")"
cfgerr c4 "upstream_write_password need upstream_writes = through" "upstream = redis://127.0.0.1:$PM" "upstream_prefixes = *" "upstream_write_password = w" &&
	ok "9. upstream_write_password without write-through is refused (AR7)" || bad "9. c4: $(tail -1 "$D/c4.out")"
cfgerr c5 "upstream_write_user without upstream_write_password" "upstream = redis://127.0.0.1:$PM" "upstream_prefixes = *" "upstream_writes = through" "upstream_write_user = w" &&
	ok "9. upstream_write_user alone is refused (AR7)" || bad "9. c5: $(tail -1 "$D/c5.out")"

echo "upwritethroughtest: $pass passed, $fail failed"
[ $fail -eq 0 ]
