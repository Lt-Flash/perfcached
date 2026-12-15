#!/bin/sh
# pagejstest.sh - runs the status page's script against the daemon's /stats with a stub DOM (node's
# vm or js2py, test/jsctx.py) and asserts what a browser would see.  Usage: test/pagejstest.sh [./perfcached]
set -u
BIN=${1:-./perfcached}
PYTHONPATH=$(cd "$(dirname "$0")" && pwd)${PYTHONPATH:+:$PYTHONPATH}; export PYTHONPATH

# on a CI runner (CI set) no engine is a failure: a skip there leaves the page's script unexecuted
ENGINE=$(python3 -c "import jsctx; print(jsctx.available() or '')" 2>/dev/null)
if [ -z "$ENGINE" ]; then
	if [ -n "${CI:-}" ]; then
		echo "pagejstest: FAILED - no JavaScript engine on this CI runner (install nodejs)"
		exit 1
	fi
	echo "pagejstest: SKIPPED - no JavaScript engine on this host (nodejs, or pip3 install js2py)"
	echo "pagejstest: the page's script was NOT executed here"
	exit 0
fi
echo "pagejstest: the page's script runs on $ENGINE"

D=$(mktemp -d /var/tmp/pcjs.XXXXXX)
P=
trap '[ -n "$P" ] && kill -9 $P 2>/dev/null; rm -rf "$D"' EXIT
trap 'exit 1' INT TERM   # a TERM trap that returns lets the script run on

cat > "$D/a.conf" <<CONF
[daemon]
workers = 2
log_level = notice
slowlog_usec = 0
[memory]
arena_mb = 64
[secrets]
client = js-client-secret
[listen]
resp = 127.0.0.1:17804
tcp = 127.0.0.1:17806
http = 127.0.0.1:17805
plaintext = loopback
[collection 0]
buckets_log2 = 12
CONF
chmod 600 "$D/a.conf"
: > "$D/a.log"
"$BIN" -f "$D/a.conf" > "$D/a.log" 2>&1 &
P=$!
i=0; while [ $i -lt 100 ]; do grep -q "perfcached ready" "$D/a.log" && break; sleep 0.1; i=$((i+1)); done
grep -q "perfcached ready" "$D/a.log" || { echo "daemon did not start"; cat "$D/a.log"; exit 1; }

PCJS_V=$("$BIN" -V 2>/dev/null | head -1) PCJS_DIR="$D" python3 - <<'PY_EOF'
import json, os, re, socket, sys, urllib.request, warnings
import pcnative
warnings.filterwarnings("ignore")
import jsctx as js2py                  # S426: node's vm, or js2py (test/jsctx.py)

npass = nfail = 0
def ok(m):
    global npass; npass += 1; print("  ok   " + m)
def bad(m):
    global nfail; nfail += 1; print("  FAIL " + m)

# --- traffic on two dialects (the RESP door, then CMD frames on the native
# door), so the rows carry a dialect worth printing ---
s = socket.create_connection(("127.0.0.1", 17804), 8); s.settimeout(20)
f = s.makefile("rwb")
def resp(*a):
    f.write(("*%d\r\n" % len(a) + "".join("$%d\r\n%s\r\n" % (len(x), x) for x in a)).encode())
    f.flush()
    line = f.readline()
    if line[:1] == b"$":
        n = int(line[1:])
        if n >= 0: f.read(n + 2)
    return line
resp("AUTH", "js-client-secret")
for i in range(25): resp("SET", "k%d" % i, "v%d" % i)
for i in range(40): resp("GET", "k%d" % (i % 25))

js = socket.create_connection(("127.0.0.1", 17806), 8); js.settimeout(20)
jf = pcnative.wrap(js)                 # each line goes out as one CMD frame (S317)
def jreq(method, params, rid=[0]):
    rid[0] += 1
    jf.write((json.dumps({"jsonrpc": "2.0", "id": rid[0], "method": method,
                          "params": params}) + "\n").encode()); jf.flush()
    return json.loads(jf.readline())
for i in range(12): jreq("get", {"col": "0", "key": "k%d" % i})

# the daemon serves no page; its bytes come from ./pagedump (the dashboard's object)
import subprocess
page = subprocess.check_output([os.environ.get("PAGEDUMP", "./pagedump")]).decode("utf-8", "replace")
stats = urllib.request.urlopen("http://127.0.0.1:17805/stats", timeout=10).read().decode()
members = urllib.request.urlopen("http://127.0.0.1:17805/members", timeout=10).read().decode()
script = re.search(r"<script>(.*)</script>", page, re.S).group(1)

STUB = """
var __els={}, __touched=[];
function El(id){ this.id=id; this.innerHTML=''; this.textContent=''; this.hidden=false;
  this.children=[]; this.style={}; this.offsetHeight=100; this.__h=0; this.__i=0;
  this.classList={contains:function(c){return false;},toggle:function(c){return false;},
                  add:function(c){},remove:function(c){}};
  this.addEventListener=function(a,b){}; this.appendChild=function(k){};
  this.getAttribute=function(a){return null;};
  this.getBoundingClientRect=function(){return {left:0,width:100,top:0,height:10};};
  this.closest=function(q){return null;}; }
var document={ getElementById:function(id){ __touched.push(id);
    if(!__els[id]) __els[id]=new El(id); return __els[id]; },
  querySelectorAll:function(q){ return []; }, addEventListener:function(a,b){} };
var location={port:"17805"};
// js2py's native Math.min/Math.max raise TypeError when applied to a
// one-element array (Math.min.apply(null,[x])), which is valid JS the
// sparklines do on a single sample.  These are the ES5 semantics, written
// out, so the interpreter's gap cannot be read as a page fault.
Math.min=function(){var i,m=Infinity;for(i=0;i<arguments.length;i++)if(arguments[i]<m)m=+arguments[i];return m;};
Math.max=function(){var i,m=-Infinity;for(i=0;i<arguments.length;i++)if(arguments[i]>m)m=+arguments[i];return m;};
function setInterval(f,ms){return 0;} function setTimeout(f,ms){return 0;}
function confirm(m){return false;} function alert(m){}
var __DATA={};
function XMLHttpRequest(){ var self=this;
  this.readyState=0; this.status=0; this.responseText='';
  this.open=function(m,u,a){ self.__u=u; };
  this.send=function(){ self.readyState=4;
    if(__DATA[self.__u]!==undefined){ self.status=200; self.responseText=__DATA[self.__u]; }
    else { self.status=404; self.responseText=''; }
    if(self.onreadystatechange) self.onreadystatechange(); }; }
"""
ctx = js2py.EvalJs()
ctx.execute(STUB)
ctx.execute("__DATA['stats']=%s; __DATA['members']=%s;" % (json.dumps(stats), json.dumps(members)))
try:
    ctx.execute(script)
    loaded = None
except Exception as e:
    loaded = str(e)[:200]
(ok if loaded is None else bad)("the page's script loads without throwing (%s)" % (loaded or "clean"))

# the renderer is called DIRECTLY: get() turns anything the callback throws into
# "this node did not answer", hiding a render error from the polling path
ctx.execute("__touched=[]; var __e=null;"
            "try{ drawStats(JSON.parse(__DATA['stats'])); }"
            "catch(e){ __e=(e&&e.name?e.name+': ':'')+(e&&e.message?e.message:String(e)); }")
err = ctx.eval("__e")
(ok if not err else bad)("drawStats renders the live /stats without throwing (%s)"
                         % (err or "clean"))
if err:
    print("       last elements touched: %s" % ctx.eval("__touched.slice(-6).join(',')"))

# the page under the dashboard: TOOL comes from /session and the fleet table from /fleet,
# so what the fleet table calls must be in its scope; /fleet built from this node's figures
sd = json.loads(stats); md = json.loads(members)
cols = [{"name": c["name"], "entries": c.get("entries", 0)} for c in sd.get("collections", [])]
mlist = md.get("members", []) or [{"node": 1, "addr": "127.0.0.1", "port": 17806}]
fl_members = [{"node": m.get("node", 1), "addr": m.get("addr", "127.0.0.1"), "port": m.get("port", 17806),
               "state": "ready", "version": sd.get("version"), "rev": sd.get("rev"), "install_mode": "local",
               "staged": [], "collections": cols} for m in mlist]
fl_distinct = {c["name"]: {"estimate": c["entries"], "members": len(mlist), "of": len(mlist), "oldest_walk_s": 3} for c in cols}
ctx.execute("TOOL={tool:'perfcached-dashboard',node:%d,enabled:false,actions:true,nodes:[]}; __e=null;"
            "try{ drawFleetTab(%s, %s); }catch(e){ __e=(e&&e.name?e.name+': ':'')+(e&&e.message?e.message:String(e)); }"
            % (int(mlist[0].get("node", 1)), json.dumps(fl_members), json.dumps(fl_distinct)))
err = ctx.eval("__e")
ft = ctx.eval("__els['fleettab']?__els['fleettab'].innerHTML:''") or ""
(ok if not err and "nm>fleet<" in ft else bad)(
    "under the dashboard: drawFleetTab draws /fleet without throwing (%s; the fleet row %s)"
    % (err or "clean", "drawn" if "nm>fleet<" in ft else "MISSING"))
ctx.execute("__e=null; try{ drawStats(JSON.parse(__DATA['stats'])); }"
            "catch(e){ __e=(e&&e.name?e.name+': ':'')+(e&&e.message?e.message:String(e)); }")
err = ctx.eval("__e")
cl = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
(ok if not err and "class=mtog" in cl else bad)(
    "under the dashboard: the collections drawn with the fleet's figures and a members chip each (%s; chip %s)"
    % (err or "clean", "drawn" if "class=mtog" in cl else "MISSING"))
# behind a proxy that spreads requests over several dashboards, a card names its node as ?node=N
# (the node's own door is not what the proxy serves), and a page opened without ?node= pins the
# node its first /session named, so the polls that follow stay on one node
ctx.execute("__e=null; try{ drawFleet(%s); }catch(e){ __e=String(e); }" % json.dumps(
    [{"node": 1, "addr": "127.0.0.1", "port": 1, "http": 2, "state": "ready", "self": True, "uptime_s": 10, "gone_s": -1},
     {"node": 2, "addr": "127.0.0.2", "port": 1, "http": 2, "state": "ready", "uptime_s": 10, "gone_s": -1}]))
fh = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
(ok if not ctx.eval("__e") and 'href="?node=2"' in fh and "http://127.0.0.2" not in fh else bad)(
    "under the dashboard: another node's card links ?node=2, not that node's own door (%s; %s)"
    % (ctx.eval("__e") or "clean", re.findall(r'href="[^"]*"', fh)))
ctx.execute("var __rs=[]; var history={replaceState:function(a,b,u){__rs.push(u);}}; NODEQ=''; __e=null;"
            "try{ pinNode(3); pinNode(5); }catch(e){ __e=String(e); }")
(ok if not ctx.eval("__e") and ctx.eval("NODEQ") == "3" and ctx.eval("__rs.length") == 1 and "node=3" in (ctx.eval("__rs[0]") or "") else bad)(
    "under the dashboard: a page without ?node= pins the first node /session named, once (%s; NODEQ %s, url %s)"
    % (ctx.eval("__e") or "clean", ctx.eval("NODEQ"), ctx.eval("__rs.join(' ')")))
ctx.execute("NODEQ='';")
ctx.execute("TOOL=null; FLM=null; FLD=null;")    # the daemon's own page for what follows

# the header alarm: this node's state blinks as its card would, and a chip names the
# OTHER hosts in trouble, worst first, in the cards' colours
def hal(members):
    ctx.execute("__e=null; try{ drawFleet(%s); }catch(e){ __e=String(e); }" % json.dumps(members))
    return (ctx.eval("__els['hal']?__els['hal'].hidden:null"),
            ctx.eval("__els['hal']?__els['hal'].className:null"),
            ctx.eval("__els['hal']?__els['hal'].textContent:'(no header alarm on this page)'"),
            ctx.eval("__e"))
def mem(node, st, me=False, gr=None):
    d = {"node": node, "addr": "127.0.0.%d" % node, "port": 1, "http": 2, "state": st,
         "self": me, "uptime_s": 10, "gone_s": (5 if st == "gone" else -1)}
    if gr:
        d["gone_reason"] = gr
    return d
h = hal([mem(1, "ready", True), mem(2, "ready"), mem(3, "ready")])
(ok if h[0] and not h[3] else bad)("a healthy fleet: no header alarm (%s)" % (h,))
h = hal([mem(1, "ready", True), mem(3, "recovering"), mem(2, "failed")])
(ok if not h[0] and h[1] == "hal red" and "node 2 failed" in h[2] and "node 3 recovering" in h[2]
    and h[2].index("node 2") < h[2].index("node 3") else bad)(
    "a failed and a recovering member: the header chip blinks RED and names both, worst first (%s)" % (h,))
h = hal([mem(1, "ready", True), mem(2, "healing")])
(ok if not h[0] and h[1] == "hal amber" else bad)("a member healing: the chip blinks AMBER (%s)" % (h,))
h = hal([mem(1, "failed", True), mem(2, "ready")])
(ok if h[0] else bad)("this node's own trouble is the header state's, not the chip's (%s)" % (h,))
h = hal([mem(1, "ready", True), mem(2, "gone", gr="goodbye"), mem(3, "gone", gr="silent")])
(ok if not h[0] and h[1] == "hal amber" and "node 3 silent" in h[2] and "node 2" not in h[2] else bad)(
    "a member that said goodbye is calm, one that went silent is amber (%s)" % (h,))
# a member holding a fleet setting differently from this node blinks amber, as an
# older build does - not only its foot text
cfm = dict(mem(2, "ready")); cfm["config_differs"] = ["tombstone_retain_s / _max"]
ctx.execute("__e=null; try{ drawFleet(%s); }catch(e){ __e=String(e); }" % json.dumps([mem(1, "ready", True), cfm, mem(3, "ready")]))
fh = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
c2 = re.search(r'class="node ready([^"]*)" title="node 2 ', fh); c3 = re.search(r'class="node ready([^"]*)" title="node 3 ', fh)
(ok if not ctx.eval("__e") and c2 and " attn" in c2.group(1) and c3 and " attn" not in c3.group(1)
    and "settings differ from this node: tombstone_retain_s / _max" in fh else bad)(
    "S428: the member whose settings differ blinks amber (%s), one that agrees does not (%s)"
    % (c2.group(1) if c2 else None, c3.group(1) if c3 else None))
h = hal([mem(1, "ready", True)] + [mem(n, "failed") for n in range(2, 8)])
(ok if not h[0] and "+3 more" in h[2] else bad)("six in trouble: three named, '+3 more' (%s)" % (h[2],))
# the fleet COUNT beside the chip - members ready of the fleet's size: a member that left
# is calm in the chip, and one missing from the list is in no chip at all
def hfl(members, fl=None):
    ctx.execute("FLINFO=%s; __e=null; try{ drawFleet(%s); }catch(e){ __e=String(e); }"
                % (json.dumps(fl), json.dumps(members)))
    return (ctx.eval("__els['hfl']?__els['hfl'].hidden:null"),
            ctx.eval("__els['hfl']?__els['hfl'].className:null"),
            ctx.eval("__els['hfl']?__els['hfl'].textContent:'(no fleet count on this page)'"),
            ctx.eval("__e"), ctx.eval("__els['hal']?__els['hal'].hidden:null"))
three = [mem(1, "ready", True), mem(2, "ready"), mem(3, "ready")]
h = hfl(three)
(ok if h[0] is False and h[1] == "hal" and h[2] == "fleet 3/3 ready" and not h[3] else bad)(
    "three ready: 'fleet 3/3 ready', calm (%s)" % (h[:4],))
h = hfl([mem(1, "ready", True), mem(2, "gone", gr="goodbye"), mem(3, "ready")])
(ok if h[1] == "hal amber" and h[2] == "fleet 2/3 — node 2 left" and h[4] is True else bad)(
    "a member that left: the count goes AMBER and says so, the S335 chip stays quiet (%s)" % (h,))
h = hfl([mem(1, "ready", True), mem(2, "ready"), mem(3, "recovering")])
(ok if h[1] == "hal amber" and h[2] == "fleet 2/3 — node 3 recovering" else bad)(
    "a member recovering: amber '2/3 - node 3 recovering' (%s)" % (h[:3],))
h = hfl([mem(1, "ready", True), mem(2, "failed"), mem(3, "ready")])
(ok if h[1] == "hal red" and "node 2 failed" in h[2] else bad)("a member failed: RED (%s)" % (h[:3],))
h = hfl([mem(1, "ready", True), mem(2, "ready")], {"expect": 3, "seen_max": 2})
(ok if h[1] == "hal amber" and h[2] == "fleet 2/3 — 1 missing" else bad)(
    "two listed against [cluster] expect 3: amber '2/3 - 1 missing' (%s)" % (h[:3],))
h = hfl([mem(1, "ready", True), mem(2, "ready")], {"expect": 0, "seen_max": 3})
(ok if h[1] == "hal amber" and h[2] == "fleet 2/3 — 1 missing" else bad)(
    "two listed, three seen since start: amber '1 missing' (%s)" % (h[:3],))
h = hfl([mem(1, "ready", True), mem(2, "failed"), mem(3, "gone", gr="silent")])
(ok if h[1] == "hal red" and h[2].startswith("fleet 1/3") else bad)(
    "one of three ready - below a majority: RED (%s)" % (h[:3],))
lf = json.loads(members).get("fleet") if isinstance(members, str) else None
(ok if isinstance(lf, dict) and isinstance(lf.get("expect"), int) and isinstance(lf.get("seen_max"), int) else bad)(
    "the live /members carries the fleet's size (fleet = %s)" % (lf,))
h = hfl([mem(1, "ready", True)], {"expect": 0, "seen_max": 1})
(ok if h[0] is True else bad)("a single node: no fleet count (%s)" % (h[:3],))
def state_cls(state):
    st = json.loads(stats); st["state"] = state
    ctx.execute("__e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    mm = re.search(r'<span class="(hstate[^"]*)">state <b>', ctx.eval("__els['idbits'].innerHTML") or "")
    return (mm.group(1).strip() if mm else None), ctx.eval("__e")
(ok if state_cls("failed") == ("hstate red", None) else bad)(
    "this node FAILED: the header state blinks red (%s)" % (state_cls("failed"),))
(ok if state_cls("healing") == ("hstate amber", None) else bad)(
    "this node healing: the header state blinks amber (%s)" % (state_cls("healing"),))
(ok if state_cls("ready") == ("hstate", None) else bad)(
    "this node ready: the header state is calm (%s)" % (state_cls("ready"),))
# a debug or sanitizer build is marked beside the version; a release
# build (the live /stats here) carries no mark
def flav(build):
    st = json.loads(stats); pr = dict(st.get("process") or {})
    if build is None: pr.pop("build", None)
    else: pr["build"] = build
    st["process"] = pr
    ctx.execute("__e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    h = ctx.eval("__els['idbits'].innerHTML") or ""
    mm = re.search(r'<span class="bflav"[^>]*>build <b>([^<]*)</b></span>', h)
    return (mm.group(1) if mm else None), ctx.eval("__e")
# the flavor this binary was built as - its -V names a debug or asan build,
# a release one names none - so check-asan's run expects "asan"
_v = os.environ.get("PCJS_V", "")
built = "asan" if "asan" in _v else "debug" if "debug" in _v else "release"
(ok if json.loads(stats).get("process", {}).get("build") == built and flav("release") == (None, None) else bad)(
    "S357: the live /stats says process.build %s (as -V says), and a release build has no mark (%s; live %s)"
    % (built, flav("release"), json.loads(stats).get("process", {}).get("build")))
(ok if flav("asan") == ("asan", None) and flav("debug") == ("debug", None) else bad)(
    "S357: an asan or debug build is marked 'build asan' / 'build debug' beside the version (%s, %s)" % (flav("asan"), flav("debug")))
(ok if flav(None) == (None, None) else bad)(
    "S357: an older daemon without process.build: no mark (%s)" % (flav(None),))
# where this node's alerts go by mail, in the header's node bits: "this node", "via
# node N" (relayed to the elected mailer) or "none"; nothing from a daemon without alerts
def mailbit(mailer):
    st = json.loads(stats)
    if mailer is None: st.pop("alerts", None)
    else: st["alerts"] = {"mailer": mailer, "fleet_mailer": 0, "active": [], "recent": []}
    ctx.execute("__e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    h = ctx.eval("__els['idbits'].innerHTML") or ""
    mm = re.search(r'<span title="[^"]*">mail <b>([^<]*)</b></span>', h)
    return (mm.group(1) if mm else None), ctx.eval("__e")
(ok if mailbit("this node") == ("this node", None) and mailbit("node 3") == ("via node 3", None)
       and mailbit("none") == ("none", None) else bad)(
    "S352c: the header says mail this node / via node 3 / none (%s, %s, %s)" % (mailbit("this node"), mailbit("node 3"), mailbit("none")))
(ok if mailbit(None) == (None, None) else bad)("S352c: a daemon without alerts: no mail bit (%s)" % (mailbit(None),))
(ok if json.loads(stats).get("alerts", {}).get("mailer") == "none" and mailbit(json.loads(stats)["alerts"]["mailer"])[0] == "none" else bad)(
    "S352c: the live daemon, no [mail] and no fleet: mail none (%s)" % (json.loads(stats).get("alerts", {}).get("mailer"),))
# this node's reconcile beside its state: red with no live witness, amber while it is a
# peer's last witness; another member with no witness goes in the fleet chip, amber
def rec_chip(cl):
    st = json.loads(stats); c0 = dict(st.get("cluster") or {}); c0.update(cl); st["cluster"] = c0; st["state"] = "ready"
    ctx.execute("__e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    h = ctx.eval("__els['idbits'].innerHTML") or ""
    return [x for x in re.findall(r'<span class="(hstate[^"]*)"[^>]*>([^<]*(?:<b>[^<]*</b>[^<]*)*)</span>', h) if "state <b>" not in x[1]], ctx.eval("__e")
r = rec_chip({"reconcile_no_witness_s": 95, "restart": {"safe": True, "witnesses": 2, "safe_in_ms": 0, "waits_for": []}})
(ok if r[0] and r[0][0][0] == "hstate red" and "no witness" in r[0][0][1] and "restart this node" in r[0][0][1] and not r[1] else bad)(
    "0.5.7.1: a reconcile with no witness: a RED chip says so and to restart this node (%s)" % (r,))
r = rec_chip({"reconcile_no_witness_s": 0, "restart": {"safe": False, "witnesses": 1, "safe_in_ms": -1, "waits_for": [973]}})
(ok if r[0] and r[0][0][0] == "hstate amber" and "do not restart" in r[0][0][1] and "973" in r[0][0][1] else bad)(
    "0.5.7.1: this node is a peer's last witness: an AMBER 'do not restart' chip names node 973 (%s)" % (r,))
r = rec_chip({"reconcile_no_witness_s": 0, "restart": {"safe": True, "witnesses": 2, "safe_in_ms": 0, "waits_for": []}})
(ok if not r[0] and not r[1] else bad)("0.5.7.1: nothing open: no reconcile chip (%s)" % (r,))
m2 = mem(2, "ready"); m2["reconciling"] = True; m2["sole_witness"] = 0
m3 = mem(3, "ready"); m3["reconciling"] = True; m3["sole_witness"] = 1
h = hal([mem(1, "ready", True), m2, m3])
(ok if not h[0] and h[1] == "hal amber" and "node 2 reconcile has no witness" in h[2] and "node 3" not in h[2] else bad)(
    "0.5.7.1: a member whose reconcile has no witness is named in the fleet chip, amber; one with a witness is not (%s)" % (h,))
# and its CARD blinks red and says why; one reconciling with a witness says so, calmly
fh = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
c2 = re.search(r'class="node ready nowit"[^>]*>(.*?)</a>', fh, re.S)
c3 = re.search(r'title="node 3[^"]*"[^>]*>(.*?)</a>', fh, re.S)
(ok if c2 and "reconcile has no witness" in c2.group(1) and c3 and "reconciling after its restart" in c3.group(1)
    and "nowit" not in (c3.group(0)[:200] if c3 else "") else bad)(
    "S388: the card of a member whose reconcile has no witness blinks (nowit) and says to restart it; one with a witness says reconciling")
# the one reconciling WITH a witness blinks amber (attn) - not red, not twice; a ready
# member with no pass open stays calm
(ok if 'class="node ready attn"' in fh and fh.count(' attn') == 1 and 'class="node ready nowit"' in fh
    and not re.search(r'class="node ready attn"[^>]*title="node 2', fh)
    and re.search(r'class="node ready attn"[^>]*title="node 3', fh) else bad)(
    "S390: the member reconciling with a witness blinks amber (attn); the one with no witness red only; the rest calm (%s)"
    % re.findall(r'class="(node [^"]*)"[^>]*title="(node \d+)', fh))
# a member on an OLDER build than the fleet's newest blinks amber and names its build; the
# newest and a member without a version stay calm; the compare is numeric (0.6.10 > 0.6.9)
def vm(n, v, me=False):
    d = mem(n, "ready", me); d["version"] = v; return d
h = hal([vm(1, "0.6.6", True), vm(2, "0.6.5"), vm(3, "0.6.6")])
fh = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
(ok if not h[3] and "mixed versions" in h[2] and fh.count(' attn') == 1
    and re.search(r'class="node ready attn"[^>]*title="node 2', fh)
    and fh.count("runs v0.6.5 - the newest in the fleet is v0.6.6") == 1 else bad)(
    "UP1: the card on the older build blinks amber and says 'runs v0.6.5 - the newest in the fleet is v0.6.6'; the rest calm (%s)"
    % re.findall(r'class="(node [^"]*)"[^>]*title="(node \d+)', fh))
hal([vm(1, "0.6.6", True), vm(2, "0.6.6"), mem(3, "ready")])
fh = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
(ok if ' attn' not in fh and 'runs v' not in fh else bad)("UP1: equal builds and a member without a version: no card blinks")
hal([vm(1, "0.6.10", True), vm(2, "0.6.9")])
fh = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
(ok if re.search(r'class="node ready attn"[^>]*title="node 2', fh) and "newest in the fleet is v0.6.10" in fh else bad)(
    "UP1: 0.6.10 is newer than 0.6.9 - the compare is numeric, not textual")
# this node's own card says how far its walk has got; the reconcile row says it too, open,
# and after a fast path what the witness replayed
def all_html():
    return ctx.eval("Object.keys(__els).map(function(k){return __els[k].innerHTML||'';}).join(' ')") or ""
st5 = json.loads(stats); c5 = dict(st5.get("cluster") or {})
c5.update({"reconcile_open": True, "reconcile_walked": 500, "reconcile_walk_total": 1000, "reconcile_rate": 100,
           "reconcile_eta_s": 5, "reconcile_budget": 1024, "reconcile_fast": False,
           "reconcile_fast_why": "no snapshot was loaded - what came back is the WAL alone"})
st5["cluster"] = c5
ctx.execute("__e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st5))
e5 = ctx.eval("__e"); h5 = all_html()
m1 = mem(1, "ready", True); m1["reconciling"] = True; m1["sole_witness"] = 2
ctx.execute("__e=null; try{ drawFleet(%s); }catch(e){ __e=String(e); }" % json.dumps([m1, mem(2, "ready")]))
f5 = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
(ok if not e5 and not ctx.eval("__e") and "walked 50% \N{MIDDLE DOT} 100 keys/s \N{MIDDLE DOT} about 5s left" in f5
    and "<b>open</b> \N{MIDDLE DOT} walked 50%" in h5 and "budget 1024/s" in h5 else bad)(
    "S395: open, walking - the self card and the reconcile row say 50%%, 100 keys/s, about 5s left (%s)"
    % (e5 or re.findall(r'reconciling after its restart[^<]*', f5)))
c5.update({"reconcile_open": False, "reconcile_fast": True, "reconcile_fast_deletes": 4812, "reconcile_ms": 2300,
           "reconcile_fast_why": ""})
ctx.execute("__e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st5))
h6 = all_html()
(ok if not ctx.eval("__e") and "2.3 s \N{MIDDLE DOT} fast path: 4812 deletes and expiries replayed by a witness" in h6 else bad)(
    "S392: after a fast path the reconcile row says how long and what the witness replayed")

# the card names each member's build; more than one build among the live members is an amber
# header chip naming them (an upgrade in progress)
v1 = mem(1, "ready", True); v1["version"] = "0.6.5"; v1["wire_epochs"] = [2, 2]
v2 = mem(2, "ready"); v2["version"] = "0.6.5"; v2["wire_epochs"] = [2, 2]
v3 = mem(3, "ready"); v3["version"] = "0.6.4"
h = hal([v1, v2, v3])
fv = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
(ok if not h[3] and h[1] == "hal amber" and "mixed versions: 0.6.4 x1, 0.6.5 x2" in h[2]
    and "v0.6.5 \N{MIDDLE DOT} wire 2" in fv and "v0.6.4</div>" in fv else bad)(
    "UP1: versions on the cards, and 'mixed versions' in the header (%s)" % (h,))
v1["rev"] = "2a03d3b"
h = hal([v1, v2, v3])
fv = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
(ok if "v0.6.5 (2a03d3b) \N{MIDDLE DOT} wire 2" in fv and "v0.6.4</div>" in fv else bad)(
    "UP1: a card names its member's build rev beside the version, as perfcached -V does")
v3["version"] = "0.6.5"
h = hal([v1, v2, v3])
(ok if "mixed versions" not in (h[2] or "") else bad)("UP1: one build - no versions chip (%s)" % (h,))

# the clients card: its chips add up to the open figure, and the connection limit is
# not a chip beside the dialects (it would read as a peak) unless it matters
def clients_card(st):
    ctx.execute("__e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    mh = ctx.eval("__els['metrics']?__els['metrics'].innerHTML:''") or ""
    mm = re.search(r"<div class=k>clients</div><div class=v>(.*?)</div><div class=s>(.*?)</div>", mh, re.S)
    return (mm.group(2) if mm else ""), ctx.eval("__e")
def chipsum(chips):
    return sum(int(n.replace(",", "")) for n in re.findall(r">(?:binary|resp|idle) ([\d,]+)<", chips))
live_st = json.loads(stats)
chips, e = clients_card(live_st)
(ok if chips and not e and "max " not in chips and "limit" not in chips else bad)(
    "the clients card shows no 'max' chip, and no limit while far from it (%s)" % (re.sub(r"<[^>]*>", " ", chips).strip() or e))
(ok if chipsum(chips) == live_st["clients"]["open"] else bad)(
    "its chips add up to the open figure: %d of %d" % (chipsum(chips), live_st["clients"]["open"]))
held = json.loads(stats)
held["clients"]["open"] += 3                 # three that have not sent a request
held["clients"]["max"] = held["clients"]["open"]
chips, e = clients_card(held)
(ok if "idle 3<" in chips and chipsum(chips) == held["clients"]["open"] else bad)(
    "three connections with no request yet read 'idle 3', and the chips still add up (%s)" % re.sub(r"<[^>]*>", " ", chips).strip())
(ok if re.search(r"var\(--bad\)[^>]*>limit ", chips) else bad)(
    "at the limit, the limit is on the card in the colour of trouble")
# refusals at the memory floor are inside clients.refused: the floor gets its own chip
# (trouble colour, figures in the hover) and the limit chip counts only its own refusals
mg = json.loads(stats)
mg["clients"]["refused"] = 7; mg["clients"]["win_refused"] = 7
mg["clients"]["memory"] = {"guard": True, "refusing": True, "refused": 7, "win_refused": 7,
                           "floor": 161061270, "arena_reserve": 0, "available": 100 << 20,
                           "limit": 1 << 30, "source": "meminfo"}
chips, e = clients_card(mg)
txt = re.sub(r"<[^>]*>", " ", chips)
(ok if not e and re.search(r'var\(--bad\)[^>]*title="[^"]*less than 154 MB stays free[^"]*">memory floor \u00b7 7 refused in 5 min<', chips) else bad)(
    "refusing at the memory floor: a red 'memory floor - 7 refused in 5 min' chip, the floor in its hover (%s)" % (e or txt.strip()))
(ok if "limit" not in txt else bad)("and no limit chip for refusals that were the floor's (%s)" % txt.strip())
mg["clients"]["refused"] = 10; mg["clients"]["win_refused"] = 10
mg["clients"]["memory"]["refusing"] = False
chips, e = clients_card(mg)
(ok if re.search(r">limit [\d,\s\u00a0\u202f]+ \u00b7 3 refused in 5 min<", chips) and "memory floor \u00b7 7" in chips else bad)(
    "10 refused, 7 at the floor: the limit chip says 3, the floor chip still shows its 7 while they are in the window (%s)" % re.sub(r"<[^>]*>", " ", chips).strip())

html = ctx.eval("__els['cmds']?__els['cmds'].innerHTML:''") or ""
rows = html.count("<tr")
# the rows are the verbs the WINDOW saw - the daemon is seconds
# old here, so that is every verb called - and nothing else
live = [c for c in json.loads(stats).get("commands", []) if c.get("win_calls", 0) > 0]
(ok if rows == len(live) and rows > 1 else bad)(
    "the commands table draws one row per verb the window saw: %d rows for %d verbs" % (rows, len(live)))
(ok if "nothing called" not in html and "\u2014" not in html and "no commands yet" not in html else bad)(
    "no placeholder and no dashed row with verbs in hand")
(ok if re.search(r"get</td>|>get<", html) or "get" in html else bad)(
    "the RESP get is among them")

# on every surface that names a command, a CMD request is the row cmd:<method>, drawn
# as "get (cmd)"; a RESP name is bare
plane = ctx.eval("__els['plane']?__els['plane'].innerHTML:''") or ""
# the commands table sorts by calls on a click of its header, names each verb with its
# dialect, and folds to the busiest verb then
cm_live = [c for c in json.loads(stats).get("commands", []) if c.get("win_calls", 0) > 0]
try:
    ctx.execute("CMDSORT='calls'; cmdshow();")
except Exception as _x:
    print("  (the page has no sortable commands table: %s)" % str(_x)[:80])
bc = ctx.eval("__els['cmds']?__els['cmds'].innerHTML:''") or ""
bl = ctx.eval("__els['cmdtog'].textContent") or ""
top = max(cm_live, key=lambda c: c["win_calls"]) if cm_live else {}
first = re.sub(r"<[^>]*>", "", (re.findall(r"<td>(.*?)</td>", bc) or [""])[0])
(ok if cm_live and first.startswith(top.get("verb", top.get("name", "?"))) and "the busiest of %d verbs" % len(cm_live) in bl else bad)(
    "sorted by calls on a click: the busiest verb first (%s, %d calls) and the fold says 'the busiest' (%r)" % (first, top.get("win_calls", 0), bl))
(ok if "(cmd)" in bc and "(resp)" in bc and "cmd:" not in bc else bad)(
    "each verb is named with its dialect, never as a composite name a reader has to parse")
try:
    ctx.execute("CMDSORT='slow'; cmdshow();")
except Exception:
    pass
(ok if "the slowest of" in (ctx.eval("__els['cmdtog'].textContent") or "") else bad)("and back to the slowest call on a click of its column")
(ok if not re.search(r"<h3>(commands · by calls|slow log · tail|alerts)", plane) else bad)(
    "the by-calls, slow-log and alerts cards are off the plane - they are sections now")
# the slow log: newest first, folded to the newest entry, escaped, the hover whole
def slow_sec(sl):
    st = json.loads(stats); st["slowlog"] = sl
    ctx.execute("__els['slow']&&(__els['slow'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    return (ctx.eval("__els['slow']?__els['slow'].innerHTML:''") or "", ctx.eval("__els['sltog'].textContent") or "", ctx.eval("__e"))
# the page says "ago" from Date.now() at drawing time, not the stats document's "time":
# stamped from the clock now, with 30-32 s allowed for the drawing itself
_now = int(__import__("time").time())
sh, sll, se = slow_sec([{"ts": _now - 30, "usec": 12500, "argv": ["SET", "k<b>1</b>", "v"], "addr": "10.1.1.1:5000", "name": "app"},
                        {"ts": _now - 90, "usec": 2100, "argv": ["GET", "k2"], "addr": "10.1.1.2:5001"},
                        {"ts": _now - 400, "usec": 1500, "argv": ["DEL", "k3"]}])
srows = re.findall(r"<tr([^>]*)>(.*?)</tr>", sh, re.S)
(ok if not se and len(srows) == 3 and srows[0][0] == "" and all(r[0] == " class=cx" for r in srows[1:]) else bad)(
    "the slow log: one row an entry, the newest shown folded, the rest behind the fold (%s)" % (se or [r[0] for r in srows]))
(ok if "<b>1</b>" not in sh and "k&lt;b&gt;1&lt;/b&gt;" in sh and 'title="SET k&lt;b&gt;1&lt;/b&gt; v"' in sh else bad)(
    "a slow command is escaped, whole in its hover")
(ok if "12.5 ms" in sh and "10.1.1.1:5000" in sh and "[app]" in sh and re.search(r"\b3[0-2]s ago", sh) else bad)(
    "with what it took, the client and its name, and how long ago (%s)" %
    (re.search(r"\d+[smhd] ago", sh).group(0) if re.search(r"\d+[smhd] ago", sh) else "no ago"))
(ok if sll == "the newest of 3 - click for all" else bad)("the fold says what it hides (%r)" % sll)
sh, sll, se = slow_sec([])
(ok if not se and ">empty<" in sh and sll == "empty" else bad)("an empty slow log says so (%r)" % sll)
(ok if re.search(r'<div class="stk"><div class="pc"><h3>memory</h3>.*?</div></div>'
                 r'<div class="pc"><h3>backpressure</h3>', plane, re.S) else bad)(
    "memory and backpressure share one stacked cell")
# ... and so do the rest of the short cards, from the GROUPS table read off the page:
# every group is ONE cell holding its cards in order, none lost or doubled
titles = re.findall(r"<h3>(.*?)</h3>", plane)
(ok if len(titles) >= 18 and len(set(titles)) == len(titles) else bad)(
    "every card is on the plane exactly once after the regrouping (%d cards, %d distinct)"
    % (len(titles), len(set(titles))))
def stacks(html):
    return [re.findall(r"<h3>(.*?)</h3>", c)
            for c in re.findall(r'<div class="stk">(.*?)</div></div></div>', html, re.S)]
# GROUPS lives inside drawStats(), so it is read out of the script as served
gm = re.search(r"GROUPS=(\[\[.*?\]\]);", script, re.S)
groups = json.loads(ctx.eval("JSON.stringify(%s)" % gm.group(1))) if gm else []
want = [g for g in ([t for t in g if t in titles] for g in groups) if len(g) >= 2]
got = stacks(plane)
missing = sorted(set(t for g in groups for t in g) - set(titles))
(ok if groups and got == want and len(want) == len(groups) else bad)(
    "the short cards share cells as the GROUPS table says: %d stacks of %s cards, for %d groups%s"
    % (len(got), [len(c) for c in got], len(groups),
       "; not on the plane: %s" % missing if missing else
       "" if got == want else "; got %s" % got))
# the page again with a trio: one cell of three, a title not on the plane skipped,
# a group left with one card drawn bare, and every card still there once
p3, e3 = "", "no GROUPS table in the script"
if gm:
    c3 = js2py.EvalJs()
    c3.execute(STUB)
    c3.execute("__DATA['stats']=%s; __DATA['members']=%s;" % (json.dumps(stats), json.dumps(members)))
    c3.execute(script.replace(gm.group(0), "GROUPS=%s;" % json.dumps(
        [["memory", "no such card", "backpressure", "process"], ["listeners", "no such card"]]), 1))
    c3.execute("var __e=null; try{ drawStats(JSON.parse(__DATA['stats'])); }catch(e){ __e=String(e); }")
    p3, e3 = c3.eval("__els['plane']?__els['plane'].innerHTML:''") or "", c3.eval("__e")
t3 = re.findall(r"<h3>(.*?)</h3>", p3)
(ok if not e3 and stacks(p3) == [["memory", "backpressure", "process"]]
       and sorted(t3) == sorted(titles) else bad)(
    "a trio in the table is one cell of three, and a lone survivor stands bare (%s)"
    % (e3 or stacks(p3)))
(ok if re.search(r'<div class="stk"><div class="pc"><h3>memory budget</h3>.*?<h3>cluster auth</h3>', plane, re.S) else bad)(
    "memory budget stands over cluster auth")
# ... and the ORDER of the cells, once decided, is kept: heights that
# drift between polls must not move anything; a new cell or a new width may
o1 = list(ctx.eval("planeOrder(['a','b','c'],[10,30,20],900)"))
o2 = list(ctx.eval("planeOrder(['a','b','c'],[99,1,50],900)"))
o3 = list(ctx.eval("planeOrder(['a','b','c','d'],[99,1,50,70],900)"))
o4 = list(ctx.eval("planeOrder(['a','b','c','d'],[1,2,3,4],1400)"))
(ok if o1 == ['b','c','a'] else bad)("the first draw orders the cells tallest first (%s)" % o1)
(ok if o2 == o1 else bad)("heights that change between polls move nothing (%s)" % o2)
(ok if o3 == ['a','d','c','b'] else bad)("a cell that appears re-decides the order (%s)" % o3)
(ok if o4 == ['d','c','b','a'] else bad)("and so does a new plane width (%s)" % o4)

# and with NOTHING in the window, the table says so - through the same
# renderer, on a /stats whose window counts are zeroed
zeroed = json.loads(stats)
for c in zeroed.get("commands", []):
    for k in list(c):
        if k.startswith("win_"): c[k] = 0
ctx.execute("__els['cmds'].innerHTML=''; __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }"
            % json.dumps(zeroed))
err2 = ctx.eval("__e")
html2 = ctx.eval("__els['cmds'].innerHTML") or ""
label2 = ctx.eval("__els['cmdtog'].textContent") or ""
(ok if not err2 and "nothing called in the last 5 min" in html2 and html2.count("<tr") == 1 else bad)(
    "an empty window renders one placeholder row that says so (%s)" % (err2 or html2[:60]))
(ok if label2 == "nothing in the last 5 min" else bad)(
    "and the fold label agrees (%r)" % label2)
# a read-through collection gets its own line under its row - what the upstream answered;
# a plain collection gets none, and the upstream's host is text, never markup
rt = json.loads(stats)
cs = rt.get("collections", [])
(ok if cs else bad)("the live /stats has a collection to dress as read-through (%d)" % len(cs))
if cs:
    # the line is the last five minutes - the daemon's win_ figures,
    # set apart from the lifetime totals so the test can tell which it read
    cs[0]["upstream"] = {"host": "10.9.9.13<img src=x onerror=x()>", "port": 6379, "tracking": True,
                         "fetches": 91000, "absent": 90990, "fill_string": 10, "fill_hash": 0, "fill_json": 0,
                         "shadow_hits": 925, "negative_hits": 994000, "shadow_entries": 48,
                         "fetch_us_avg": 999, "errors": 0, "timeouts": 0,
                         "win_fetches": 1000, "win_absent": 990, "win_fill_string": 10, "win_fill_hash": 0,
                         "win_fill_json": 0, "win_shadow_hits": 25, "win_negative_hits": 4000,
                         "win_errors": 0, "win_timeouts": 0, "win_fetch_n": 1000, "win_fetch_us_sum": 303000}
    ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }"
                % json.dumps(rt))
    e3 = ctx.eval("__e")
    ch = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
    up = re.findall(r"<tr class=up>.*?</tr>", ch)
    (ok if not e3 and len(up) == 1 else bad)(
        "one read-through line, under the collection that has an upstream (%s; %d lines)" % (e3 or "clean", len(up)))
    u = up[0] if up else ""
    # a read that waited for a fetch is counted again where it ends (a copy
    # or an absent mark), so the fetches are a SUBSET of the lookups
    want = ["read-through", "tracking on", "<b>4025</b> lookups = <b>25</b> with a value + <b>4000</b> absent",
            "<b>1000</b> of them fetched from the upstream (10 found, 990 absent, avg 303", "<b>48</b> copies held"]
    miss = [w for w in want if w not in u]   # nf() groups only 5+ digits
    (ok if u and not miss else bad)("the line adds up: 25 with a value + 4,000 absent = 4,025 lookups, 1,000 of them fetched (missing: %s)"
                                    % (miss or "none"))
    (ok if u and "<img" not in u and "&lt;img" in u else bad)("the upstream host is escaped, not markup (%s)" % u[:120])
    # EXISTS / TTL / TYPE answered by a PRESENT mark are lookups too,
    # and a key found present (no value read) is found
    cs[0]["upstream"]["win_present_hits"] = 300; cs[0]["upstream"]["win_fill_present"] = 5
    ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(rt))
    u3 = (re.findall(r"<tr class=up>.*?</tr>", ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or "") or [""])[0]
    want3 = ["<b>4325</b> lookups = <b>25</b> with a value + <b>300</b> present, no value read + <b>4000</b> absent", "(15 found, 990 absent"]
    miss3 = [w for w in want3 if w not in u3]
    (ok if u3 and not miss3 else bad)("ST2: 25 + 300 present + 4,000 absent = 4,325 lookups; 15 found counts the 5 found present (missing: %s)" % (miss3 or "none"))
    del cs[0]["upstream"]["win_present_hits"]; del cs[0]["upstream"]["win_fill_present"]
    # a collection that refuses writes says so on its line, with what
    # it refused in the window
    cs[0]["upstream"]["writes"] = "refuse"; cs[0]["upstream"]["win_writes_refused"] = 14
    ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(rt))
    u2 = (re.findall(r"<tr class=up>.*?</tr>", ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or "") or [""])[0]
    (ok if "<b>read-only</b> (14 writes refused)" in u2 else bad)("a read-only read-through says so: read-only (14 writes refused) (%s)" % u2[:160])
# the headline hit rate is the caches' rate; a read-through collection gets its own
# figure, the share answered here without the upstream
def coll(base, name, h, m, up=None):
    c = json.loads(json.dumps(base)); c["name"] = name
    c["hits_client"] = h; c["misses_client"] = m; c["hits"] = h; c["misses"] = m
    # the card's 5-minute line reads the daemon's windows; here they
    # are what the second render adds, as a window would be
    c["win_hits_client"] = c.get("_wh", 0); c["win_misses_client"] = c.get("_wm", 0)
    c.pop("fleet", None); c.pop("upstream", None)
    if up is not None:
        c["upstream"] = {"host": "10.9.9.13", "port": 6379, "tracking": True, "fetches": up,
                         "absent": up, "fill_string": 0, "fill_hash": 0, "fill_json": 0,
                         "shadow_hits": h, "negative_hits": m, "shadow_entries": 1,
                         "fetch_us_avg": 300, "errors": 0, "timeouts": 0}
    return c
def win(c, h, m, f=None):
    c["win_hits_client"] = h; c["win_misses_client"] = m
    if f is not None:
        c["upstream"]["win_fetches"] = f
    return c
b0 = json.loads(stats); base = (b0.get("collections") or [{}])[0]
def card(st):
    ctx.execute("__e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    mh = ctx.eval("__els['metrics']?__els['metrics'].innerHTML:''") or ""
    m = re.search(r'<div class=metric title="([^"]*)"><div class=k>hit rate \(30 s\)</div><div class=v>([^<]*)</div><div class=s>([^<]*)</div>', mh)
    return (m.groups() if m else None), ctx.eval("__e")
s1 = json.loads(stats); s1["since"] = {"reset_at": 77, "s": 100}
s1["collections"] = [coll(base, "th", 1000, 0), coll(base, "pr", 10, 5000, up=200)]
card(s1)                                   # the window's first sample
s2 = json.loads(json.dumps(s1))
s2["collections"] = [win(coll(base, "th", 1073, 0), 73, 0), win(coll(base, "pr", 11, 5522, up=226), 1, 522, 26)]
c2, e5 = card(s2)
(ok if c2 and not e5 and c2[1] == "100.0%" else bad)(
    "the card is the caches' rate: th's 100.0%%, not the lookup-weighted 12%% (%s, %s)" % (c2, e5))
(ok if c2 and "caches" in c2[2] and "read-through 95.0% answered here" in c2[2] else bad)(
    "and the read-through collection has its own figure: 523 lookups, 26 fetched = 95.0%% answered here (%s)" % (c2[2] if c2 else None,))
(ok if c2 and c2[0].startswith("last 5 min") and "th: 100.0% of 73 lookups" in c2[0] and "pr (read-through): 0.2% found of 523 lookups, 95.0% answered here" in c2[0] else bad)(
    "the hover names each collection's share (%s)" % (c2[0][:160] if c2 else None,))
s3 = json.loads(json.dumps(s2)); s3["collections"] = [win(coll(base, "pr", 11, 5522, up=226), 1, 522, 26)]
c3, _ = card(s3)
(ok if c3 and "all collections" in c3[2] and "answered here" not in c3[2] else bad)(
    "only read-through collections: the card falls back to all of them (%s)" % (c3[2] if c3 else None,))
# the headings say "last 5 min" and the figures are the daemon's five-minute windows;
# a counter with no window yet shows a dash, never a total
sw = json.loads(stats); sw["since"] = {"reset_at": 0, "s": 99999, "win_s": 300}
for x in sw.get("collections", []):
    x["hits_client"] = 4567890; x["misses_client"] = 1234567; x["stores_client"] = 7654321; x["expired"] = 3333333
    x["win_hits_client"] = 4321; x["win_misses_client"] = 123; x["win_stores_client"] = 765; x["win_expired"] = None
    x["fleet"] = {"basis": "fullest", "members": 3, "reporting": 3, "entries": 3, "copies": 9,
                  "expired": 9999999, "hits": 13703670, "misses": 3703701, "stores": 22962963, "removes": 0,
                  "win_expired": None, "win_hits": 12963, "win_misses": 369, "win_stores": 2295, "win_removes": 0}
ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(sw))
e6 = ctx.eval("__e"); ch6 = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
cells = re.findall(r'<span class=hv><span class=n>([^<]*)</span><span class=hl>([^<]*) here</span></span>', ch6)
(ok if not e6 and ("12\u202f963", "4321") in cells and ("369", "123") in cells and ("2295", "765") in cells else bad)(
    "fleet cells show the five-minute windows (12,963 / 4,321 here), not the lifetime (13,703,670) (%s; %s)" % (e6 or "clean", cells[:6]))
(ok if ("-", "-") in cells and "9\u202f999\u202f999" not in ch6 and "3\u202f333\u202f333" not in ch6 else bad)(
    "a counter with no window yet shows a dash, never its total (%s)" % ([c for c in cells if c[0] == "-"][:2],))
(ok if "13\u202f703\u202f670" not in ch6 and "4\u202f567\u202f890" not in ch6 else bad)("no lifetime total reaches the table")
(ok if "<h2>collections <span class=s>counters: last 5 min</span>" in page and "<h2>cluster plane <span class=s>counters: last 5 min</span></h2>" in page else bad)(
    "the collections and cluster-plane headings both say counters: last 5 min")
(ok if "since start" not in re.sub(r"/\\*.*?\\*/", "", script, flags=re.S) else bad)(
    "no 'since start' label is left anywhere in the page's script")
# the WAL card's times in the unit a reader thinks in (us / ms / s)
wt = json.loads(stats)
wt["wal"] = {"fsync": "everysec", "appended": 10, "bytes": 1000, "dropped": 0, "late": 0,
             "overruns": 0, "heals": 0, "heals_recent": 0, "free_segments": 8, "staged": 0, "unsynced": 89,
             "observed": {"fsync_n": 6833, "fsync_avg_us": 999, "fsync_recent_us": 104010,
                          "fsync_max_us": 9999999, "probe_p50_us": 3357, "probe_underestimated": True,
                          "win_fsync_n": 100, "win_fsync_sum_us": 1282700, "win_fsync_max_us": 1488827},
             "probe": {"fsync_p50_us": 3357, "fsync_p99_us": 5016, "seq_mb_s": 274}}
# the cards are built inside drawStats() and land in #plane
ctx.execute("__els['plane']&&(__els['plane'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(wt))
e4 = ctx.eval("__e")
pl = ctx.eval("__els['plane']?__els['plane'].innerHTML:''") or ""
m = re.search(r"<h3>durability \u00b7 wal</h3>(.*?)</div></div>", pl)
wc = m.group(1) + "</div>" if m else ""
(ok if wc else bad)("the WAL card is on the plane (%d bytes of plane)" % len(pl))
rows = dict(re.findall(r'<div class="kv(?: w)?"><span>([^<]*)</span><span>([^<]*)</span></div>', wc))
want = {"fsync now (ewma)": "104 ms", "fsync (avg / max)": "12.8 ms / 1.5 s",
        "probe p50/p99": "3.4 ms / 5.0 ms, 274 MB/s"}
got = dict((k, rows.get(k)) for k in want)
(ok if not e4 and got == want else bad)("the WAL card shows its times in us / ms / s (%s; got %s)" % (e4 or "clean", got))
# the ring's shape and use, and how fast it fills against the snapshots that free it: amber
# when the free space lasts under twice a snapshot, red when the log fills faster than one
def wal_rows(wal, rdb):
    st = json.loads(stats); st["wal"] = wal; st["rdb"] = rdb
    ctx.execute("__els['plane']&&(__els['plane'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    p = ctx.eval("__els['plane']?__els['plane'].innerHTML:''") or ""
    mm = re.search(r"<h3>durability \u00b7 wal</h3>(.*?)</div></div>", p)
    return dict((k, (c, v)) for c, k, v in re.findall(
        r'<div class="kv( [wb])?"><span>([^<]*)</span><span>([^<]*)</span></div>', mm.group(1) + "</div>" if mm else "")), ctx.eval("__e")
w5 = dict(wt["wal"]); w5.update({"free_segments": 8, "segments": 48, "segment_mb": 64, "size_mb": 3072,
    "used_segments": 40, "used_pct": 83, "fill_mb_s": 12.3, "full_in_s": 0.4, "ring_fill_s": 250})
r5, e5 = wal_rows(w5, {"saves": 3, "running": False, "last_dur_ms": 1000})
want5 = {"segments": (" w", "8 free of 48 \u00b7 48 \u00d7 64 MB = 3.00 GB"),
         "used (no snapshot covers it yet)": (" w", "83%"),
         "filling": (" w", "12.3 MB/s \u00b7 free space lasts 0.4 s"),
         "whole log fills in": ("", "4m 10s \u00b7 a snapshot takes 1.0 s")}
got5 = dict((k, r5.get(k)) for k in want5)
(ok if not e5 and got5 == want5 else bad)(
    "S437: the WAL card says 8 free of 48 x 64 MB, 83%% used, the fill rate and how long the free space lasts, amber "
    "under twice a snapshot (%s; got %s)" % (e5 or "clean", got5))
w6 = dict(w5); w6.update({"used_pct": 20, "free_segments": 38, "full_in_s": 0.4, "ring_fill_s": 0.5})
r6, e6 = wal_rows(w6, {"saves": 3, "running": False, "last_dur_ms": 1000})
(ok if not e6 and r6.get("whole log fills in") == (" b", "0.5 s \u00b7 a snapshot takes 1.0 s") and r6.get("used (no snapshot covers it yet)") == ("", "20%") else bad)(
    "S437: red when the whole log fills faster than one snapshot takes (%s; got %s)" % (e6 or "clean", r6.get("whole log fills in")))
w7 = dict(wt["wal"])                       # an older daemon: no shape, no rates
r7, e7b = wal_rows(w7, {"saves": 0, "running": False})
(ok if not e7b and r7.get("segments") == ("", "8 free") and r7.get("filling") == ("", "\u2014") else bad)(
    "S437: an older daemon's card still reads (%s; got %s %s)" % (e7b or "clean", r7.get("segments"), r7.get("filling")))
# the negative cache card says expiries apart from deletes, and shows the drops over
# the plane's 5 minutes
def neg_rows(tr, acks=None):
    st = json.loads(stats); c0 = dict(st.get("cluster") or {}); c0["tombstones_retained"] = tr
    if acks is not None:
        c0["acks"] = acks
    st["cluster"] = c0
    ctx.execute("__els['plane']&&(__els['plane'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    p = ctx.eval("__els['plane']?__els['plane'].innerHTML:''") or ""
    mm = re.search(r"<h3>negative cache</h3>(.*?)</div></div>", p)
    return dict((k, (c, v)) for c, k, v in re.findall(
        r'<div class="kv( [wb])?"><span>([^<]*)</span><span>([^<]*)</span></div>', mm.group(1) + "</div>" if mm else "")), ctx.eval("__e")
t8 = {"entries": 124, "max": 1000000, "retain_s": 900, "expiries": 100, "dropped_early": 12356837,
      "win_dropped_early": 66470, "dropped_early_expiries": 12356800, "win_dropped_early_expiries": 66470}
r8, e8 = neg_rows(t8)
want8 = {"deletes + expiries kept": ("", "124 of 1\u202f000\u202f000 \u00b7 100 expiries"),
         "kept for": ("", "900 s"),
         "dropped before that": (" w", "66\u202f470 \u00b7 66\u202f470 expiries")}
got8 = dict((k, r8.get(k)) for k in want8)
(ok if not e8 and got8 == want8 else bad)(
    "S443: the card says deletes + expiries kept, and the last 5 minutes' drops with the expiries among them (%s; got %s)" % (e8 or "clean", got8))
t9 = {"entries": 124, "max": 1000000, "retain_s": 900, "dropped_early": 12356837}   # an older daemon
r9, e9 = neg_rows(t9)
(ok if not e9 and r9.get("dropped before that") == ("", "-") else bad)(
    "S443: an older daemon publishes no window - a dash, never its total (%s; got %s)" % (e9 or "clean", r9))
# the deletes waiting for members, which member they wait for,
# and the stuck one; an older daemon (no numbered, no held_by) says neither
t10 = dict(t8, numbered=40)
a10 = {"held_by": [{"origin": "00000000000000aa", "incarn": 1, "through": 10, "head": 50, "waiting": 40,
                    "node": 3, "self": False, "stuck": {"node": 3, "behind": 40, "still_s": 45}},
                   {"origin": "00000000000000bb", "incarn": 2, "through": 7, "head": 9, "waiting": 2,
                    "node": 0, "self": True, "stuck": None}]}
r10, e10 = neg_rows(t10, a10)
want10 = {"deletes awaiting members": ("", "40"),
          "waiting for": (" w", "node 3 \u00b7 40, this node \u00b7 2"),
          "stuck": (" w", "node 3 still 45 s \u00b7 40 behind")}
got10 = dict((k, r10.get(k)) for k in want10)
(ok if not e10 and got10 == want10 else bad)(
    "AT-11: the card says what waits for members, for whom, and the stuck one (%s; got %s)" % (e10 or "clean", got10))
(ok if not e8 and "waiting for" not in r8 and "deletes awaiting members" not in r8 else bad)(
    "AT-11: a daemon without the marks shows neither row (%s; got %s)" % (e8 or "clean", sorted(r8)))
# a fleet that does not confirm (a member on tombstone_acks = no) keeps its numbered deletes by time:
# nothing awaits members, so the row says so rather than reading as a stuck queue
r11, e11 = neg_rows(dict(t8, numbered=4800), {"fleet": {"confirming": False, "waiting_for": [2, 3]}, "held_by": []})
(ok if not e11 and r11.get("numbered deletes (kept by time)") == ("", "4800") and "deletes awaiting members" not in r11 else bad)(
    "the time rule: numbered deletes kept by time, not awaiting members (%s; got %s)" % (e11 or "clean", sorted(r11.items())))
# connects per second on the clients card, from both doors' accept counters between polls
# (the average from the five-minute windows); the door cards say "connects (5 min)"
ctx.execute("var __now=1000000; Date.now=function(){return __now;};")
cs = json.loads(stats); cs["since"] = {"reset_at": 4242, "s": 1000, "win_s": 300}
cs.setdefault("resp", {}); cs.setdefault("native", {})
cs["resp"]["conns"] = 100000; cs["native"]["conns"] = 50000
cs["resp"]["win_conns"] = 60000; cs["native"]["win_conns"] = 30000
def conn_line(st):
    ctx.execute("__els['plane']&&(__els['plane'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    mh = ctx.eval("__els['metrics']?__els['metrics'].innerHTML:''") or ""
    m = re.search(r"<div class=k>clients</div>.*?<div class=s>connects ([^<]*)</div>", mh, re.S)
    return (m.group(1) if m else None), ctx.eval("__e")
l1, e7 = conn_line(cs)                     # a new reset_at: no baseline yet
ctx.execute("__now+=2000;")
cs2 = json.loads(json.dumps(cs)); cs2["resp"]["conns"] += 6000; cs2["native"]["conns"] += 4000
l2, e8 = conn_line(cs2)
(ok if not e7 and l1 == "— · 5 min avg 300/s" else bad)(
    "first sample: no rate yet; the 5 min average is the daemon's windows, 90,000 in 300 s = 300/s (%s, %s)" % (l1, e7))
(ok if not e8 and l2 == "5000/s · 5 min avg 300/s" else bad)(
    "10,000 connects across both doors in 2 s read 5000/s (%s, %s)" % (l2, e8))
pl = ctx.eval("__els['plane']?__els['plane'].innerHTML:''") or ""
nb = re.search(r"<h3>native · binary</h3>(.*?)</div></div>", pl); rd = re.search(r"<h3>resp door</h3>(.*?)</div></div>", pl)
lab = lambda m: re.findall(r'<div class="kv(?: w)?"><span>([^<]*)</span>', m.group(1)) if m else []
(ok if "connects (5 min)" in lab(nb) and "connections" not in lab(nb) else bad)(
    "the native door card says 'connects (5 min)' (%s)" % lab(nb))
(ok if "connects (5 min)" in lab(rd) and "clients" not in lab(rd) else bad)(
    "the resp door card says 'connects (5 min)', not 'clients' (%s)" % lab(rd))
ctx.execute("__now+=2000;")
cs3 = json.loads(json.dumps(cs2)); cs3["since"]["reset_at"] = 4343; cs3["resp"]["conns"] = 10; cs3["native"]["conns"] = 5
l3, e9 = conn_line(cs3)
(ok if not e9 and l3 and l3.startswith("—") else bad)(
    "after a stats reset the counters fall: no negative rate, a dash until the next sample (%s)" % (l3,))
# the alerts card: each ring entry with what became of it by mail, in the viewer's local
# time; always 12 rows tall, every string escaped, no card for a daemon without alerts
import time as _t
NOW = int(_t.mktime(_t.strptime("2026-10-11 12:00:00", "%Y-%m-%d %H:%M:%S"))) * 1000
ctx.execute("var __dnow=Date.now; Date.now=function(){return %d;};" % NOW)
def alerts_sec(al, mail=None):
    st = json.loads(stats)
    if al is None: st.pop("alerts", None)
    else: st["alerts"] = al
    if mail is not None: st["mail"] = mail
    ctx.execute("__els['alrt']&&(__els['alrt'].innerHTML=''); __els['alsum']&&(__els['alsum'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    body = ctx.eval("__els['alrt']?__els['alrt'].innerHTML:''") or ""
    summ = ctx.eval("__els['alsum']?__els['alsum'].innerHTML:''") or ""
    rows = [(a.strip(), re.findall(r'<td([^>]*)>(.*?)</td>', inner, re.S))
            for a, inner in re.findall(r'<tr([^>]*)>(.*?)</tr>', body, re.S)]
    return rows, summ, ctx.eval("__els['alh']?__els['alh'].hidden:null"), ctx.eval("__e"), body
lt = lambda ms, f="%H:%M:%S": _t.strftime(f, _t.localtime(ms / 1000))
txt = lambda h: re.sub(r"<[^>]*>", "", h)
T1, T2, T3 = NOW - 600000, NOW - 61000, NOW - 86400000
al = {"mailer": "none",
      "active": [{"key": "upstream.0", "level": "warning", "since_ms": T1,
                  "text": "the read-through upstream <img src=x onerror=alert(1)>:6379 of collection 0 is unreachable"},
                 {"key": "wal.loss", "level": "critical", "since_ms": T2, "text": "the WAL lost records: 3 dropped"}],
      "recent": [{"ts_ms": T2, "level": "critical", "key": "wal.loss", "event": "raised",
                  "text": "the WAL lost records: 3 dropped", "mail": "mailed"},
                 {"ts_ms": T1, "level": "warning", "key": "upstream.0", "event": "raised",
                  "text": "the read-through upstream <img src=x onerror=alert(1)>:6379 of collection 0 is unreachable", "mail": "suppressed"},
                 {"ts_ms": T3, "level": "warning", "key": "upstream.0", "event": "cleared",
                  "text": "the read-through upstream came back", "mail": "below level"}]}
rows, summ, hid, e, body = alerts_sec(al)
# the alerts are a section that folds like the commands table: the summary beside its
# heading, a row per active alert, then the ring newest first
(ok if not e and hid is False and len(rows) == 5 else bad)(
    "S352b: the alerts section is drawn - 2 active, then the ring's 3 (%s)" % ((e or (hid, len(rows))),))
(ok if '<span style="color:var(--bad)">active: 2 · 1 critical</span>' in summ else bad)(
    "S352b: 'active: 2 - 1 critical' in the colour of trouble (%s)" % txt(summ))
c0 = rows[0][1] if rows else []
c1 = rows[1][1] if len(rows) > 1 else []
(ok if len(c0) == 5 and txt(c0[0][1]) == "since " + lt(T1) and txt(c0[1][1]) == "warning" and c0[3][0].startswith(' class="sx w"')
    and txt(c0[3][1]).startswith("the read-through upstream") and len(c1) == 5 and txt(c1[0][1]) == "since " + lt(T2)
    and c1[3][0].startswith(' class="sx b"') else bad)(
    "S352b: each active alert with its level and 'since' in local time, warn or trouble by level (%s | %s)"
    % ([txt(x[1]) for x in c0][:4], [txt(x[1]) for x in c1][:4]))
(ok if "<img" not in body and "&lt;img src=x" in body else bad)("S352b: an alert's text is escaped, never markup")
rec = [r[1] for r in rows[2:5]]
want = [(lt(T2), "critical", "raised", "the WAL lost records: 3 dropped", "mailed"),
        (lt(T1), "warning", "raised", "the read-through upstream", "suppressed"),
        (lt(T3, "%m-%d %H:%M:%S"), "warning", "cleared", "the read-through upstream came back", "below level")]
got = [tuple(txt(c[1]).replace("&lt;", "<").replace("&gt;", ">") for c in r) for r in rec]
(ok if len(got) == 3 and all(len(g) == 5 and g[0] == w[0] and g[1] == w[1] and g[2] == w[2] and g[3].startswith(w[3]) and g[4] == w[4]
                             for g, w in zip(got, want)) else bad)(
    "S352b: the ring newest first - local time, level, raised/cleared, text, and what the mail did; yesterday's with its date (%s)" % (got,))
(ok if rec and 'title="' in rec[0][3][0] and _t.strftime("%Y", _t.localtime(T2 / 1000)) in rec[0][3][0] and "wal.loss" in rec[0][3][0] else bad)(
    "S352b: the hover has the date, the key and the whole text (%s)" % (rec[0][3][0][:120] if rec else None,))
(ok if [r[0] for r in rows] == ["class=act", "class=act", "class=cx", "class=cx", "class=cx"] else bad)(
    "S389: folded, only the active alerts show; the whole history waits behind the fold (%s)" % [r[0] for r in rows])
(ok if (ctx.eval("__els['altog'].textContent") or "") == "3 entries - click for all" else bad)(
    "and the fold says what it hides (%r)" % ctx.eval("__els['altog'].textContent"))
# a node with mail: its five-minute sent / failed, failed in the warn colour;
# a window the daemon has not got yet is a dash
rows, summ, hid, e, body = alerts_sec(al, {"built": True, "ready": True, "sent": 40, "win_sent": 2, "failed": 9, "win_failed": 1,
                                           "dropped": 0, "win_dropped": 0, "queued": 0, "last_error": "535 bad credentials"})
(ok if not e and re.search(r'<span title="the last refusal: 535 bad credentials" style="color:var\(--warn\)">mail sent / failed \(5 min\): 2 / 1</span>', summ) else bad)(
    "S352b: with a mailer, 'mail sent / failed (5 min): 2 / 1' from the windows, warn, the last refusal in the hover (%s)" % (e or summ))
rows, summ, hid, e, body = alerts_sec(al, {"built": True, "ready": True, "sent": 40, "win_sent": None, "failed": 9, "win_failed": None})
(ok if "mail sent / failed (5 min): - / -" in summ else bad)("S352b: no window yet: '- / -', never a total (%s)" % txt(summ))
rows, summ, hid, e, body = alerts_sec({"mailer": "none", "active": [], "recent": []})
(ok if not e and summ == "active: none" and "nothing raised since the node started" in body
    and ctx.eval("__els['altog'].textContent") == "nothing yet" else bad)(
    "S352b: nothing raised: 'active: none', the table says so, the fold 'nothing yet' (%s)" % (e or summ))
rows, summ, hid, e, body = alerts_sec(None)
(ok if not e and hid is True and ctx.eval("__els['alwrap'].hidden") is True else bad)(
    "S352b: a daemon without alerts: no alerts section (%s)" % (e or hid))
# an info entry (a clean start) is routine: the second ink, not the warn colour
rows, summ, hid, e, body = alerts_sec({"mailer": "none", "active": [], "recent": [{"ts_ms": T1, "level": "info", "key": "node.start",
                                       "event": "raised", "text": "started (perfcached 0.6.1)", "mail": "below level"}]})
(ok if not e and len(rows) == 2 and 'color:var(--ink2)">info</span>' in rows[1][1][1][1] and "var(--warn)" not in body else bad)(
    "S377: an info entry in the ring reads 'info' in the second ink (%s)" % (e or (rows[1][1][1][1] if len(rows) > 1 else body[:100])))
# nothing active, one entry in the ring: the folded table says "no active alerts" and
# the entry waits behind the fold
(ok if not e and [r[0] for r in rows] == ["class=none", "class=cx"] and "no active alerts" in body
    and ctx.eval("__els['altog'].textContent") == "one entry - click to show" else bad)(
    "S389: 'active: none' - folded, the table says 'no active alerts'; the one entry is behind the fold (%s)"
    % (([r[0] for r in rows], ctx.eval("__els['altog'].textContent")),))
# the relay figures - in / out of the daemon's windows, lost in the
# warn colour - where relays pass
rows, summ, hid, e, body = alerts_sec(dict(al, fleet_mailer=1, mailer="node 1"),
                                      {"built": True, "ready": False, "sent": 0, "win_sent": 0, "failed": 0, "win_failed": 0,
                                       "relayed_in": 0, "win_relayed_in": 0, "relayed_out": 7, "win_relayed_out": 3,
                                       "relay_dropped": 1, "win_relay_dropped": 1})
(ok if not e and re.search(r'style="color:var\(--warn\)">relayed in / out \(5 min\): 0 / 3 · 1 lost</span>', summ) else bad)(
    "S352c: a node relaying: 'relayed in / out (5 min): 0 / 3 - 1 lost', from the windows (%s)" % (e or txt(summ)))
rows, summ, hid, e, body = alerts_sec(dict(al, fleet_mailer=0, mailer="none"),
                                      {"built": True, "ready": False, "relayed_in": 0, "win_relayed_in": 0, "relayed_out": 0,
                                       "win_relayed_out": 0, "relay_dropped": 0, "win_relay_dropped": 0})
(ok if not e and "relayed" not in summ else bad)("S352c: nothing relayed and no mailer in the fleet: no relay figures")
ctx.execute("Date.now=__dnow;")
# the daemon's own: its start is raised once it is ready, and with no [mail]
# the ring says so
live_al = None
for _i in range(50):
    live_al = json.loads(urllib.request.urlopen("http://127.0.0.1:17805/stats", timeout=10).read()).get("alerts")
    if live_al and live_al.get("recent"):
        break
    _t.sleep(0.1)
rows, summ, hid, e, body = alerts_sec(live_al)
lr = [tuple(txt(c[1]) for c in r[1]) for r in rows]
# a clean start is info, under the default mail level - kept as "below level"
(ok if not e and any(len(r) == 5 and r[1] == "info" and r[2] == "raised" and r[3].startswith("started (perfcached") and r[4] == "below level" for r in lr) else bad)(
    "S352b, S377: the live /stats alerts render: the node's start, info, raised, 'below level' (%s)" % (e or lr[:3]))

# with process.cpus the cpu card is a share of those CPUs, the one-core figure beside it
# and the threads in the hover; a daemon without process.cpus keeps the one-core card
def cpu_card(st, cpu_ms_step, gap):
    a = json.loads(json.dumps(st)); b = json.loads(json.dumps(st))
    b["process"]["cpu_user_ms"] = a["process"]["cpu_user_ms"] + cpu_ms_step
    ctx.execute("__e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(a))
    ctx.execute("__now+=%d;" % int(gap * 1000))    # the harness's clock (Date.now is stubbed above)
    ctx.execute("__e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(b))
    mh = ctx.eval("__els['metrics']?__els['metrics'].innerHTML:''") or ""
    mm = re.search(r'<div class=metric title="([^"]*)"><div class=k>daemon cpu</div><div class=v>(.*?)</div><div class=s>(.*?)</div>', mh, re.S)
    mo = re.search(r'<div class=metric(?: title="[^"]*")?><div class=k>daemon cpu</div><div class=v>(.*?)</div><div class=s>(.*?)</div>', mh, re.S)
    return mm, mo, ctx.eval("__e")
c4 = json.loads(stats); c4["process"]["cpus"] = 4; c4["process"]["threads"] = 16
mm, mo, e = cpu_card(c4, 1000, 1.0)            # ~1000 ms of CPU in ~1 s: ~100% of one core
if mm and not e:
    val = float(mm.group(2).rstrip("%")); sub = txt(mm.group(3))
    one = re.search(r"(\d+)% of one core", sub)
    (ok if "of 4 CPUs" in sub and one and abs(val - int(one.group(1)) / 4.0) <= 3 else bad)(
        "S381: with 4 CPUs the card is a share of them (%s%%), the one-core figure beside it (%s)" % (val, sub))
    (ok if "16 threads" in mm.group(1) and "threads" not in sub else bad)(
        "S381: the threads are in the hover, not in the line that reads as a unit (%r / %r)" % (mm.group(1), sub))
else:
    bad("S381: no daemon cpu card with a title (%s)" % (e or "no match"))
th = ctx.eval("__els['trend']?__els['trend'].innerHTML:''") or ""
ctx.execute("try{ trend(); }catch(e){}")
th = ctx.eval("__els['trend']?__els['trend'].innerHTML:''") or th
(ok if "daemon cpu · % of 4 CPUs" in th or "daemon cpu \\u00b7 % of 4 CPUs" in th else bad)(
    "S381: the cpu chart says its unit (%s)" % (re.search(r"daemon cpu[^<]*", th).group(0) if re.search(r"daemon cpu[^<]*", th) else "no heading"))
old = json.loads(stats); old["process"].pop("cpus", None); old["process"]["threads"] = 16
mm, mo, e = cpu_card(old, 500, 0.5)
(ok if mo and not e and "16 threads" in txt(mo.group(2)) else bad)(
    "S381: a daemon without process.cpus keeps 0.6.0's card (%s)" % (e or (txt(mo.group(2)) if mo else "no match")))
# the hit-rate bar must not move with its caption: every caption the cell can say fits
# the width the stylesheet keeps for it (".hit .hl{min-width:Nch")
hm = re.search(r"\.hit \.hl\{min-width:(\d+)ch", page)
hw = int(hm.group(1)) if hm else 0
cs = json.loads(stats)
base = [c for c in cs.get("collections", []) if c.get("name") == "0"]
if base:
    rows = []
    for nm, (h, m, wh, wm) in (("cap_full", (100, 0, 100, 0)), ("cap_quiet", (5, 5, 0, 0)),
                               ("cap_never", (0, 0, 0, 0)), ("cap_low", (1, 999, 1, 999))):
        x = json.loads(json.dumps(base[0])); x["name"] = nm; x.pop("upstream", None); x.pop("fleet", None)
        x["hits_client"], x["misses_client"], x["win_hits_client"], x["win_misses_client"] = h, m, wh, wm
        rows.append(x)
    cs["collections"] = rows
    ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(cs))
    ch7 = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
    caps = re.findall(r'<div class=hit><div class="?track[^>]*>.*?</div><span class=hv><span class=[^>]*>[^<]*</span><span class=hl>([^<]*)</span>', ch7)
    (ok if hw and len(caps) == 4 and all(len(c) <= hw for c in caps) and "5 min 100.0%" in caps and "never read" in caps else bad)(
        "0.6.1: every hit-rate caption fits the %dch kept for it, so every bar starts in one place (%s)" % (
            hw, [(c, len(c)) for c in caps] or ctx.eval("__e")))
else:
    bad("0.6.1: no collection 0 in the live /stats to build the caption rows from")

# lb / f-o beside the autoscale chip; a link per upstream: active raised (act), standby
# dashed (sby), broken blinking (bad), master grey (mst), amber as the fallback (emg)
def up_variant(ups, mode="balance", **kw):
    st = json.loads(stats)
    c0 = [c for c in st.get("collections", []) if c.get("name") == "0"]
    if not c0:
        return None, None, "no collection 0"
    u = {"host": "192.0.2.13", "port": 6379, "tracking": True, "fetches": 10, "absent": 0, "fill_string": 10,
         "shadow_hits": 5, "negative_hits": 0, "shadow_entries": 10, "errors": 0, "timeouts": 0,
         "win_fetches": 10, "win_absent": 0, "win_fill_string": 10, "win_shadow_hits": 5, "win_negative_hits": 0,
         "win_errors": 0, "win_timeouts": 0, "win_fetch_n": 10, "win_fetch_us_sum": 4000,
         "role_required": "replica", "master_fallback": False, "mode": mode, "upstreams": ups}
    u.update(kw)
    c0[0]["upstream"] = u
    st["collections"] = c0
    ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    h = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
    return h, re.findall(r"<tr class=up>.*?</tr>", h), ctx.eval("__e")
def lnk(addr, state="serving", role="replica", why="", fetches=5, **kw):
    d = {"addr": addr, "role": role, "state": state, "why": why, "connections_up": 1, "tracking": True,
         "fetches": fetches, "win_fetches": fetches, "errors": 0, "win_errors": 0, "fetch_n": fetches,
         "win_fetch_n": fetches, "fetch_us_sum": 400 * fetches, "win_fetch_us_sum": 400 * fetches, "lag_ms": 1000,
         "shadow_entries": 3, "flushes": 0, "primary": False, "active": False, "perfcached": False}
    d.update(kw)
    return d
def cls_of(row):
    m = re.search(r'<span class="(upl[^"]*)"', row)
    return m.group(1) if m else None
A, B, Mm = "192.0.2.13:6379", "192.0.2.14:6379", "192.0.2.12:6379"
h, rows, e = up_variant([lnk(A, fetches=52), lnk(B, fetches=48), lnk(Mm, "not used", "master", "a master", 0)])
(ok if not e and '<span class="as" title="load balance' in h and ">lb</span>" in h and len(rows) == 4
    and [cls_of(r) for r in rows[1:]] == ["upl", "upl", "upl mst"] and "the master: not read (replicas only)" in rows[3]
    and re.search(r'<span class=ic><svg viewBox="0 0 12 12"[^>]*><circle [^>]*/><path [^>]*/></svg></span>', rows[3])
    and "52%" in rows[1] and "class=sh" in rows[1] else bad)(
    "S382: balance - 'lb' beside the autoscale chip, a link a replica with its 5 min share, the listed master grey: not read (%s)" % (
        e or [cls_of(r) for r in rows[1:]]))
(ok if len(rows) == 4 and 'title="192.0.2.12:6379 \u00b7 master \u00b7 not read (replicas only)"' in rows[3] and "not used" not in rows[3] else bad)(
    "the listed master's tooltip says it is not read, not that it is not used")
h, rows, e = up_variant([lnk(A, "not used", why="unreachable", fetches=0), lnk(B, fetches=40)])
(ok if len(rows) > 1 and "not used (unreachable)" in rows[1] else bad)(
    "a link not used for a real reason keeps its tooltip")
(ok if not e and [cls_of(r) for r in rows[1:]] == ["upl bad", "upl"] and "unreachable" in rows[1] else bad)(
    "S382: a broken link blinks (bad: the node cards' alarm), with why (%s)" % (e or [cls_of(r) for r in rows[1:]]))
h, rows, e = up_variant([lnk(A, primary=True, active=True), lnk(B, fetches=0)], "failover", preempt=True, preempt_hold_s=30)
(ok if not e and '<span class="as fo"' in h and ">f/o</span>" in h and [cls_of(r) for r in rows[1:]] == ["upl act", "upl sby"]
    and "<span class=bd>active</span><span class=tg>primary</span>" in rows[1] and "standby" in rows[2]
    and "failover - preempt on · 30 s" in rows[0] else bad)(
    "S382: failover - 'f/o', the active primary raised (act, active + primary), the standby dashed, 'preempt on - 30 s' (%s)" % (
        e or [cls_of(r) for r in rows[1:]]))
h, rows, e = up_variant([lnk(A, "not used", why="unreachable", primary=True, fetches=0), lnk(B, active=True)], "failover", preempt=False)
(ok if not e and [cls_of(r) for r in rows[1:]] == ["upl bad", "upl act"] and "<span class=tg>primary</span>" in rows[1]
    and "preempt off" in rows[0] else bad)(
    "S382: failed over - the primary blinks (still tagged primary), the standby raised as active (%s)" % (e or [cls_of(r) for r in rows[1:]]))
h, rows, e = up_variant([lnk(A, "not used", why="unreachable", primary=True, fetches=0), lnk(B, "not used", why="unreachable", fetches=0),
                         lnk(Mm, "master fallback", "master", active=True)], "failover", master_fallback=True)
(ok if not e and [cls_of(r) for r in rows[1:]] == ["upl bad", "upl bad", "upl emg"] and "active · master fallback" in rows[3]
    and "emergency: reading from the master" in rows[0] else bad)(
    "S382: the master serving as the fallback - amber (emg), 'emergency: reading from the master' on the line (%s)" % (
        e or [cls_of(r) for r in rows[1:]]))
h, rows, e = up_variant([lnk(A, "not used", "", "a perfcached: daisy-chaining off", 0)], role_required="any")
(ok if not e and len(rows) == 1 and '<span class="upl bad"><b>not used</b> a perfcached: daisy-chaining off' in rows[0] else bad)(
    "S384: one upstream refused as a perfcached - the line blinks its reason (%s)" % (e or (rows[0][:200] if rows else "no line")))
h, rows, e = up_variant([lnk(A, role="", perfcached=True), lnk(B)], role_required="any")
(ok if not e and '<span class="tg ch">chained · one hop</span>' in rows[1] else bad)(
    "S384: an allowed perfcached upstream is tagged as a daisy-chain hop (%s)" % (e or rows[1][:200] if len(rows) > 1 else "no row"))
h, rows, e = up_variant([lnk(A)], role_required="any", chained_reads=9, win_chained_reads=7)
(ok if not e and "read through by another perfcached: 7 in 5 min" in rows[0] else bad)(
    "S384: a node read through by another perfcached says so on its line, the 5 min figure (%s)" % (e or rows[0][-260:] if rows else "no line"))
(ok if page.count("--emb:") == 2 and "tr.up .upl.bad{color:var(--bad);animation:alarm .7s steps(1,end) infinite}" in page
    and "tr.up .upl.bad{animation:none;" in page else bad)(
    "S382: the raised look has a light and a dark shade (--emb twice); a broken link blinks with the cards' alarm, steady under reduced motion")

# the io card: what runs and how, a fallback or a missing ring in amber with the reason in
# the hover, and the busiest worker's 5-minute share, amber at the epoll-busy threshold
def io_card(st):
    ctx.execute("__e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    mh = ctx.eval("__els['metrics']?__els['metrics'].innerHTML:''") or ""
    mm = re.search(r'<div class=metric id=iometric title="([^"]*)"><div class=k>io</div><div class=v style="([^"]*)">(.*?)</div>'
                   r'<div class=s>(.*?)</div>(?:<div class=s( style="[^"]*")?>(.*?)</div>)?</div>', mh, re.S)
    return (mm.groups() if mm else None), ("iometric" in mh), ctx.eval("__e")
def io_st(active, configured, wu=2, busy=(None, None), fallback="", usable=None, bp=0):
    st = json.loads(stats)
    io = st.setdefault("io", {})
    io["backend"] = {"configured": configured, "active": active, "buffers": "buffer ring" if active == "io_uring" else "none",
                     "workers_uring": wu, "fallback": fallback, "counts_iowait": False}
    io["busy_poll"] = {"us": bp, "prefer": False, "workers": 2 if bp else 0, "refused": ""}
    io["uring_usable"] = usable
    io["workers"] = [{"busy_pct_1m": b, "busy_pct_5m": b} for b in busy]
    st.setdefault("alerts", {}).setdefault("host", {}).setdefault("thresholds", {})["epoll_busy_pct"] = 80
    return st
live = json.loads(stats)
g, has, e = io_card(live)
lb = (live.get("io") or {}).get("backend") or {}
lw = (live.get("io") or {}).get("workers")
(ok if g and not e and txt(g[2]) == (lb.get("active") if lb.get("active") == lb.get("configured") else "epoll (fallback)")
    and isinstance(lw, list) and len(lw) == lb.get("workers", len(lw)) else bad)(
    "S378: the live daemon's io card says what runs - %s (%s); /stats io.workers has a row per worker (%s)" % (
        g and txt(g[2]), g and txt(g[3]), lw))
g, has, e = io_card(io_st("io_uring", "io_uring", busy=(12, 30)))
(ok if g and not e and txt(g[2]) == "io_uring" and "color" not in g[1] and txt(g[3]) == "buffer ring · 2 of 2 workers"
    and txt(g[5] or "") == "busiest worker 30% busy (5 min)" and not g[4] else bad)(
    "S378: io_uring on every worker: plain, 'buffer ring - 2 of 2 workers'; S379: the busiest worker's 5 min share (%s)" % (g,))
g, has, e = io_card(io_st("io_uring", "io_uring", wu=1))
(ok if g and not e and "var(--warn)" in g[1] and txt(g[3]).endswith("1 of 2 workers") and "refused to 1 of 2 workers" in g[0] else bad)(
    "S378: a ring one worker lacks: amber, '1 of 2 workers', the hover says the rest run epoll (%s)" % (g,))
g, has, e = io_card(io_st("epoll", "epoll", wu=0, usable=True))
(ok if g and not e and txt(g[2]) == "epoll" and "color" not in g[1] and txt(g[3]) == "io = epoll · io_uring available" else bad)(
    "S379: io = epoll where io_uring would run: 'io = epoll - io_uring available', not amber (%s)" % (g,))
g, has, e = io_card(io_st("epoll", "epoll", wu=0, usable=False))
(ok if g and not e and txt(g[3]) == "io = epoll" else bad)("S379: io = epoll where it would not: no 'available' (%s)" % (g,))
why = "io_uring_setup: Operation not permitted - kernel.io_uring_disabled is 2 here, or a container's seccomp filter refuses it"
g, has, e = io_card(io_st("epoll", "io_uring", wu=0, fallback=why))
(ok if g and not e and txt(g[2]) == "epoll (fallback)" and "var(--warn)" in g[1] and "io_uring_disabled is 2" in txt(g[3])
    and g[0].startswith("io = io_uring, refused here: io_uring_setup") else bad)(
    "S378: a fallback: 'epoll (fallback)' in amber, the reason under it and in the hover (%s)" % (g,))
g, has, e = io_card(io_st("epoll", "epoll", wu=0, busy=(85, 20)))
(ok if g and not e and txt(g[5] or "") == "busiest worker 85% busy (5 min)" and g[4] and "var(--warn)" in g[4] else bad)(
    "S379: on epoll at the alert's threshold (80): the busy line in amber (%s)" % (g,))
g, has, e = io_card(io_st("io_uring", "io_uring", busy=(85, 20)))
(ok if g and not e and not g[4] else bad)("S379: the same share on io_uring is not amber - the alert is epoll's (%s)" % (g,))
g, has, e = io_card(io_st("io_uring", "io_uring", bp=50))
(ok if g and not e and txt(g[3]).endswith("· busy poll 50 μs") else bad)("S378: busy poll on: 'busy poll 50 μs' - the micro sign, as the page writes microseconds (%s)" % (g,))
old = json.loads(stats); old.pop("io", None)
g, has, e = io_card(old)
(ok if not has and not e else bad)("S378: a daemon without io: no card (%s)" % (e or has))
# the collections table for a read-through collection: 1. "now" is the last 30 s of the
# page's own polls - one miss at t=3 s, nothing since, still 0.0% at t=9 s
cbase = (json.loads(stats).get("collections") or [{}])[0]
ctx.execute("var __n30=5000000; var __d30=Date.now; Date.now=function(){return __n30;};")
def rate_cell(st, name):
    ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(st))
    h = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
    r = re.search(r"<tr(?: class=grp)?><td><span class=nm>" + re.escape(name) + r"</span>.*?</tr>", h)
    c = re.search(r"<div class=hit>.*?<span class=hv><span class=[^>]*>([^<]*)</span>", r.group(0)) if r else None
    return (c.group(1) if c else None), ctx.eval("__e"), (r.group(0) if r else "")
q = json.loads(stats); q["since"] = {"reset_at": 30303, "s": 100, "win_s": 300}
qc = json.loads(json.dumps(cbase)); qc["name"] = "quiet"; qc.pop("fleet", None); qc.pop("upstream", None)
seq = []
for t, h, m in ((0, 0, 0), (3000, 0, 1), (6000, 0, 1), (9000, 0, 1)):
    ctx.execute("__n30=%d;" % (5000000 + t))
    qc["hits_client"] = qc["hits"] = h; qc["misses_client"] = qc["misses"] = m
    q["collections"] = [qc]
    seq.append(rate_cell(q, "quiet"))
(ok if seq[1][0] == "0.0%" and seq[3][0] == "0.0%" and not seq[3][1] else bad)(
    "a quiet collection keeps its 30 s rate: one miss at 3 s, nothing since, still 0.0%% at 9 s - not 'no reads' (%s)" % ([x[0] for x in seq],))
ctx.execute("__n30=%d;" % (5000000 + 45000))
quiet45 = rate_cell(q, "quiet")
(ok if quiet45[0] == "no reads" else bad)(
    "and 30 s with nothing read is 'no reads' (%s)" % (quiet45[0],))
(ok if "hit rate <span class=s>(30 s)</span>" in page and "hit rate <span class=s>(now)</span>" not in page else bad)(
    "the column says what it is: hit rate (30 s)")
ctx.execute("Date.now=__d30;")
# 2. the entries cell: records and copies (0.7.5.5), how many are copies on their own line; 3. a .nofall
# companion is named on its parent's read-through line, not a row (unless orphaned)
rq = json.loads(stats); rq["since"] = {"reset_at": 40404, "s": 100, "win_s": 300}
pc_ = json.loads(json.dumps(cbase)); pc_["name"] = "rt"; pc_["entries"] = 58; pc_.pop("fleet", None)
pc_["upstream"] = {"host": "10.9.9.13", "port": 6379, "tracking": True, "fetches": 5, "absent": 1, "fill_string": 4,
                   "shadow_hits": 3, "negative_hits": 1, "shadow_entries": 48, "errors": 0, "timeouts": 0,
                   "win_fetches": 5, "win_absent": 1, "win_fill_string": 4, "win_shadow_hits": 3, "win_negative_hits": 1}
nf_ = json.loads(json.dumps(cbase)); nf_["name"] = "rt.nofall"; nf_["entries"] = 1726; nf_.pop("fleet", None); nf_.pop("upstream", None)
lone = json.loads(json.dumps(cbase)); lone["name"] = "plain.nofall"; lone["entries"] = 5; lone.pop("fleet", None); lone.pop("upstream", None)
rq["collections"] = [pc_, nf_, lone]
ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __els['metrics']&&(__els['metrics'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(rq))
e9 = ctx.eval("__e"); h9 = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
r9 = re.search(r"<tr(?: class=grp)?><td><span class=nm>rt</span>.*?</tr>", h9)
r9 = r9.group(0) if r9 else ""
ec = re.search(r"<td class=n title=\"([^\"]*)\">(58)<span class=cpl[^>]*>(of them 48 Redis copies here)</span></td>", r9)
(ok if not e9 and ec and "of them 48 fetched from the upstream on this node" in ec.group(1) else bad)(
    "entries: 58 (10 records + 48 copies, counted together since 0.7.5.5), 'of them 48 Redis copies here' below, the hover says so (%s; %s)"
    % (e9 or "clean", ec.groups()[1:] if ec else r9[:400]))
(ok if "<span class=nm>rt.nofall</span>" not in h9 and "<b>1726</b> keys written here, never read from the upstream again" in h9 else bad)(
    "rt.nofall is no row of its own: its 1,726 markers are on rt's read-through line")
(ok if "<span class=nm>plain.nofall</span>" in h9 else bad)("a .nofall with no read-through parent is still a row")
m9 = ctx.eval("__els['metrics']?__els['metrics'].innerHTML:''") or ""
em = re.search(r"<div class=k>entries</div><div class=v>([^<]*)</div><div class=s>across ([0-9]+) collection", m9)
(ok if em and em.groups() == ("63", "2") else bad)(
    "the entries card: rt's 58 (copies included) + plain.nofall's 5 = 63 across 2 collections - the companion is not one (%s)" % (em.groups() if em else None,))
# a write-through collection's line says where the writes go
# and the last 5 min of them; the master's link row says "writes".
wq = json.loads(stats); wq["since"] = {"reset_at": 50505, "s": 100, "win_s": 300}
wc = json.loads(json.dumps(cbase)); wc["name"] = "wtc"; wc.pop("fleet", None)
wc["upstream"] = {"host": "10.9.9.1", "port": 6379, "tracking": True, "role_required": "replica",
    "writes": "through", "shadow_entries": 0, "win_fetches": 0,
    "upstreams": [{"addr": "10.9.9.1:6379", "role": "replica", "state": "serving", "why": "", "tracking": True,
                   "win_fetches": 3, "win_fetch_n": 3, "win_fetch_us_sum": 900},
                  {"addr": "10.9.9.3:6379", "role": "master", "state": "not used", "why": "a master", "tracking": False}],
    "write_through": {"target": "10.9.9.3:6379", "state": "ok", "json": "yes", "unknown": "pass",
                      "win_forwarded": 12, "win_n": 12, "win_us_sum": 4800, "win_failed": 0,
                      "win_passed_writes": 2, "win_passed_reads": 1, "win_pass_refused": 0}}
wq["collections"] = [wc]
ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(wq))
ew = ctx.eval("__e"); hw = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
(ok if not ew and "<b>write-through</b> → 10.9.9.3:6379" in hw and "5 min: <b>12</b> forwarded, avg 400 μs" in hw
    and "passed through: 2 writes, 1 reads" in hw else bad)(
    "S385: the line says write-through -> the master, 12 forwarded in 5 min, avg 400 us, 2+1 passed (%s)" % (ew or "clean"))
mr = re.search(r'<span class="upl"[^>]*><span class=ic><svg [^>]*>.*?</svg></span><b>10\.9\.9\.3:6379</b><span class=bd>writes</span>', hw)
(ok if mr and "the master: writes go here, reads never" in hw and "the master: not read" not in hw else bad)(
    "S385: the master's row is the write target, not 'not read' (%s)" % (bool(mr),))
(ok if 'title="10.9.9.3:6379 \u00b7 master \u00b7 writes go here, not read (replicas only)"' in hw and "not used (a master)" not in hw else bad)(
    "the write target's tooltip says writes go here, not that it is not used")
# with upstream_master_fallback the write target may be read
# while no replica serves - its row says so, not "reads never"
wc["upstream"]["upstreams"][1].update({"state": "master fallback", "why": ""})
ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(wq))
hwf = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
(ok if "the master: writes go here, reads only as the fallback" in hwf and "reads never" not in hwf else bad)(
    "S484: a write target usable as the master fallback reads 'reads only as the fallback'")
wc["upstream"]["upstreams"][1].update({"state": "not used", "why": "a master"})
wc["upstream"]["write_through"].update({"target": None, "state": "no master", "json": "no"})
ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(wq))
hw2 = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
(ok if "no master (no master) - writes refused" in hw2 and "var(--bad)" in hw2 else bad)(
    "S385: no target - 'no master ... writes refused', in red")
(ok if "the master has no RedisJSON - JSON writes refused" in hw2 else bad)("S385: no RedisJSON - said on the line")
# the writes block - by outcome, by command (5 min), the last errors
wc["upstream"]["write_through"].update({"target": "10.9.9.3:6379", "state": "ok", "json": "yes",
    "win_applied": 10, "win_not_applied": 2, "win_redis_errors": 3, "win_failed": 0, "win_refused": 1,
    "win_read_back_values": 9, "win_read_back_gone": 1, "win_read_back_released": 0, "win_max_us": 2500, "queued": 0,
    "by_command": [
        {"name": "json.set", "passed": False, "win_applied": 1, "win_not_applied": 0, "win_redis_errors": 3, "win_failed": 0, "win_n": 4, "win_us_sum": 2000},
        {"name": "set", "passed": False, "win_applied": 9, "win_not_applied": 2, "win_redis_errors": 0, "win_failed": 0, "win_n": 11, "win_us_sum": 5500},
        {"name": "hset", "passed": False, "win_applied": 0, "win_not_applied": 0, "win_redis_errors": 0, "win_failed": 0, "win_n": 0, "win_us_sum": 0}],
    "last_errors": [{"at": 1, "age_s": 65, "kind": "redis", "command": "json.set", "key": "u1_device_info",
                     "message": "ERR new objects must be created at the root"},
                    {"at": 1, "age_s": 200, "kind": "refused", "command": "cmd:add", "key": "",
                     "message": "upstream_writes = through does not forward this verb"}]})
ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(wq))
ew3 = ctx.eval("__e"); hw3 = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
(ok if not ew3 and "to the master, 5 min: <b>10</b> applied" in hw3 and "2 not applied" in hw3
    and "3 Redis errors</span>" in hw3 and "1 refused here" in hw3 and "slowest 2.5 ms" in hw3 else bad)(
    "0.6.2: the writes line - 10 applied, 2 not, 3 Redis errors, 1 refused, slowest 2.5 ms (%s)" % (ew3 or "clean"))
# the writer thread's busy share of five minutes - plain below 75%, amber from it, absent
# while there is no window yet
wc["upstream"]["write_through"]["writer_busy_pct"] = 12.5
ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(wq))
hb1 = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
wc["upstream"]["write_through"]["writer_busy_pct"] = 81
ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(wq))
hb2 = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
(ok if "writer busy <b>12.5%</b>" in hb1 and 'writer busy <span style="color:var(--warn)">81%</span>' in hb2
    and "writer busy" not in hw3 else bad)(
    "S403: the writes line names the writer's busy share - 12.5% plain, 81% amber, none without a window")
del wc["upstream"]["write_through"]["writer_busy_pct"]
i1, i2 = hw3.find("<b>set</b>"), hw3.find("<b>json.set</b>")
(ok if 0 <= i1 < i2 and "<b>hset</b>" not in hw3 and "500 μs" in hw3 else bad)(
    "0.6.2: by command - busiest first (set 11, json.set 4), a command idle for 5 min left out, set's avg 500 us")
(ok if "1m 5s ago · Redis error · <b>json.set</b> u1_device_info — ERR new objects must be created at the root" in hw3
    and "refused here · <b>cmd:add</b>" in hw3 else bad)("0.6.2: the last errors - when, what, the key and Redis's own words")
# the collection's rows are one group and each tag names it, so the replicas and the
# writes do not read as the whole node's
(ok if re.search(r"<tr class=grp><td><span class=nm>wtc</span>", hw3) and "<span class=uk>wtc · read/write-through</span>" in hw3
    and "<span class=uk>wtc · writes</span>to the master" in hw3 else bad)(
    "0.6.2: a write-through collection's row starts a group, and its read/write-through and writes rows name it")
for r in wc["upstream"]["write_through"]["by_command"]:
    r.update({"win_applied": 0, "win_not_applied": 0, "win_redis_errors": 0, "win_failed": 0})
wc["upstream"]["write_through"]["last_errors"] = []
ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(wq))
hw4 = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
(ok if "no writes in 5 min" in hw4 and "the last errors" not in hw4 else bad)("0.6.2: quiet - 'no writes in 5 min', no error list")
# a node that does not follow other clients' changes in Redis says so, in the colour of trouble
wc["upstream"]["write_through"]["bcast"] = "refused"
ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(wq))
hw5 = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
(ok if "not followed (broadcast tracking refused)" in hw5 and 'color:var(--bad)' in hw5 else bad)(
    "AR1: broadcast tracking refused - the writes row says other clients' changes are not followed")
wc["upstream"]["write_through"]["bcast"] = "on"
# the keys the fleet owned before write-through, and an upfill running
wc["upstream"]["write_through"]["fleet_owned"] = 7
wc["upstream"]["write_through"]["upfill"] = {"state": "running", "started": 1, "finished": 0, "found": 9,
                                             "written": 3, "redis_had": 1, "skipped": 0, "gone": 0, "errors": 0}
ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(wq))
hw6 = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
(ok if "7 keys the fleet owned before write-through" in hw6 and "upfill: 4 of 9 done" in hw6 else bad)(
    "AR4: the writes row counts the fleet's own keys and the running upfill")
wc["upstream"]["write_through"]["fleet_owned"] = 0
wc["upstream"]["write_through"]["upfill"]["state"] = "done"
# the RESP DB index each collection answers on: the live daemon's one row is db 0;
# a runtime map is starred, and under the tool it carries its unmap and every row a map
rl = json.loads(stats)
(ok if rl.get("resp", {}).get("map") == [{"index": 0, "col": "0", "source": "open", "exists": True}]
    and rl["resp"].get("map_overrides") == 0 else bad)(
    "S432: the live /stats resp.map is db 0 -> '0' (open), nothing overridden (%s)" % (rl.get("resp", {}).get("map"),))
rl["resp"]["map"] = [{"index": 0, "col": "0", "source": "open", "exists": True},
                     {"index": 3, "col": "0", "source": "runtime", "exists": True}]
ctx.execute("__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(rl))
e5 = ctx.eval("__e"); hm = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
(ok if not e5 and ">db 0</span>" in hm and ">db 3*</span>" in hm and 'data-op="unmap"' not in hm and 'data-op="map"' not in hm else bad)(
    "S432: collection 0's row shows db 0 and db 3* (runtime); the daemon's own page offers no map/unmap (%s)" % (e5 or "clean"))
ctx.execute("TOOL={tool:'perfcached-dashboard',node:1,enabled:false,actions:true,nodes:[]}; __els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); }catch(e){ __e=String(e); }" % json.dumps(rl))
e6 = ctx.eval("__e"); ht = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
(ok if not e6 and 'data-op="unmap" data-col="3"' in ht and 'data-op="unmap" data-col="0"' not in ht and 'data-op="map" data-col="0"' in ht else bad)(
    "S432: under the tool the runtime map carries its unmap (db 3, not db 0) and the row a map (%s)" % (e6 or "clean"))
ctx.execute("TOOL=null;")
# T394: a collection may be called constructor, toString, __proto__ ... (colname.h allows them): the
# page's maps keyed by collection name must not reach Object's prototype.  Twice, so the second
# pass differences against the first's per-collection sample
PROTO = ("constructor", "toString", "__proto__", "hasOwnProperty", "valueOf")
pn = json.loads(stats)
for nm in PROTO:
    c = json.loads(json.dumps(pn["collections"][0])); c["name"] = nm; pn["collections"].append(c)
for tool in (False, True):
    ctx.execute(("TOOL={tool:'perfcached-dashboard',node:1,enabled:false,actions:true,nodes:[]};" if tool else "TOOL=null;")
                + "__els['cols']&&(__els['cols'].innerHTML=''); __e=null; try{ drawStats(%s); drawStats(%s); }"
                "catch(e){ __e=(e&&e.name?e.name+': ':'')+(e&&e.message?e.message:String(e)); }" % (json.dumps(pn), json.dumps(pn)))
    e7 = ctx.eval("__e"); h7 = ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or ""
    drawn = [nm for nm in PROTO if ("<span class=nm>%s</span>" % nm) in h7]
    (ok if not e7 and len(drawn) == len(PROTO) and "native code" not in h7 else bad)(
        "T394 %s: collections named %s render as rows (%s; drawn: %s%s)" % ("under the tool" if tool else "the daemon's page",
        ", ".join(PROTO), e7 or "clean", ", ".join(drawn) or "none", "; a figure reads [native code]" if "native code" in h7 else ""))
ctx.execute("__e=null; try{ drawFleetTab(%s, {}); }catch(e){ __e=(e&&e.name?e.name+': ':'')+(e&&e.message?e.message:String(e)); }" % json.dumps(
    [{"node": 1, "addr": "127.0.0.1", "port": 1, "state": "connected", "version": "x", "install_mode": "local", "staged": [],
      "collections": [{"name": "constructor", "entries": 3, "copies": 1}, {"name": "toString", "entries": 4, "copies": 2}]}]))
e7 = ctx.eval("__e"); f7 = ctx.eval("__els['fleettab']?__els['fleettab'].innerHTML:''") or ""
(ok if not e7 and "NaN" not in f7 and "native code" not in f7 else bad)(
    "T394 the fleet table adds collections called constructor and toString as numbers (%s; %s)" % (e7 or "clean", re.sub(r"<[^>]+>", " ", f7)[-160:]))
ctx.execute("TOOL=null; FLM=null; FLD=null;")
# T395: nf() is the page's "a number" path into innerHTML - what is not a number comes back escaped;
# and the server fields that went in raw (a door's kind, allow-list and port, the relay mode, the
# WAL's fsync and storage, a collection's autoscale) are escaped
v8 = ctx.eval("nf('<i id=pwn>')")
(ok if v8 == "&lt;i id=pwn&gt;" else bad)("T395 nf() of a non-number is escaped text, not markup (%s)" % v8)
X = "<i id=pwn>"
px = json.loads(stats)
for l in px.get("listeners") or []:
    l["kind"] = X; l["allow"] = X; l["port"] = X
if isinstance(px.get("pubsub"), dict):
    px["pubsub"]["relay_mode"] = X
if isinstance(px.get("wal"), dict):
    px["wal"]["fsync"] = X; px["wal"]["fstype"] = X
px["collections"][0]["autoscale"] = X
ctx.execute("__els['plane']&&(__els['plane'].innerHTML=''); __els['cols']&&(__els['cols'].innerHTML=''); __e=null; "
            "try{ drawStats(%s); }catch(e){ __e=(e&&e.name?e.name+': ':'')+(e&&e.message?e.message:String(e)); }" % json.dumps(px))
e8 = ctx.eval("__e")
h8 = (ctx.eval("__els['plane']?__els['plane'].innerHTML:''") or "") + (ctx.eval("__els['cols']?__els['cols'].innerHTML:''") or "")
(ok if not e8 and X not in h8 and h8.count("&lt;i id=pwn&gt;") >= 2 + (1 if px.get("listeners") else 0) else bad)(
    "T395 server fields are escaped: no raw markup, %d escaped copies (%s; %d listener(s), pub/sub %s, wal %s)" % (
    h8.count("&lt;i id=pwn&gt;"), e8 or "clean", len(px.get("listeners") or []),
    "yes" if isinstance(px.get("pubsub"), dict) else "no", "yes" if isinstance(px.get("wal"), dict) else "no"))
# S536: a member requests do not go to (its heartbeats stopped, or a request left unanswered) - amber on
# its card, apart from recovering, with who marks it and how long; named in the header chip; and under
# the tool the fleet table's serving column, the card counting the peers that mark it
ctx.execute("TOOL=null; FLM=null; FLD=null;")
sm = mem(2, "ready"); sm["unavailable_ms"] = 4200; sm["unavailable_why"] = "silent"
h9 = hal([mem(1, "ready", True), sm, mem(3, "ready")])
fh9 = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
c2 = re.search(r'<a href="[^"]*" class="([^"]*)"[^>]*title="node 2 ', fh9)
(ok if not h9[3] and "not answering - marked by this node, 4" in fh9 and c2 and "attn" in c2.group(1).split()
    and "recovering" not in c2.group(1) else bad)(
    "S536 a READY member this node does not ask: an amber card saying 'not answering - marked by this node' "
    "(%s; class %s)" % (h9[3] or "clean", c2.group(1) if c2 else "no card"))
(ok if h9[0] is False and h9[1] and "amber" in h9[1] and "node 2 not answering" in (h9[2] or "") else bad)(
    "S536 and the header chip names it, amber (%s: %s)" % (h9[1], h9[2]))
h9b = hal([mem(1, "ready", True), mem(2, "ready"), mem(3, "ready")])
fh9b = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
(ok if "not answering" not in fh9b and "not answering" not in (h9b[2] or "") else bad)(
    "S536 nobody marked: no 'not answering', no chip (%s)" % (h9b[2],))
fl9 = [{"node": n, "addr": "127.0.0.%d" % n, "port": 1, "state": "connected", "version": "x", "install_mode": "local",
        "staged": "", "collections": [], "node_state": st, "serving": sv, "marked_by": mb, "marked_ms": mm}
       for n, st, sv, mb, mm in ((1, "ready", "yes", 0, 0), (2, "ready", "unavailable", 2, 4000),
                                 (3, "recovering", "recovering", 0, 0))]
ctx.execute("TOOL={tool:'perfcached-dashboard',node:1,enabled:false,actions:true,nodes:[]}; __e=null;"
            "try{ drawFleetTab(%s, {}); drawFleet(%s); }catch(e){ __e=(e&&e.name?e.name+': ':'')+(e&&e.message?e.message:String(e)); }"
            % (json.dumps(fl9), json.dumps([mem(1, "ready", True), mem(2, "ready"), mem(3, "recovering")])))
ft9 = ctx.eval("__els['fleettab']?__els['fleettab'].innerHTML:''") or ""
fc9 = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
(ok if not ctx.eval("__e") and ">serving</th>" in ft9 and "unavailable (2)" in ft9 and ">recovering<" in ft9 else bad)(
    "S536 under the tool: the fleet table's serving column - yes, unavailable (2), recovering (%s; %s)"
    % (ctx.eval("__e") or "clean", re.sub(r"<[^>]+>", " ", ft9)[:200]))
(ok if "not answering - marked by 2 peers, 4" in fc9 else bad)(
    "S536 under the tool: the card counts the peers that mark it (%s)" % re.findall(r"not answering[^<]*", fc9))
ctx.execute("TOOL=null; FLM=null; FLD=null;")
# S537: a member the fleet's verdict finds DEGRADED - its /members state says "degraded": amber on its
# card with the loss named ("degraded - 28% beats lost, 4% answers late"), named in the header chip;
# under the tool the serving column says degraded and the card takes the worst figures the peers give
dm = mem(2, "degraded"); dm["degraded"] = True; dm["beats_lost_pct"] = 28; dm["answers_lost_pct"] = 4
h10 = hal([mem(1, "ready", True), dm, mem(3, "ready")])
fh10 = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
c10 = re.search(r'<a href="[^"]*" class="([^"]*)"[^>]*title="node 2 ', fh10)
(ok if not h10[3] and "degraded - 28% beats lost, 4% answers late" in fh10 and c10 and "attn" in c10.group(1).split() else bad)(
    "S537 a DEGRADED member: an amber card saying 'degraded - 28%% beats lost, 4%% answers late' (%s; class %s; %s)"
    % (h10[3] or "clean", c10.group(1) if c10 else "no card", re.findall(r"degraded[^<]*", fh10)[:3]))
(ok if h10[1] and "amber" in h10[1] and "node 2 degraded" in (h10[2] or "") else bad)(
    "S537 and the header chip names it, amber (%s: %s)" % (h10[1], h10[2]))
sf = mem(1, "degraded", True); sf["degraded"] = True; sf["beats_lost_pct"] = -1; sf["answers_lost_pct"] = -1; sf["loss_reported_pct"] = 31
hal([sf, mem(2, "ready"), mem(3, "ready")])
fs10 = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
(ok if "degraded - 31% beats lost, 0% answers late" in fs10 else bad)(
    "S537 this node itself degraded: the loss its peers report (31%%) on its own card (%s)" % re.findall(r"degraded -[^<]*", fs10))
h10b = hal([mem(1, "ready", True), mem(2, "ready"), mem(3, "ready")])
fh10b = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
(ok if "degraded -" not in fh10b and "degraded" not in (h10b[2] or "") else bad)(
    "S537 no verdict: no 'degraded' anywhere (%s)" % (h10b[2],))
fl10 = [{"node": n, "addr": "127.0.0.%d" % n, "port": 1, "state": "connected", "version": "x", "install_mode": "local",
         "staged": "", "collections": [], "node_state": st, "serving": sv, "marked_by": 0, "marked_ms": 0,
         "degraded_by": db, "beats_lost_pct": bl, "answers_lost_pct": al}
        for n, st, sv, db, bl, al in ((1, "ready", "yes", 0, -1, -1), (2, "ready", "degraded", 2, 33, 7),
                                      (3, "ready", "yes", 0, -1, -1))]
ctx.execute("TOOL={tool:'perfcached-dashboard',node:1,enabled:false,actions:true,nodes:[]}; __e=null;"
            "try{ drawFleetTab(%s, {}); drawFleet(%s); }catch(e){ __e=(e&&e.name?e.name+': ':'')+(e&&e.message?e.message:String(e)); }"
            % (json.dumps(fl10), json.dumps([mem(1, "ready", True), mem(2, "ready"), mem(3, "ready")])))
ft10 = ctx.eval("__els['fleettab']?__els['fleettab'].innerHTML:''") or ""
fc10 = ctx.eval("__els['fleet']?__els['fleet'].innerHTML:''") or ""
(ok if not ctx.eval("__e") and ">degraded<" in ft10 else bad)(
    "S537 under the tool: the fleet table's serving column says degraded (%s; %s)"
    % (ctx.eval("__e") or "clean", re.sub(r"<[^>]+>", " ", ft10)[:200]))
(ok if "degraded - 33% beats lost, 7% answers late" in fc10 else bad)(
    "S537 under the tool: the card takes the peers' worst figures (%s)" % re.findall(r"degraded -[^<]*", fc10))
ctx.execute("TOOL=null; FLM=null; FLD=null;")
print("pagejstest: %d passed, %d failed" % (npass, nfail))
sys.exit(1 if nfail else 0)
PY_EOF
rc=$?
echo "pagejstest: done (rc=$rc)"
exit $rc
