"""mixedfleet.py - mixedfleettest.sh's client: one native-door call per invocation.

  st <port>                  role node master peers_up state
  fill <port> <prefix> <n>   set <prefix>0..n-1 = v-<prefix><i>; prints the count set
  check <port> <prefix> <n>  how many of them read back with their value
  keys <port>                the /stats key paths, one per line (per-node names folded to *)
  keydiff <ref> <new>        the shared key count, then the paths only one side has
  alert <port> <key>         the active alert <key>'s text, "" when none
"""
import json
import os
import re
import socket
import sys

import pcnative

COL = "c"


def conn(port):
    return pcnative.wrap(socket.create_connection(("127.0.0.1", int(port)), timeout=10))


def call(f, method, params=None, rid=[0]):
    rid[0] += 1
    f.write((json.dumps({"jsonrpc": "2.0", "id": rid[0], "method": method,
                         "params": params or {}}) + "\n").encode())
    f.flush()
    while True:
        m = json.loads(f.readline())
        if isinstance(m, dict) and "id" in m:
            return m


def stats(port):
    return call(conn(port), "stats").get("result") or {}


# a dict key that names a node, an address, a number or a peer is folded, so two nodes compare
FOLD = re.compile(r"^(\d+|[0-9a-f]{8,}|\d+\.\d+\.\d+\.\d+(:\d+)?|\[[0-9a-f:]+\](:\d+)?)$")


def paths(v, pre, out):
    if isinstance(v, dict):
        for k, x in v.items():
            k = "*" if FOLD.match(str(k)) else str(k)
            p = pre + "." + k if pre else k
            out.add(p)
            paths(x, p, out)
    elif isinstance(v, list):
        for x in v:
            paths(x, pre + "[]", out)


def main(a):
    if a[0] == "st":
        try:
            r = stats(a[1])
            c = r.get("cluster") or {}
            print(c.get("role"), c.get("node"), c.get("master"), c.get("peers_up"), r.get("state"))
        except Exception:
            print("? ? ? ? ?")
    elif a[0] == "fill":
        f, n = conn(a[1]), 0
        for i in range(int(a[3])):
            k = "%s%d" % (a[2], i)
            if "result" in call(f, "set", {"col": COL, "key": k, "value": "v-" + k}):
                n += 1
        print(n)
    elif a[0] == "check":
        f, n = conn(a[1]), 0
        for i in range(int(a[3])):
            k = "%s%d" % (a[2], i)
            r = call(f, "get", {"col": COL, "key": k}).get("result")
            v = r.get("value") if isinstance(r, dict) else r
            n += v == "v-" + k
        print(n)
    elif a[0] == "keys":
        out = set()
        paths(stats(a[1]), "", out)
        print("\n".join(sorted(out)))
    elif a[0] == "keydiff":
        # keydiff <ref port> <new port>: the shared key count, then "- path"/"+ path" for the
        # differences; a list empty on either side (hot keys, sampled traffic) excuses its entries
        ka, kb = set(), set()
        paths(stats(a[1]), "", ka)
        paths(stats(a[2]), "", kb)

        def excused(x, other):
            i = x.find("[]")
            while i >= 0:
                q = x[:i + 2]
                if not any(y.startswith(q) for y in other):
                    return True
                i = x.find("[]", i + 2)
            return False
        # the paths this build adds on purpose (mixedfleet-added.txt): only an addition is excused
        added = set()
        try:
            with open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                   "mixedfleet-added.txt")) as f:
                added = {ln.strip() for ln in f if ln.strip() and not ln.startswith("#")}
        except OSError:
            pass
        print(len(ka & kb))
        for x in sorted(ka - kb):
            if not excused(x, kb):
                print("- " + x)
        for x in sorted(kb - ka):
            if not excused(x, ka) and x not in added:
                print("+ " + x)
    elif a[0] == "alert":
        try:
            r = stats(a[1])
            print(" ".join(x.get("text", "") for x in (r.get("alerts") or {}).get("active", [])
                           if x.get("key") == a[2]))
        except Exception:
            print("")


if __name__ == "__main__":
    main(sys.argv[1:])
