#!/usr/bin/env python3
"""difftest.py - the gate: the 0.4.5 daemon (binary protocol only)
answers every native method the same as the last daemon with the JSON-RPC
door (p044) did - compared as DECODED VALUES, not as bytes, after the
shape changes listed here are normalised away:

  - values and keys are bytes on the tree: the reference's "enc":"b64"
    sibling, "k_enc", and {"b64":..,"enc":"b64"} key objects decode to
    the same bytes; a tree bulk decodes to the same bytes
  - an error is a frame with the message only: the reference's
    {"code":N,"message":M} compares on M
  - hcmd answers the command's reply item itself (no {"reply":..} wrapper,
    no "tree" hex twin)
  - stats loses native.json; members' clients lose "json"
  - stats gains process.allocator (0.5.0 - after the p044 reference):
    dropped on the new side, and only that key, so anything else new
    under process still differs
  - each collection in stats gains autoscale_floor_log2, and autoscale
    gains the floor mode, so its refusal of an unknown mode lists it
    (0.5.1): that key and that one message, nothing else
  - every counter in stats gains its five-minute window beside it, a
    win_ key (0.5.6.2): the shape compare lets the new side ADD
    win_ keys - one the reference has (the commands table's) must still
    be there; members gains the fleet block (0.5.6.2): that key
  - stats.since gains next_reset, the scheduled stats reset
    (0.5.6.4): that key, and only under since
  - stats.clients gains max_basis, memory (the memory guard) and buffers
    (idle connections' buffers, the heap trim) (0.5.6.5), and
    handshakes (the per-turn cap, 0.5.7): those four keys, and only
    under clients
  - stats.process gains build, the build flavor (0.5.9), and stats
    gains mail and alerts, the alert mailer (0.5.9), io (0.6.0),
    http, the HTTP door's rate and cache (0.6.2), and reload, the config
    reloads (0.7.1): those keys, there
  - each collection in stats gains hot_keys, the sampled hot keys
    (0.7.1): dropped on the new side, that key only; and durable
    (0.7.2), autoscale_set and autoscale_gen (0.7.2), keeps and
    copies (0.7.5): those keys
  - the autoscale verb stamps its mode with a Lamport tick (0.7.2),
    one more tick than the reference, so every version stamped after it
    is one higher: the corpus asks it after the requests that read a
    version (exists answered ver 5 for 4 where it stood before)
  - stats.memory gains arena_free_tables and arena_regions_raised, a
    dropped index's slots kept for the next index and the frontier's rises
    over them (0.7.2): those keys, there
  - stats.resp gains enable_lockouts and enable_refused, the per-source
    lockout on wrong enable secrets (0.6.6), and map and
    map_overrides, the DB-index map as it holds (0.7.1): those keys,
    there
  - stats.cluster gains the reconcile's fast path, budget and progress
    (0.6.4): reconcile_fast*, reconcile_budget,
    reconcile_open, reconcile_walked, reconcile_walk_total,
    reconcile_rate, reconcile_eta_s - those keys, only under cluster
  - stats.native gains plain (the plaintext hello's counts) and
    native.binary records, the sealed records opened (0.7.4), and a
    member gains link_pct, its network link's use (0.7.4): those
    keys, there
  - stats gains build_tag, the tag the install's share/BUILD names
    (0.7.5.2): that key, at the top
  - replies whose VALUES are the node's own state (stats, members,
    collections, probe, pubsub_udp) compare by SHAPE: same keys, same
    types, recursively

Usage: difftest.py <ref-port> <new-port>    (both plaintext on loopback,
the daemons started by difftest.sh with the same config)
Exit 0 when every request matched; the mismatches are printed.
"""
import base64
import json
import os
import socket
import struct
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import pcnative  # noqa: E402

REF_PORT, NEW_PORT = int(sys.argv[1]), int(sys.argv[2])
ENABLE = "dt-enable"


# ---- the reference: JSON-RPC lines ----------------------------------------
class Ref:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), 8)
        self.s.settimeout(20)
        self.f = self.s.makefile("rwb")
        self.rid = 0

    def call(self, method, params=None):
        self.rid += 1
        req = {"jsonrpc": "2.0", "id": self.rid, "method": method}
        if params is not None:
            req["params"] = _ref_params(params)
        self.f.write((json.dumps(req) + "\n").encode())
        self.f.flush()
        line = self.f.readline()
        if not line:
            return {"__closed__": True}
        r = json.loads(line)
        if "error" in r:
            return {"__error__": r["error"].get("message")}
        return _norm_ref(method, r["result"])

    def close(self):
        self.s.close()


VALUE_KEYS = {"value", "payload", "echo", "v"}     # take an "enc":"b64" sibling
KEY_ENC = {"k": "k_enc"}                           # take their own sibling


def _ref_params(p):
    """bytes params -> what the JSON door could carry: UTF-8 text (a NUL
    rides as \\u0000), or base64 with the enc sibling where the door had
    one (values, and restore's k).  Anywhere else the corpus must not put
    bytes the door cannot express."""
    if isinstance(p, dict):
        out = {}
        for k, v in p.items():
            if isinstance(v, bytes):
                try:
                    out[k] = v.decode("utf-8")
                except UnicodeDecodeError:
                    if k in VALUE_KEYS:
                        out[k] = base64.b64encode(v).decode()
                        out["enc"] = "b64"
                    elif k in KEY_ENC:
                        out[k] = base64.b64encode(v).decode()
                        out[KEY_ENC[k]] = "b64"
                    else:
                        raise ValueError("corpus: %r cannot carry bytes on the JSON door" % k)
            elif isinstance(v, Doc):
                out[k] = v.value
            else:
                out[k] = _ref_params(v)
        return out
    if isinstance(p, list):
        return [x.decode("utf-8") if isinstance(x, bytes) else _ref_params(x) for x in p]
    return p


def _b(s):
    return s.encode("utf-8", "surrogateescape") if isinstance(s, str) else s


def _norm_ref(method, r):
    """the reference's result -> canonical: bytes for strings, b64 undone"""
    if method == "hcmd" and isinstance(r, dict) and "reply" in r:
        r = r["reply"]
    return _canon_ref(r)


def _canon_ref(v):
    if isinstance(v, dict):
        if set(v) == {"b64", "enc"}:
            return base64.b64decode(v["b64"])
        out = {}
        encs = {k for k in v if k == "enc" or k.endswith("_enc")}
        for k, x in v.items():
            if k in encs:
                continue
            ek = "enc" if k in VALUE_KEYS else k + "_enc"
            if ek in v and v[ek] == "b64" and isinstance(x, str):
                out[k] = base64.b64decode(x)
            else:
                out[k] = _canon_ref(x)
        if "json" in out and "binary" in out and "resp" in out and "conns" in out:
            del out["json"]                     # stats native.json
        if set(out) >= {"open", "resp", "binary", "json", "native_resp"}:
            del out["json"]                     # members clients.json
        return out
    if isinstance(v, list):
        return [_canon_ref(x) for x in v]
    if isinstance(v, str):
        return _b(v)
    return v


# ---- the new daemon: CMD frames -------------------------------------------
class New:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), 8)
        self.s.settimeout(20)
        self.w = pcnative.wrap(self.s)

    def call(self, method, params=None):
        p = _new_params(params)
        try:
            r = pcnative.call(self.w, method, **p) if p else pcnative.call(self.w, method)
        except IOError:
            return {"__closed__": True}
        if "error" in r:
            m = r["error"].get("message")
            if m == "mode is auto, floor, warn or off":   # S328
                m = "mode is auto, warn or off"
            return {"__error__": m}
        res = r.get("result")
        # jget's value is one bulk of the fragment's JSON text where
        # the reference embedded the value itself - parse it to compare
        if method == "jget" and isinstance(res, dict) and isinstance(res.get("value"), str):
            res = dict(res)
            res["value"] = json.loads(res["value"])
        if method == "members" and isinstance(res, dict):
            res = dict(res)
            res.pop("fleet", None)   # S341
        return _canon_new(res)

    def close(self):
        self.s.close()


def _new_params(p):
    if p is None:
        return {}
    out = {}
    for k, v in p.items():
        out[k] = v.value if isinstance(v, Doc) else v
    return out


def _canon_new(v):
    if isinstance(v, dict):
        out = {k: _canon_new(x) for k, x in v.items()}
        if isinstance(out.get("process"), dict):
            out["process"].pop("allocator", None)   # stats, S282
            out.pop("build_tag", None)              # stats (0.7.5.2)
        if isinstance(out.get("collections"), list):
            for c in out["collections"]:
                if isinstance(c, dict):
                    c.pop("autoscale_floor_log2", None)   # stats, S328
                    c.pop("hot_keys", None)               # stats, S397 (0.7.1)
                    c.pop("durable", None)                # stats, G5 (0.7.2)
                    c.pop("autoscale_set", None)          # stats, S436 (0.7.2)
                    c.pop("autoscale_gen", None)
                    c.pop("keeps", None)                  # stats, OM2-4 (0.7.5)
                    c.pop("copies", None)
        return out
    if isinstance(v, list):
        return [_canon_new(x) for x in v]
    if isinstance(v, str):
        return _b(v)
    if isinstance(v, pcnative.Num):
        try:
            return int(v)
        except ValueError:
            return float(v)
    return v


class Doc:
    """a document parameter: JSON text on the tree, the value on JSON lines"""
    def __init__(self, value):
        self.value = value


# ---- shape compare ---------------------------------------------------------
def shape_diff(a, b, path="$"):
    """None when a and b have the same keys and types, else the first diff"""
    if type(a) is not type(b):
        if isinstance(a, (int, float)) and isinstance(b, (int, float)):
            return None
        return "%s: type %s vs %s" % (path, type(a).__name__, type(b).__name__)
    if isinstance(a, dict):
        missing = set(a) - set(b)
        added = set(k for k in set(b) - set(a) if not k.startswith("win_"))   # S351
        if path == "$.since":
            added.discard("next_reset")                                       # S358
        if path == "$.cluster.restart":
            added.discard("waits_for")                                        # ST8
        if path == "$.cluster":
            added.discard("reconcile_no_witness_s")                           # ST8
            added.discard("reconcile_witnesses_live")                         # 0.5.7.1
            added -= {"reconcile_fast", "reconcile_fast_deletes", "reconcile_fast_why",
                      "reconcile_fast_served", "reconcile_fast_refused",  # S392
                      "reconcile_budget",                                 # S393
                      "reconcile_open", "reconcile_walked", "reconcile_walk_total",
                      "reconcile_rate", "reconcile_eta_s",                # S395
                      "wire_ver_refused"}                                 # UP1
        if path == "$.members[0]":
            added -= {"reconciling", "sole_witness", "version", "wire_epochs", "config_differs",        # 0.5.7.1, AR11   # + UP1
                      "acks",                                                                    # 12ny AT-11
                      "link_pct"}                                                                # S465
        if path == "$.native":
            added.discard("plain")                                            # S468
        if path == "$.native.binary":
            added.discard("records")                                          # S468
        if path == "$.clients":
            added -= {"max_basis", "memory", "buffers", "handshakes", "output"}   # S366, ST5, S372
        if path == "$.process":
            added -= {"build", "cpus"}                                        # S357, S381
        if path == "$.memory":
            added -= {"arena_free_tables", "arena_regions_raised"}            # S445
        if path == "$.resp":
            added -= {"enable_lockouts", "enable_refused",                    # S417
                      "map", "map_overrides"}                             # S432
        if path == "$":
            added -= {"mail", "alerts", "io", "http", "reload"}               # S352, 0.6.0, 0.6.2, 12nw
        if missing or added:
            return "%s: keys %s vs %s" % (path, sorted(missing), sorted(added))
        for k in a:
            d = shape_diff(a[k], b[k], "%s.%s" % (path, k))
            if d:
                return d
        return None
    if isinstance(a, list):
        # a list's LENGTH is state (the slow log, peers, foreign clusters):
        # only the element shape is compared, and only when both have one
        if a and b:
            return shape_diff(a[0], b[0], path + "[0]")
    return None


# ---- the corpus ------------------------------------------------------------
BIN = b"\x00\xff\x9e\n raw \x01"
BIG = b"v" * (200 * 1024)
SHAPE = {"stats", "members", "collections", "probe", "pubsub_udp", "pubsub_udp_confirm"}
C = "dt"      # the working collection, created by the corpus

CORPUS = [
    ("ping", None),
    ("ping", {"echo": "hello"}),
    ("ping", {"echo": BIN}),
    ("ping", {"echo": 5}),                             # bad echo
    ("frobnicate", {"x": 1}),                          # unknown method
    ("get", None),                                     # missing params
    ("get", {"col": "0"}),                             # missing key
    ("get", {"col": "nope", "key": "k"}),              # no such collection
    ("members", None),
    ("stats", None),
    ("stats", {"col": "0"}),
    ("collections", None),
    ("create", {"col": C}),                            # not privileged yet
    ("enable", {"secret": "wrong"}),
    ("enable", {"secret": ENABLE}),
    ("create", {"col": C, "buckets_log2": 10}),
    ("create", {"col": C}),                            # exists
    ("create", {"col": "dt2", "buckets_log2": 99}),    # bad size
    ("rename", {"col": "nope", "to": "x"}),
    ("resize", {"col": C}),                            # missing buckets_log2
    ("collections", None),
    ("set", {"col": C, "key": "a", "value": "1"}),
    ("set", {"col": C, "key": "b", "value": BIN, "ttl": 300}),
    ("set", {"col": C, "key": "big", "value": BIG}),
    ("set", {"col": C, "key": b"k\x00bin", "value": "binkey"}),
    ("get", {"col": C, "key": "a"}),
    ("get", {"col": C, "key": "b"}),
    ("get", {"col": C, "key": "big"}),
    ("get", {"col": C, "key": b"k\x00bin"}),
    ("get", {"col": C, "key": "absent"}),
    ("exists", {"col": C, "key": "a"}),
    ("exists", {"col": C, "key": "absent"}),
    ("ttl", {"col": C, "key": "a"}),
    ("ttl", {"col": C, "key": "b"}),
    ("ttl", {"col": C, "key": "absent"}),
    ("expire", {"col": C, "key": "a", "ttl": 100}),
    ("expire", {"col": C, "key": "absent", "ttl": 100}),
    ("expire", {"col": C, "key": "a"}),                # missing ttl
    ("setnx", {"col": C, "key": "a", "value": "2"}),
    ("setnx", {"col": C, "key": "nx", "value": "2"}),
    ("setxx", {"col": C, "key": "nx", "value": "3"}),
    ("setxx", {"col": C, "key": "xx", "value": "3"}),
    ("add", {"col": C, "key": "ctr", "by": 5}),
    ("add", {"col": C, "key": "ctr"}),
    ("sub", {"col": C, "key": "ctr", "by": 2}),
    ("add", {"col": C, "key": "a", "by": 1}),          # "1" is an integer string
    ("add", {"col": C, "key": "b", "by": 1}),          # not an integer
    ("del", {"col": C, "key": "nx"}),
    ("del", {"col": C, "key": "nx"}),
    ("mget", {"col": C, "keys": ["a", "absent", "b", b"k\x00bin"]}),
    ("mget", {"col": C, "keys": []}),
    ("mset", {"col": C, "items": [{"key": "m1", "value": "x"}, {"key": "m2", "value": BIN, "ttl": 50}, "junk"]}),
    ("get", {"col": C, "key": "m2"}),
    ("keys", {"col": C, "limit": 1000}),
    ("keys", {"col": C, "match": "m*"}),
    ("keys", {"match": "m*"}),                         # the glob-collection form
    ("keys", {"col": "d*", "match": "*"}),
    ("keys", {"col": C, "limit": 0}),                  # out of range
    ("scan", {"col": C, "count": 100}),
    ("scan", {"col": C, "count": 100, "values": True, "match": "m*"}),
    ("jset", {"col": C, "key": "doc", "val": Doc({"a": 1, "s": "x", "l": [1, 2.5, None, True]})}),
    ("jget", {"col": C, "key": "doc"}),
    ("jget", {"col": C, "key": "doc", "path": "$.l"}),
    ("jget", {"col": C, "key": "doc", "path": "$.missing"}),
    ("jget", {"col": C, "key": "nodoc"}),
    ("jset", {"col": C, "key": "doc", "path": "$.n", "val": Doc(7)}),
    ("jset", {"col": C, "key": "doc", "path": "$.s", "val": Doc("str"), "xx": True}),
    ("jset", {"col": C, "key": "doc", "path": "$.s", "val": Doc("nx"), "nx": True}),
    ("jincr", {"col": C, "key": "doc", "path": "$.n", "by": 3}),
    ("jincr", {"col": C, "key": "doc", "path": "$.s"}),   # not a number
    ("jarrappend", {"col": C, "key": "doc", "path": "$.l", "val": Doc("tail")}),
    ("jget", {"col": C, "key": "doc"}),
    ("jdel", {"col": C, "key": "doc", "path": "$.a"}),
    ("jdel", {"col": C, "key": "doc", "path": "$.absent"}),
    ("jget", {"col": C, "key": "doc", "path": "bad path ["}),
    ("jset", {"col": C, "key": "a", "path": "$.x", "val": Doc(1)}),  # a string record
    ("jdel", {"col": C, "key": "doc"}),                # root: a delete
    ("jget", {"col": C, "key": "doc"}),
    ("hcmd", {"col": C, "key": "h", "cmd": "HSET", "args": ["f1", "v1", "f2", b"v\x00two"]}),
    ("hcmd", {"col": C, "key": "h", "cmd": "HGET", "args": ["f2"]}),
    ("hcmd", {"col": C, "key": "h", "cmd": "HGET", "args": ["nope"]}),
    ("hcmd", {"col": C, "key": "h", "cmd": "HGETALL", "args": []}),
    ("hcmd", {"col": C, "key": "h", "cmd": "HLEN"}),
    ("hcmd", {"col": C, "key": "h", "cmd": "HINCRBY", "args": ["f1", "1"]}),   # not an integer
    ("hcmd", {"col": C, "key": "h", "cmd": "HINCRBY", "args": ["n", "4"]}),
    ("hcmd", {"col": C, "key": "h", "cmd": "HBOGUS"}),
    ("hcmd", {"col": C, "key": "a", "cmd": "HGET", "args": ["x"]}),   # wrong type
    ("hcmd", {"col": C, "key": "h", "cmd": "HDEL", "args": ["f1", "f2", "n"]}),
    ("exists", {"col": C, "key": "h"}),
    ("rlhit", {"col": C, "key": "rl", "window_ms": 60000, "limit": 2}),
    ("rlhit", {"col": C, "key": "rl", "window_ms": 60000, "limit": 2}),
    ("rlhit", {"col": C, "key": "rl", "window_ms": 60000, "limit": 2}),
    ("rlhit", {"col": C, "key": "rl"}),                # missing window
    ("rlhit", {"col": C, "key": "a", "window_ms": 1000}),  # wrong type
    ("get", {"col": C, "key": "rl"}),                  # typed record read as a string
    ("dump", {"col": C, "count": 16}),
    ("dump", {"col": C, "count": 0}),
    ("dump", {"col": "nope"}),
    ("restore", {"col": C, "records": [{"k": "r1", "v": "rv1", "ver": 1}, {"k": "r2", "v": BIN, "exp": 0, "ver": 5}, 7, {"k": "r3"}]}),
    ("restore", {"col": C, "policy": "bogus", "records": []}),
    ("restore", {"col": C}),
    ("get", {"col": C, "key": "r2"}),
    ("publish", {"channel": "ch", "payload": "hello"}),
    ("publish", {"channel": "ch", "payload": BIN}),
    ("publish", {"channel": "__pc.x", "payload": "no"}),
    ("publish", {"channel": "ch"}),
    ("subscribe", {"channel": "s1"}),
    ("psubscribe", {"pattern": "p*"}),
    ("subscribe", None),
    ("unsubscribe", {"channel": "s1"}),
    ("punsubscribe", None),
    ("pubsub_udp", {"port": 0}),
    ("pubsub_udp", {"port": 70000}),
    ("pubsub_udp_confirm", {"cookie": "zz"}),
    ("pubsub_udp_ack", {"seq": -1}),
    ("sync", None),
    ("save", None),
    ("load", None),
    ("probe", {"secs": 1}),
    ("fleetstop", None),
    ("reset_stats", None),
    # the autoscale verb stamps the mode with a Lamport tick, moving the clock later writes are stamped
    # from - so it is asked after every request that reads a version
    ("autoscale", {"col": C, "mode": "warn"}),
    ("autoscale", {"col": C, "mode": "bogus"}),
    ("rename", {"col": C, "to": "dt_renamed"}),
    ("collections", None),
    ("drop", {"col": "dt_renamed"}),                   # not empty
    ("drop", {"col": "dt_renamed", "force": True}),
    ("drop", {"col": "dt_renamed"}),                   # gone
    ("disable", None),
    ("create", {"col": "dt3"}),                        # privilege dropped
    ("stats", None),
]


def show(v, n=160):
    s = repr(v)
    return s if len(s) <= n else s[:n] + "..."


def main():
    ref, new = Ref(REF_PORT), New(NEW_PORT)
    bad = 0
    for i, (method, params) in enumerate(CORPUS):
        a = ref.call(method, params)
        b = new.call(method, params)
        if method in SHAPE and not (isinstance(a, dict) and "__error__" in a):
            d = shape_diff(a, b)
            ok = d is None
            why = d
        else:
            ok = a == b
            why = None if ok else "ref %s\n      new %s" % (show(a), show(b))
        print("  %-4s %3d %-14s %s" % ("ok" if ok else "FAIL", i, method, show(params, 70)))
        if not ok:
            bad += 1
            print("      " + why)
    ref.close()
    new.close()
    print("difftest: %d requests, %d mismatches" % (len(CORPUS), bad))
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
