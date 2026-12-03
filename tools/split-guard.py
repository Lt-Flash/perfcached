#!/usr/bin/env python3
# split-guard.py [--write] - 0.7.5.5 is split-only: what a user, a peer or a dashboard can see must not
# change while code moves between files.  Compares the tree with the baselines in test/split-guard/:
#   logs.txt   every log message's text (LM_* format strings, concatenated literals joined)
#   alerts.txt every alert key raised or catalogued ("<area>.<name>" first argument of cond/event/the table)
#   keys.txt   every /stats and tree key written (pc_tw_key, pc_tw_ctr and kin), as a multiset
#   wire.txt   sha256 of the files that define the wire (frame layouts, codecs, the protocol headers)
#   funcs.txt  sha256 of the bodies of named functions that shape what goes on the wire or what a peer
#              compares, wherever they now live (whitespace folded) - a move keeps them byte for byte
# --write records the baselines (once, at the branch point).  Exit 1 with the differences otherwise.
import hashlib, os, re, sys, collections

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
BASE = os.path.join(ROOT, "test", "split-guard")
WIRE = ["src/clwire.c", "src/clwire.h", "src/clmemb.c", "src/clmemb.h", "src/proto.h",
        "src/protoint.h", "src/clmap.c", "src/clmap.h", "src/clsync.c", "src/clsync.h"]

def sources():
    out = []
    for d, _, fs in os.walk(os.path.join(ROOT, "src")):
        for f in fs:
            if f.endswith((".c", ".h", ".inc")):
                out.append(os.path.join(d, f))
    for d in ("cli", "lib"):
        p = os.path.join(ROOT, d)
        for f in sorted(os.listdir(p)) if os.path.isdir(p) else []:
            if f.endswith((".c", ".h", ".inc")):
                out.append(os.path.join(p, f))
    return sorted(out)

STR = re.compile(r'"((?:[^"\\\n]|\\.)*)"')

def call_args(text, start):
    # the text of a call from its '(' to the matching ')', strings and chars skipped
    depth, i, n = 0, start, len(text)
    while i < n:
        c = text[i]
        if c == '"' or c == "'":
            q = c; i += 1
            while i < n and text[i] != q:
                i += 2 if text[i] == "\\" else 1
        elif c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                return text[start:i + 1]
        i += 1
    return text[start:]

def strip_comments(t):
    return re.sub(r"/\*.*?\*/|//[^\n]*", lambda m: " " * 0 if m.group(0).startswith("//") else " ", t, flags=re.S)

def first_strings(args):
    # the leading run of adjacent literals: the format string, however it was wrapped
    m = re.match(r'\(\s*((?:"(?:[^"\\\n]|\\.)*"\s*)+)', args)
    return "".join(STR.findall(m.group(1))) if m else None

def collect():
    logs, alerts, keys = collections.Counter(), collections.Counter(), collections.Counter()
    for path in sources():
        t = strip_comments(open(path, encoding="utf-8", errors="replace").read())
        for m in re.finditer(r"\bLM_(?:ERR|WARN|NOTICE|INFO|CRIT|DBG|BUG)\s*\(", t):
            s = first_strings(call_args(t, m.end() - 1))
            if s is not None:
                logs[s] += 1
        for m in re.finditer(r'\b(?:cond|event|pc_alert_\w+)\s*\(\s*"([a-z]+\.[A-Za-z0-9_.<>%-]+)"', t):
            alerts[m.group(1)] += 1
        for m in re.finditer(r'\{\s*"([a-z]+\.[A-Za-z0-9_.<>%-]+)"\s*,\s*"', t):
            alerts[m.group(1)] += 1
        for m in re.finditer(r'\bpc_tw_(?:key|ctr\w*|win\w*)\s*\(', t):
            a = call_args(t, m.end() - 1)
            ss = STR.findall(a)
            if ss:
                keys["%s %s" % (m.group(0)[:-1].strip(), " ".join(ss[:2]))] += 1
    return logs, alerts, keys

def wire():
    out = {}
    for f in WIRE:
        p = os.path.join(ROOT, f)
        if os.path.exists(p):
            out[f] = hashlib.sha256(open(p, "rb").read()).hexdigest()
    return out

FUNCS = ["digest_of", "config_digest", "config_digest2", "digest_differs", "clinit_config_digest",
         "shout_mismatch", "cid_admit", "epoch_ok", "sender_admitted"]

def func_bodies(texts):
    out = {}
    for t in texts:
        t = strip_comments(t)
        for name in FUNCS:
            for m in re.finditer(r"\b%s\s*\([^;{]*\)\s*\{" % name, t):
                i, depth = m.end() - 1, 0
                for j in range(i, len(t)):
                    if t[j] == "{": depth += 1
                    elif t[j] == "}":
                        depth -= 1
                        if depth == 0:
                            body = re.sub(r"\s+", " ", t[m.start():j + 1])
                            # the two spellings a move is allowed: static dropped for a caller in
                            # another file, and cluster.c's clock reached as cl_now_ms()
                            body = re.sub(r"^static ", "", body)
                            body = re.sub(r"\bcl_now_ms\(", "now_ms(", body)
                            out[name] = hashlib.sha256(body.encode()).hexdigest()
                            break
    return out

def dump(counter):
    return "".join("%d\t%s\n" % (n, k) for k, n in sorted(counter.items()))

def load(name):
    c = collections.Counter()
    for line in open(os.path.join(BASE, name), encoding="utf-8"):
        n, _, k = line.rstrip("\n").partition("\t")
        c[k] = int(n)
    return c

def main():
    logs, alerts, keys = collect()
    w = wire()
    fb = func_bodies(open(p, encoding="utf-8", errors="replace").read() for p in sources())
    if "--write" in sys.argv:
        os.makedirs(BASE, exist_ok=True)
        for name, c in (("logs.txt", logs), ("alerts.txt", alerts), ("keys.txt", keys)):
            open(os.path.join(BASE, name), "w", encoding="utf-8").write(dump(c))
        open(os.path.join(BASE, "wire.txt"), "w").write("".join("%s  %s\n" % (h, f) for f, h in sorted(w.items())))
        open(os.path.join(BASE, "funcs.txt"), "w").write("".join("%s  %s\n" % (h, f) for f, h in sorted(fb.items())))
        print("split-guard: baselines written - %d log texts, %d alert keys, %d stats keys, %d wire files"
              % (len(logs), len(alerts), len(keys), len(w)))
        return 0
    bad = 0
    for name, cur in (("logs.txt", logs), ("alerts.txt", alerts), ("keys.txt", keys)):
        base = load(name)
        gone = base - cur
        new = cur - base
        if gone or new:
            bad += 1
            print("  FAIL %s: %d gone, %d new" % (name, sum(gone.values()), sum(new.values())))
            for k in list(gone)[:8]:
                print("       - %s" % k[:150])
            for k in list(new)[:8]:
                print("       + %s" % k[:150])
        else:
            print("  ok   %s: %d entries, unchanged" % (name, sum(cur.values())))
    want = {}
    for line in open(os.path.join(BASE, "wire.txt")):
        h, f = line.split()
        want[f] = h
    diff = [f for f in sorted(set(want) | set(w)) if want.get(f) != w.get(f)]
    if diff:
        bad += 1
        print("  FAIL wire.txt: changed %s" % ", ".join(diff))
    else:
        print("  ok   wire.txt: %d wire files byte-identical" % len(w))
    fp = os.path.join(BASE, "funcs.txt")
    if os.path.exists(fp):
        want = dict(reversed(l.split()) for l in open(fp) if l.strip())
        fd = [f for f in sorted(want) if fb.get(f) != want[f]]
        if fd:
            bad += 1
            print("  FAIL funcs.txt: body changed or not found: %s" % ", ".join(fd))
        else:
            print("  ok   funcs.txt: %d wire-shaping functions byte-identical where they now live" % len(want))
    print("split-guard: %s" % ("FAILED - a split-only release changed what is seen" if bad else "passed"))
    return 1 if bad else 0

if __name__ == "__main__":
    sys.exit(main())
