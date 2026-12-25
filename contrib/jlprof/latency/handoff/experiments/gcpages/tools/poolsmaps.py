#!/usr/bin/env python3
"""poolsmaps.py STATSFILE [PID]: resident and huge-page memory of the GC pool blocks and of everything else at exit,
from the smaps copy that JULIA_GC_PAGESTATS_SMAPS=1 leaves (STATSFILE.smaps.PID)."""
import glob, re, sys
f = sys.argv[1]; blocks = {}
for l in open(f):
    if l.startswith("block "):
        d = dict(kv.split("=") for kv in l.split()[1:]); blocks.setdefault(int(d["pid"]), []).append((int(d["lo"], 16), int(d["hi"], 16)))
for sm in sorted(glob.glob(f + ".smaps.*")):
    pid = int(sm.rsplit(".", 1)[1])
    if len(sys.argv) > 2 and pid != int(sys.argv[2]): continue
    cls = {}; cur = None
    def add(c, k, v):
        cls.setdefault(c, {}).setdefault(k, 0); cls[c][k] += v
    for l in open(sm):
        m = re.match(r"([0-9a-f]+)-([0-9a-f]+) (\S+) \S+ \S+ \S+\s*(.*)", l)
        if m:
            lo, hi, perm, name = int(m[1], 16), int(m[2], 16), m[3], m[4].strip()
            pool = sum(max(0, min(hi, b) - max(lo, a)) for a, b in blocks.get(pid, []))
            if pool >= 0.5 * (hi - lo): cur = "gc pool"
            elif name.startswith("[heap"): cur = "malloc heap (brk)"
            elif name.startswith("[stack"): cur = "main stack"
            elif name.endswith(".so") or ".so." in name or name.endswith(".ji") or "/julia" in name: cur = "file: " + ("sys/pkg image" if ("sys.so" in name or "/compiled/" in name or name.endswith(".ji")) else "libraries")
            elif name == "": cur = "anonymous other" + (" (exec)" if "x" in perm else "")
            else: cur = "other: " + name[:30]
            add(cur, "vmas", 1); add(cur, "size_kb", (hi - lo) // 1024); continue
        k, _, v = l.partition(":")
        if cur and k in ("Rss", "AnonHugePages", "Anonymous", "LazyFree", "FilePmdMapped"):
            add(cur, k, int(v.split()[0]))
    print(f"pid {pid}: {len(blocks.get(pid, []))} pool blocks")
    for c, d in sorted(cls.items(), key=lambda kv: -kv[1].get("Rss", 0)):
        print(f"  {c:32s} vmas {d['vmas']:4d} size {d['size_kb'] / 1024:9.1f} MB  rss {d.get('Rss', 0) / 1024:8.1f} MB  anon {d.get('Anonymous', 0) / 1024:8.1f}  "
              f"anon-huge {d.get('AnonHugePages', 0) / 1024:7.1f}  lazyfree {d.get('LazyFree', 0) / 1024:7.1f}  file-pmd {d.get('FilePmdMapped', 0) / 1024:6.1f}")
