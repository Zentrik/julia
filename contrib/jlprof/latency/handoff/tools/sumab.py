#!/usr/bin/env python3
"""sumab.py FILE.jsonl... : medians per group and label of paired-run result files (abrun/abx rows or bench.py rows).
The first of base/mb/off found in a group is the reference; other labels show their change against it."""
import json, sys, statistics, collections, re
KEEP = re.compile(r"^(wall|cpu|first|walk_ns_per_node|tight_ns_per_iter|maxrss_mb|t_|.*_ms$|.*_s$|.*_us$)")
for f in sys.argv[1:]:
    G = collections.defaultdict(lambda: collections.defaultdict(lambda: collections.defaultdict(list)))
    for line in open(f):
        try: r = json.loads(line)
        except ValueError: continue
        if not isinstance(r, dict) or r.get("rc", 0) not in (0, None): continue
        if "bench" in r:
            g, lab = r["bench"], r.get("variant", "?"); m = {"wall": r.get("wall"), "cpu": r.get("cpu")}
            for k, v in (r.get("sections") or {}).items():
                if k in ("first", "load", "second"): m[k] = v.get("wall")
        else:
            g, lab = r.get("group", "-"), r.get("label", r.get("variant", "?")); m = r
        for k, v in m.items():
            if isinstance(v, (int, float)) and not isinstance(v, bool) and KEEP.match(k): G[g][lab][k].append(v)
    print(f"##### {f}")
    for g, labs in G.items():
        ref = next((x for x in ("base", "mb", "off", "nt") if x in labs), sorted(labs)[0])
        parts = []
        for met in ("wall", "first", "cpu"):
            if met not in labs[ref]: continue
            b = statistics.median(labs[ref][met]); s = f"{met} {ref} {b:.4g}"
            for lab, d in labs.items():
                if lab != ref and d.get(met): s += f" | {lab} {statistics.median(d[met]):.4g} ({100*(statistics.median(d[met])/b-1):+.1f}%)" if b else ""
            parts.append(s)
        n = max(len(v) for d in labs.values() for v in d.values())
        print(f"  {g:38.38s} n={n} " + " ;; ".join(parts[:2]))
