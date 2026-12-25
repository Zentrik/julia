#!/usr/bin/env python3
"""abstat.py OUT.jsonl [--base LABEL] [--group PREFIX] : median/min/n per label and metric from abrun's -o file.
Labels of the form group.name are compared with group.<base> (default base: 'base')."""
import sys, json, statistics, collections
args = sys.argv[1:]
base = "base"
if "--base" in args: i = args.index("--base"); base = args[i + 1]; del args[i:i + 2]
R = collections.OrderedDict()
for path in args:
    for l in open(path):
        d = json.loads(l); lab = d.pop("label")
        for k, v in d.items(): R.setdefault(lab, collections.OrderedDict()).setdefault(k, []).append(v)
groups = collections.OrderedDict()
for lab in R:
    g, _, n = lab.rpartition(".")
    groups.setdefault(g, []).append((n, lab))
for g, labs in groups.items():
    metrics = []
    for _, lab in labs:
        for m in R[lab]:
            if m not in metrics: metrics.append(m)
    bl = next((lab for n, lab in labs if n == base), None)
    for m in metrics:
        print(f"-- {g + ': ' if g else ''}{m}")
        b = statistics.median(R[bl][m]) if bl and m in R[bl] else None
        for n, lab in labs:
            x = R[lab].get(m)
            if not x: continue
            md = statistics.median(x)
            rel = f"  {100 * (md / b - 1):+7.1f}%" if b and lab != bl else ""
            print(f"  {n:12s} median {md:11.3f}  min {min(x):11.3f}  max {max(x):11.3f}  n={len(x)}{rel}")
