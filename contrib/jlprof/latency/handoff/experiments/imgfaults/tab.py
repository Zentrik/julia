#!/usr/bin/env python3
"""tab.py FILE.jsonl [--ref LABEL] [--metrics a,b,c] [--scale metric=factor,...]
Markdown table from an ab.py output file: per label the median (min) of each metric and n; with --ref also the
median of the per-round paired differences against LABEL and its bootstrap 95% interval for the first metric."""
import json, random, statistics, sys

args = sys.argv[1:]; fn = args[0]
opt = {args[i]: args[i + 1] for i in range(1, len(args) - 1, 2)}
rows = [json.loads(l) for l in open(fn) if l.strip()]
labels = []
for r in rows:
    if r["label"] not in labels: labels.append(r["label"])
metrics = opt.get("--metrics", "wall,cpu,sys,minflt").split(",")
scale = dict((k, float(v)) for k, v in (x.split("=") for x in opt.get("--scale", "").split(",") if x))
ref = opt.get("--ref", labels[0])
by = {l: {r["round"]: r for r in rows if r["label"] == l} for l in labels}
rng = random.Random(1)


def fmt(x):
    return f"{x:.0f}" if abs(x) >= 1000 else f"{x:.1f}" if abs(x) >= 100 else f"{x:.2f}" if abs(x) >= 1 else f"{x:.3f}"


hdr = ["label", "n"]
for m in metrics: hdr += [f"{m} median (min)"]
hdr += [f"{metrics[0]} vs {ref}: paired median diff [95%]"]
print("| " + " | ".join(hdr) + " |"); print("|" + "---|" * len(hdr))
for l in labels:
    cells = [l, str(len(by[l]))]
    for m in metrics:
        x = [r[m] * scale.get(m, 1) for r in by[l].values() if m in r]
        cells.append(f"{fmt(statistics.median(x))} ({fmt(min(x))})" if x else "")
    m = metrics[0]
    if l != ref:
        d = [(by[l][k][m] - by[ref][k][m]) * scale.get(m, 1) for k in by[l] if k in by[ref] and m in by[l][k] and m in by[ref][k]]
        b = statistics.median(r[m] * scale.get(m, 1) for r in by[ref].values() if m in r)
        if d:
            boots = sorted(statistics.median(rng.choices(d, k=len(d))) for _ in range(4000))
            lo, hi = boots[99], boots[3899]
            cells.append(f"{fmt(statistics.median(d))} [{fmt(lo)}, {fmt(hi)}] = {100 * statistics.median(d) / b:+.1f}% [{100 * lo / b:+.1f}, {100 * hi / b:+.1f}]")
        else: cells.append("")
    else: cells.append("reference")
    print("| " + " | ".join(cells) + " |")
