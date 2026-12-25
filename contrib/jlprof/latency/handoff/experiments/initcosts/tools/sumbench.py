#!/usr/bin/env python3
"""Summarize bench.py rows: per benchmark and variant the median, mean and min of wall, user, sys, cpu, minor faults, max RSS.
usage: sumbench.py ROWS.jsonl [BASE VARIANT]"""
import sys, json, collections, statistics as st
rows = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
base, var = (sys.argv[2], sys.argv[3]) if len(sys.argv) > 3 else (None, None)
D = collections.defaultdict(lambda: collections.defaultdict(list))
for r in rows:
    if r.get("rc", 0) != 0: continue
    v = r.get("variant"); b = r.get("bench") or r.get("name")
    for k in ("wall", "user", "sys", "minflt", "maxrss_kb"):
        if k in r: D[(b, v)][k].append(r[k])
    if "user" in r and "sys" in r: D[(b, v)]["cpu"].append(r["user"] + r["sys"])
benches = sorted({b for b, _ in D}); variants = sorted({v for _, v in D}, key=lambda x: (x != base, x))
U = {"wall": ("ms", 1e3), "user": ("ms", 1e3), "sys": ("ms", 1e3), "cpu": ("ms", 1e3), "minflt": ("", 1), "maxrss_kb": ("MB", 1 / 1024)}
for b in benches:
    print(f"== {b}")
    print(f"  {'metric':10s} {'variant':10s} {'median':>10s} {'mean':>10s} {'min':>10s} {'n':>4s}   vs base (median, mean)")
    for k in ("wall", "cpu", "user", "sys", "minflt", "maxrss_kb"):
        ref = D.get((b, base), {}).get(k)
        for v in variants:
            x = D[(b, v)].get(k)
            if not x: continue
            u, f = U[k]; md, mn, lo = st.median(x) * f, st.fmean(x) * f, min(x) * f
            rel = ""
            if ref and v != base:
                rmd, rmn = st.median(ref) * f, st.fmean(ref) * f
                rel = f"   {md - rmd:+8.3f} ({100 * (md / rmd - 1):+5.1f}%)  {mn - rmn:+8.3f} ({100 * (mn / rmn - 1):+5.1f}%)"
            print(f"  {k:10s} {v:10s} {md:10.3f} {mn:10.3f} {lo:10.3f} {len(x):4d}{rel}")
