#!/usr/bin/env python3
"""Summarize JULIA_DEBUG_CODEGEN_LOAD=trace (or =2) output: for each report, the function that was called and the
frames that called it (first caller outside the loader, then up to N frames). usage: trig_summary.py FILE [N]"""
import re, sys, collections
N = int(sys.argv[2]) if len(sys.argv) > 2 else 4
lines = [re.sub(r"\x1b\[[0-9;?]*[a-zA-Z]|\r", "", l.rstrip("\n")) for l in open(sys.argv[1], errors="replace")]
blocks = []; cur = None
for l in lines:
    m = re.match(r".*libjulia-codegen: (\w+) for (.+)$", l)
    if m: cur = [m[1], m[2], []]; blocks.append(cur); continue
    if cur is not None and (" at " in l or l.startswith("unknown function")): cur[2].append(l.strip())
    elif cur is not None and l.strip(): cur = None
skip = ("codegen_load_report", "jl_load_codegen", "codegen_init_locked", "codegen_load_locked", "jl_codegen_lazy_resolve", "jl_lookup_code_address")
c = collections.Counter(); order = []
for what, trig, fr in blocks:
    fr = [f for f in fr if not f.startswith(skip)]
    short = [re.sub(r"/opt/jl/wt/lazycodegen/", "", re.sub(r" \(pc: \d+\)", "", f)) for f in fr[:N]]
    key = (what, trig, " <- ".join(short))
    if key not in c: order.append(key)
    c[key] += 1
for k in order: print(f"{c[k]:3d}x {k[0]} for {k[1]}\n       {k[2]}")
