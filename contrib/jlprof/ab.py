#!/usr/bin/env python3
"""Interleaved, unprofiled A/B of precompiling one environment from scratch.
usage: ab.py ENV REPS name[:VAR=VALUE,...] ...     e.g. ab.py data 3 base jemalloc:LD_PRELOAD=/usr/lib/x86_64-linux-gnu/libjemalloc.so.2
A variant may set JULIA_BIN to compare builds. Uses $JLPROF_WORK (default /opt/jl) like run.py."""
import os, random, resource, shutil, statistics as st, subprocess, sys, time
WORK = os.environ.get("JLPROF_WORK", "/opt/jl"); env, reps = sys.argv[1], int(sys.argv[2])
V = {a.partition(":")[0]: dict(kv.split("=", 1) for kv in a.partition(":")[2].split(",") if kv) for a in sys.argv[3:]}
R = {v: [] for v in V}; pc = f"{WORK}/pc/ab_{env}"
for r in range(reps):
    for v in random.sample(list(V), len(V)):  # random order within each round, so drift hits all variants alike
        shutil.rmtree(pc, ignore_errors=True); os.makedirs(pc); x = dict(V[v]); J = x.pop("JULIA_BIN", f"{WORK}/nightly/bin/julia")
        e = {**os.environ, "JULIA_DEPOT_PATH": f"{pc}:{WORK}/depot:", "JULIA_PROJECT": f"{WORK}/envs/{env}", "JULIA_CONDAPKG_BACKEND": "Null", "JULIA_PYTHONCALL_EXE": sys.executable, **x}
        a, t = resource.getrusage(resource.RUSAGE_CHILDREN), time.time()
        p = subprocess.run([J, "--startup-file=no", "-e", "using Pkg; Pkg.precompile()"], env=e, capture_output=True, text=True)
        w = time.time() - t; b = resource.getrusage(resource.RUSAGE_CHILDREN)
        c = b.ru_utime + b.ru_stime - a.ru_utime - a.ru_stime; R[v].append((w, c))
        print(f"round {r} {v:12s} exit={p.returncode} wall={w:6.1f} cpu={c:6.1f} peak_rss_mb={b.ru_maxrss // 1024}", flush=True)
shutil.rmtree(pc, ignore_errors=True); base = next(iter(V))
for v in V:
    for i, n in enumerate(("wall", "cpu")):
        d = [100 * (y[i] / x[i] - 1) for x, y in zip(R[base], R[v])]
        print(f"{v:12s} {n:4s} median={st.median(y[i] for y in R[v]):6.1f}s  vs {base}: {st.mean(d):+5.1f}% (per round: {', '.join(f'{q:+.1f}' for q in d)})")
