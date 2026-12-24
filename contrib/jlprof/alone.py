#!/usr/bin/env python3
"""Build single packages, with their dependencies already built, and show when each build keeps one core or more busy.
usage: alone.py OUTDIR ENVDIR DEPOT_WITH_DEPS PACKAGE...    (env: JULIA_BIN, JLPROF_WORK)"""
import collections, json, os, shutil, subprocess, sys
import duckdb
HERE = os.path.dirname(os.path.abspath(__file__)); J = os.environ.get("JULIA_BIN", "/opt/jl/nightly/bin/julia"); WORK = os.environ.get("JLPROF_WORK", "/opt/jl")
BIN = 5_000_000  # ns

def build(out, env, depot, pkg):
    d = f"{out}/{pkg}"; shutil.rmtree(d, ignore_errors=True); os.makedirs(d); own = f"{out}/depot_{pkg}"; shutil.rmtree(own, ignore_errors=True); os.makedirs(own)
    # The depot in front is empty, so the image goes there; the dependencies come from the other one.
    code = f'id = Base.identify_package("{pkg}"); Base.compilecache(id)'
    e = {**os.environ, "JULIA_DEPOT_PATH": f"{own}:{depot}:{WORK}/depot:", "JULIA_PROJECT": env, "JULIA_CONDAPKG_BACKEND": "Null"}
    subprocess.run([f"{HERE}/build/jlprof", "-o", d, "--", J, "--startup-file=no", "-e", code], env=e, stdout=open(f"{d}/stdout", "w"), stderr=open(f"{d}/stderr", "w"), cwd="/tmp")
    db = f"{out}/{pkg}.duckdb"
    if os.path.exists(db): os.remove(db)
    subprocess.run([sys.executable, f"{HERE}/ingest.py", db, d], check=True, stdout=subprocess.DEVNULL)
    return db

def report(pkg, path):
    db = duckdb.connect(path, read_only=True)
    pid, _ = db.execute("select pid, count(*) from samples where kind='cpu' group by 1 order by 2 desc limit 1").fetchone()  # the worker
    rows = db.execute("select ts, tid, stage, funcs from samples join stacks using(run, stack_id) where kind='cpu' and pid=?", [pid]).fetchall()
    bins = collections.defaultdict(lambda: (set(), collections.Counter()))
    for ts, tid, stage, funcs in rows: b = bins[ts // BIN]; b[0].add(tid); b[1][stage] += 1
    lo, hi = min(bins), max(bins); level = collections.Counter(); one = collections.Counter(); wall = collections.Counter()
    for b in range(lo, hi + 1):
        if b not in bins: level[0] += 1; one["(waiting)"] += 1; continue
        t, st = bins[b]; s = st.most_common(1)[0][0]; level[min(len(t), 4)] += 1; wall[s] += 1
        if len(t) == 1: one[s] += 1
    ms = lambda n: n * BIN / 1e9; tot = hi - lo + 1
    print(f"{pkg}: wall {ms(tot):.2f}s, cpu {len(rows) / 499:.2f}s | " + ", ".join(f"{k} busy {100 * level[k] / tot:.0f}%" for k in range(5)))
    print("   on at most one core: " + ", ".join(f"{k} {ms(n):.2f}s" for k, n in one.most_common(8)))
    return ms(tot), ms(level[0] + level[1])

if __name__ == "__main__":
    out, env, depot = sys.argv[1:4]; tw = ts = 0
    for p in sys.argv[4:]: w, s = report(p, build(out, env, depot, p)); tw += w; ts += s
    print(f"all: wall {tw:.1f}s, {100 * ts / tw:.0f}% of it on at most one core")
