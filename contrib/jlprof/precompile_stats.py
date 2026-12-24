#!/usr/bin/env python3
"""Statistics over all package images built in one precompile run, plus what-if scheduling simulation.
usage: precompile_stats.py db.duckdb RUN MANIFEST [--ranked ranked.txt] [--csv images.csv] [--sim --compiled DEPOT/compiled]"""
import argparse, glob, heapq, os, re, subprocess, tomllib, duckdb, numpy as np, pandas as pd
from phases import STAGES
pd.set_option("display.width", 200, "display.max_columns", 30, "display.max_rows", 100, "display.float_format", lambda v: f"{v:.2f}")
SERIAL = ["startup/exit", "load deps", "lowering+macros", "inference", "JIT", "run code", "image: emit IR", "image: serialize"]

def images(db, run):
    hz = db.execute("SELECT hz FROM runs WHERE run=?", [run]).fetchone()[0]
    procs = db.execute("SELECT pid, arg_max(cmd, ts), min(ts)/1e9 FROM procs WHERE run=? GROUP BY pid", [run]).fetchall()
    exits = dict(db.execute("SELECT pid, max(ts)/1e9 FROM lifecycle WHERE run=? AND kind='exit' GROUP BY pid", [run]).fetchall())
    rows, links = {}, {}
    for pid, cmd, t0 in procs:
        m = re.search(r"compiled/v[\d.]+/([^/ ]+)/", cmd)
        if not m or pid not in exits: continue
        if "/lld " in cmd: links[m[1]] = (pid, t0, exits[pid])
        elif "--output-" in cmd: rows[pid] = dict(pid=pid, pkg=m[1], t0=t0, t1=exits[pid])
    I = pd.DataFrame(rows.values()).set_index("pid")
    st = db.execute("""SELECT pid, stage, count(*)*1.0/$2 cpu FROM samples JOIN stacks USING(run,stack_id) WHERE run=$1 AND kind='cpu' GROUP BY ALL""", [run, hz]).df()
    P = st.pivot_table(index="pid", columns="stage", values="cpu", fill_value=0.0)
    I = I.join(P).fillna(0.0)
    for s in STAGES:
        if s not in I: I[s] = 0.0
    lk = db.execute("SELECT pid, count(*)*1.0/$2 FROM samples WHERE run=$1 AND kind='cpu' GROUP BY pid", [run, hz]).fetchall(); lk = dict(lk)
    I["link"] = [lk.get(links[p][0], 0.0) if p in links else 0.0 for p in I.pkg]
    I["link_wall"] = [links[p][2] - links[p][1] if p in links else 0.0 for p in I.pkg]
    I["end"] = [max(r.t1, links[r.pkg][2]) if r.pkg in links else r.t1 for r in I.itertuples()]
    g = db.execute("""WITH c AS (SELECT pid, tid, ts, stage FROM samples JOIN stacks USING(run,stack_id) WHERE run=$1 AND kind='cpu')
        SELECT pid, min(ts) FILTER (stage='image: codegen')/1e9 cg0, max(ts) FILTER (stage='image: codegen')/1e9 cg1,
               count(DISTINCT tid) FILTER (stage='image: codegen' AND tid<>pid) cg_threads FROM c GROUP BY pid""", [run]).df().set_index("pid")
    I = I.join(g)
    I["cpu"] = I[STAGES].sum(axis=1); I["wall"] = I.end - I.t0; I["jll"] = I.pkg.str.endswith("_jll")
    I["before_codegen"] = np.where(I.cg0.notna(), I.cg0 - I.t0, I.t1 - I.t0)
    I["codegen_wall"] = (I.cg1 - I.cg0).fillna(0.0)
    return I.reset_index()

def graph(manifest, pkgs):
    deps = {}
    for name, es in tomllib.load(open(manifest, "rb"))["deps"].items():
        for e in es:
            d = e.get("deps", []); deps[name] = set(d)
            for ext, trig in e.get("extensions", {}).items(): deps[ext] = {name} | ({trig} if isinstance(trig, str) else set(trig))
    memo = {}
    def close(p, seen=()):
        if p in memo: return memo[p]
        out = set()
        for d in deps.get(p, ()):
            if d in seen: continue
            out.add(d); out |= close(d, seen + (p,))
        memo[p] = out; return out
    # ordering constraints between images that were actually built, ignoring self references
    return {p: {d for d in close(p) if d in pkgs and d != p} for p in pkgs}

def shard_counts(compiled):
    """package -> number of codegen shards its image was split into"""
    out = {}
    for d in glob.glob(f"{compiled}/v*/*"):
        so = sorted(glob.glob(f"{d}/*.so"), key=os.path.getsize)
        if so: out[os.path.basename(d)] = len(set(re.findall(r"\bjl_fvar_ptrs\w*", subprocess.run(["nm", so[-1]], capture_output=True, text=True).stdout)))
    return out

def simulate(jobs, deps, P, rng, policy="random", overlap=False):
    """List scheduling on P cores. job = (serial_before, [codegen shards], serial_after).
    Processes start in critical-path order. Every running job holds one core; idle cores go to a job with
    unclaimed shards: any one ("random": the jobserver is a race) or the one with the longest path below it."""
    users = {p: [] for p in jobs}; missing = {p: len(deps[p]) for p in jobs}
    for p in jobs:
        for d in deps[p]: users[d].append(p)
    direct = {p: sum(jobs[p][1]) / min(P, max(1, len(jobs[p][1]))) + jobs[p][0] + jobs[p][2] for p in jobs}
    H = {}
    for p in sorted(jobs, key=lambda q: -len(deps[q])): H[p] = direct[p] + max((H.get(u, 0.0) for u in users[p]), default=0.0)
    ready = [(-H[p], p) for p in jobs if missing[p] == 0]; heapq.heapify(ready)
    t, free, ev, seq = 0.0, P, [], 0; shards, out, main_done, order, cp = {}, {}, set(), {}, {}
    def push(dt, kind, p):
        nonlocal seq; seq += 1; heapq.heappush(ev, (t + dt, seq, kind, p))
    def finish(p):
        push(jobs[p][2], "end", p)
    while ready or ev:
        progress = True
        while progress and free > 0:
            progress = False
            # new processes start before surplus codegen threads, as in base/precompilation.jl
            open_ = [p for p in shards if shards[p]]
            pick = min(open_, key=(lambda p: -H[p]) if policy == "critical" else (lambda p: rng.random())) if open_ else None
            if ready and not (policy == "critical" and pick is not None and -H[pick] < ready[0][0]):
                _, p = heapq.heappop(ready); free -= 1; order[p] = t; progress = True; push(jobs[p][0], "serial", p)
                if overlap and jobs[p][1]:  # codegen of finished methods can start during the workload
                    shards[p] = sorted(jobs[p][1]); out[p] = len(shards[p])
            elif pick is not None:
                s = shards[pick].pop(); free -= 1; progress = True; push(s, "shard", pick)
        if not ev: break
        t, _, kind, p = heapq.heappop(ev)
        if kind == "serial":
            main_done.add(p)
            if not overlap: shards[p] = sorted(jobs[p][1]); out[p] = len(shards[p])
            if not out.get(p): finish(p)             # keeps its core for the serial tail
            elif shards[p]: push(shards[p].pop(), "shard", p)  # main thread's core becomes the first codegen thread
            else: free += 1
        elif kind == "shard":
            out[p] -= 1
            if out[p] == 0 and p in main_done: finish(p)
            elif shards[p] and policy != "critical": push(shards[p].pop(), "shard", p)
            else: free += 1
        else:
            free += 1
            for u in users[p]:
                missing[u] -= 1
                if missing[u] == 0: heapq.heappush(ready, (-H[u], u))
    return t

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("db"); ap.add_argument("run"); ap.add_argument("manifest"); ap.add_argument("--ranked"); ap.add_argument("--csv"); ap.add_argument("--sim", action="store_true"); ap.add_argument("--compiled", help="compiled/ directory of the run, for shard counts"); ap.add_argument("--reps", type=int, default=20)
    A = ap.parse_args(); db = duckdb.connect(A.db, read_only=True); I = images(db, A.run)
    wall, hz = db.execute("SELECT wall_s, hz FROM runs WHERE run=?", [A.run]).fetchone()
    if A.ranked:
        pop = {l.split("\t")[0]: int(l.split("\t")[1]) for l in open(A.ranked)}; I["downloads"] = I.pkg.map(pop)
    if A.csv: I.to_csv(A.csv, index=False)
    print(f"{A.run}: {len(I)} images ({I.jll.sum()} JLLs), wall {wall:.0f}s, CPU in image builds {I.cpu.sum():.0f}s")
    T = pd.DataFrame({"cpu_s": I[STAGES].sum(), "pct": 100 * I[STAGES].sum() / I.cpu.sum()})
    share = I[STAGES].div(I.cpu, axis=0) * 100; code = ~I.jll
    T["median pkg %"] = share[code].median(); T["p90 pkg %"] = share[code].quantile(.9); T["median JLL %"] = share[~code].median(); T["median JLL ms"] = I.loc[I.jll, STAGES].median() * 1000
    if A.ranked:
        w = I.downloads.fillna(0); T["download-weighted %"] = 100 * I[STAGES].mul(w, axis=0).sum() / (I.cpu * w).sum()
    print("\nCPU by stage\n", T.sort_values("cpu_s", ascending=False))
    # concentration, with bootstrap confidence intervals over packages
    rng = np.random.default_rng(0); X = I[STAGES].to_numpy(); B = []
    for _ in range(1000): s = X[rng.integers(0, len(X), len(X))].sum(0); B.append(100 * s / s.sum())
    lo, hi = np.percentile(B, [2.5, 97.5], axis=0); print("\n95% bootstrap CI of the stage share (%):", ", ".join(f"{s} {a:.0f}-{b:.0f}" for s, a, b in zip(STAGES, lo, hi) if b >= 1))
    c = I.cpu.sort_values(ascending=False).cumsum() / I.cpu.sum(); print(f"\nconcentration: top 10 images = {100 * c.iloc[9]:.0f}% of CPU, top 10% = {100 * c.iloc[len(c) // 10]:.0f}%, half of all CPU is in {(c < .5).sum() + 1} images")
    print("\nmost expensive images\n", I.sort_values("cpu", ascending=False).head(25)[["pkg", "wall", "cpu", "before_codegen", "codegen_wall", "cg_threads", "inference", "JIT", "load deps", "image: codegen"]].to_string(index=False))
    small = I[I.cpu < I.cpu.quantile(.25)]; print(f"\nfixed cost: cheapest quartile of images averages {small.cpu.mean() * 1000:.0f} ms CPU; x {len(I)} images = {small.cpu.mean() * len(I):.0f}s ({100 * small.cpu.mean() * len(I) / I.cpu.sum():.0f}% of all CPU)")
    if not A.sim: return
    deps = graph(A.manifest, set(I.pkg)); K = I.drop_duplicates("pkg").set_index("pkg")
    n4 = shard_counts(A.compiled) if A.compiled else {}
    per_shard = max(K["image: codegen"].get(p, 0) / n for p, n in n4.items() if n > 4) if any(n > 4 for n in n4.values()) else 13.0
    print(f"\nshards: {pd.Series(n4).value_counts().to_dict()} (count -> images); a full shard is up to {per_shard:.0f}s of CPU")
    def jobs(P, rng, scale={}):
        J = {}
        for p, r in K.iterrows():
            noise = rng.lognormal(0, 0.1); ser = noise * sum(r[s] * scale.get(s, 1.0) for s in SERIAL); w = noise * r["image: codegen"]
            # compute_image_shard_count: at least one shard per thread if there is enough work, else by maximum size
            n = max(int(np.ceil(w / per_shard)), min(P, int(w / 0.5)), 1)
            if P == 4 and p in n4: n = max(n4[p], 1)
            part = rng.dirichlet(np.full(n, 20.0)) if n > 1 else np.ones(1)  # shards are not perfectly balanced
            J[p] = (ser, list(w * scale.get("image: codegen", 1.0) * part) if w > 0.02 else [], r["link_wall"] * scale.get("link", 1.0) + 0.02)
        return J
    REPS, cores = A.reps, (4, 8, 16, 32)
    def run(P, sc={}, jll_free=False, **kw):
        out = []
        for k in range(REPS):
            J = jobs(P, np.random.default_rng(k), sc)  # same noise for every variant: paired comparison
            if jll_free: J = {p: (0.0, [], 0.0) if p.endswith("_jll") else j for p, j in J.items()}
            out.append(simulate(J, deps, P, np.random.default_rng(1000 + k), **kw))
        return np.array(out)
    base = {P: run(P) for P in cores}
    print("\nsimulated wall (s), mean +- sd:", ", ".join(f"{P} cores {v.mean():.0f}+-{v.std():.0f}" for P, v in base.items()), f"| measured on 4 cores: {wall:.0f}")
    rows = []
    for name, sc, kw in [(f"{s} 2x faster", {s: .5}, {}) for s in SERIAL + ["image: codegen", "link"]] + [
            ("codegen threads go to critical path first", {}, dict(policy="critical")), ("codegen overlaps workload", {}, dict(overlap=True)),
            ("both of the above", {}, dict(policy="critical", overlap=True)), ("JLL images free", {}, dict(jll_free=True))]:
        row = [name]
        for P in cores: g = 100 * (1 - run(P, sc, **kw) / base[P]); row.append(f"{g.mean():5.1f} +-{1.96 * g.std() / REPS ** .5:4.1f}")
        rows.append(row)
    print("\nwhat-if: % wall time saved (mean +- 95% CI of the mean), by core count\n", pd.DataFrame(rows, columns=["change"] + [f"{P} cores" for P in cores]).to_string(index=False))

if __name__ == "__main__": main()
