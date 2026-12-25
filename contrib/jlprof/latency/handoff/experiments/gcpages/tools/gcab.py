#!/usr/bin/env python3
"""Summaries of gcrun.py results.
usage: gcab.py OUT.jsonl... [--cell REGEX] [--bench REGEX] [--metrics m1,m2,...] [--md]
           --table                 medians (min) per cell, benchmark and variant
           --ab BASE,NEW[;BASE,NEW...]   paired by round: median of the per-round ratios NEW/BASE, bootstrap 95% interval,
                                   rounds in which NEW was lower, and the median of the per-round differences
Metrics: wall cpu user sys minflt majflt rss_mb, section names of phased benchmarks (startup load first second exit and
first.compile first.gc ...), and from JULIA_GC_PAGESTATS of the process that took the most never-used pool pages:
fresh (never-used 16 KiB pages taken) fresh_mb fault_ms (time in MADV_POPULATE_WRITE plus timed first touches)
lazily freed populate_calls p_minflt p_rss_mb p_cpu p_sys; all_fresh all_fault_ms all_minflt: sums over all processes of the run.
"""
import argparse, collections, json, random, re, statistics as st, sys


def med(x): return st.median(x) if x else float("nan")


def metrics(r):
    m = {"wall": r["wall"], "cpu": r["user"] + r["sys"], "user": r["user"], "sys": r["sys"], "minflt": r["minflt"], "majflt": r["majflt"],
         "rss_mb": r["maxrss_kb"] / 1024}
    if "sections" in r:
        m["startup"] = r["startup"]; m["exit"] = r["exit"]
        for k, x in r["sections"].items():
            m[k] = x["wall"]; m[k + ".compile"] = x["compile"]; m[k + ".gc"] = x["gc"]; m[k + ".alloc_mb"] = x["alloc_mb"]
    pg = r.get("pg")
    if pg:
        m.update(fresh=pg["fresh"], fresh_mb=pg["fresh"] * 16 / 1024, fault_ms=pg["fault_ns"] / 1e6, lazily=pg["lazily"], freed=pg["freed"],
                 populate_calls=pg["populate_calls"], p_minflt=pg["minflt"], p_rss_mb=pg["maxrss_kb"] / 1024,
                 p_cpu=(pg["utime_us"] + pg["stime_us"]) / 1e6, p_sys=pg["stime_us"] / 1e6, lazily_left=pg["lazily_left"], blocks=pg["blocks"])
        if pg["fresh"]: m["ns_per_page"] = pg["fault_ns"] / pg["fresh"]
        a = r["pg_all"]; m.update(all_fresh=a["fresh"], all_fault_ms=a["fault_ns"] / 1e6, all_minflt=a["minflt"], nproc=r["pg_nproc"])
    return m


def boot1(x, n=2000):
    rnd = random.Random(1); out = sorted(med([rnd.choice(x) for _ in x]) for _ in range(n))
    return out[int(0.025 * n)], out[int(0.975 * n)]


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("files", nargs="+"); ap.add_argument("--cell", default=""); ap.add_argument("--bench", default="")
    ap.add_argument("--metrics", default="wall,cpu,sys,minflt,rss_mb"); ap.add_argument("--ab"); ap.add_argument("--table", action="store_true")
    ap.add_argument("--md", action="store_true"); ap.add_argument("--clean", type=float, default=None)
    A = ap.parse_args(); R = collections.defaultdict(dict); bad = 0
    for f in A.files:
        for l in open(f):
            r = json.loads(l)
            if not re.search(A.cell, r["cell"]) or not re.search(A.bench, r["bench"]): continue
            if r.get("rc") != 0: bad += 1; continue
            if A.clean is not None and r.get("psi_cpu_us", 0) > A.clean * 1e6 * r["wall"] and r["cat"] != "precompile": continue
            R[(r["cell"], r["bench"], r["variant"])][r["rep"]] = metrics(r)
    if bad: print(f"({bad} failed runs left out)", file=sys.stderr)
    M = A.metrics.split(","); sep = " | " if A.md else "  "
    def row(c): print(("| " if A.md else "") + sep.join(c) + (" |" if A.md else ""))
    def fmt(x): return f"{x:10.0f}" if abs(x) >= 1000 else (f"{x:10.1f}" if abs(x) >= 100 else f"{x:10.3f}")
    if A.table or not A.ab:
        row([f"{'cell':10s}", f"{'benchmark':22s}", f"{'variant':11s}", " n"] + [f"{m + ' med (min)':>22s}" for m in M])
        if A.md: row(["---"] * (4 + len(M)))
        for (cell, b, v), runs in sorted(R.items()):
            cells = []
            for m in M:
                x = [q[m] for q in runs.values() if m in q]
                cells.append(f"{fmt(med(x))} ({fmt(min(x)).strip():>9s})" if x else f"{'-':>22s}")
            row([f"{cell:10s}", f"{b:22s}", f"{v:11s}", f"{len(runs):2d}"] + cells)
        return
    for pair in A.ab.split(";"):
        a, b = pair.split(",")
        row([f"{'cell':10s}", f"{'benchmark':22s}", f"{'metric':10s}", f"{a:>10s}", f"{b:>10s}", f"{'change':>8s}", f"{'95% interval':>18s}", f"{'lower':>6s}", f"{'diff':>10s}"])
        if A.md: row(["---"] * 9)
        for (cell, bn) in sorted({k[:2] for k in R}):
            ra, rb = R.get((cell, bn, a)), R.get((cell, bn, b))
            if not ra or not rb: continue
            for m in M:
                reps = sorted(k for k in ra if k in rb and m in ra[k] and m in rb[k])
                if not reps: continue
                x = [ra[k][m] for k in reps]; y = [rb[k][m] for k in reps]
                pr = [q / p for p, q in zip(x, y) if p > 0]; df = [q - p for p, q in zip(x, y)]
                if len(pr) > 2:
                    lo, hi = boot1(pr); nf = sum(1 for q in pr if q < 1)
                    flag = "" if len(pr) < 5 or not (hi < 1 or lo > 1) else (" **" if nf in (0, len(pr)) else " *")
                    ci = f"{100 * (lo - 1):+6.1f}..{100 * (hi - 1):+6.1f}%{flag:3s}"
                else:
                    nf = sum(1 for q in pr if q < 1); ci = f"{'':>18s}"
                ch = f"{100 * (med(pr) - 1):+7.1f}%" if pr else f"{'':>8s}"
                row([f"{cell:10s}", f"{bn:22s}", f"{m:10s}", fmt(med(x)), fmt(med(y)), ch, ci, f"{nf}/{len(pr)}", fmt(med(df))])


if __name__ == "__main__":
    main()
