#!/usr/bin/env python3
"""Summarize bench.py results.
usage: report.py RESULTS.jsonl... [--filter REGEX] [--ab BASE,NEW] [--metric M] [--clean F] [--md]
Without --ab: one row per benchmark and variant (median, min, spread, and the phases of a run).
With --ab: NEW against BASE for every benchmark both have. Runs are paired by round (bench.py runs both variants back to
back in each round): the change is the median of the per-round ratios, with a bootstrap 95% interval over rounds, and
"agree" counts the rounds in which NEW was faster. With at least 5 rounds, a change is marked * when the interval
excludes zero, and ** when in addition every round agrees in direction. Benchmarks without pairs fall back to the ratio
of medians.
--clean F leaves out runs during which other tasks waited for a CPU for more than the fraction F of the run's wall time."""
import argparse, collections, json, random, re, statistics as st, sys

def med(x): return st.median(x) if x else float("nan")

def load(files, rx, clean=None):
    R = collections.defaultdict(list); dropped = 0
    for f in files:
        for l in open(f):
            r = json.loads(l); r["_file"] = f
            if r.get("rc") != 0 or not re.search(rx, r["bench"]): continue
            if clean is not None and r.get("psi_cpu_us", 0) > clean * 1e6 * r["wall"] and r.get("cat") != "precompile": dropped += 1; continue
            R[(r["bench"], r["variant"])].append(r)
    if dropped: print(f"({dropped} disturbed runs left out)", file=sys.stderr)
    return R

def metrics(r):
    """the headline number of a run, and its parts"""
    m = {"wall": r["wall"], "cpu": r["user"] + r["sys"], "rss_mb": r["maxrss_kb"] / 1024}
    if "sections" in r:
        m["startup"] = r["startup"]; m["exit"] = r["exit"]
        for k, x in r["sections"].items():
            m[k] = x["wall"]; m[k + ".compile"] = x["compile"]; m[k + ".gc"] = x["gc"]
            if x.get("recompile"): m[k + ".recompile"] = x["recompile"]
    if "prompt" in r:
        m["prompt"] = r["prompt"]; m["exit"] = r["exit"]
        for k, x in r["steps"].items(): m[k] = x
        if r["steps"]: m["ready"] = r["total"]
    return m

def boot(a, b, n=2000):
    rnd = random.Random(1); out = []
    for _ in range(n):
        x = [rnd.choice(a) for _ in a]; y = [rnd.choice(b) for _ in b]
        out.append(med(y) / med(x))
    out.sort(); return out[int(0.025 * n)], out[int(0.975 * n)]

def paired(ra, rb, k):
    """per-round ratios NEW/BASE of metric k for rounds that both variants have (same file tag and round number)"""
    A = {(r.get("tag"), r["rep"], r.get("_file")): metrics(r) for r in ra}; out = []
    for r in rb:
        m = A.get((r.get("tag"), r["rep"], r.get("_file"))); n = metrics(r)
        if m and k in m and k in n and m[k] > 0: out.append(n[k] / m[k])
    return out

def boot1(x, n=2000):
    rnd = random.Random(1); out = sorted(med([rnd.choice(x) for _ in x]) for _ in range(n))
    return out[int(0.025 * n)], out[int(0.975 * n)]

def main():
    ap = argparse.ArgumentParser(); ap.add_argument("files", nargs="+"); ap.add_argument("--filter", default=""); ap.add_argument("--ab"); ap.add_argument("--md", action="store_true")
    ap.add_argument("--metric", default=None, help="compare this metric instead of each benchmark's default")
    ap.add_argument("--clean", type=float, default=None, help="leave out runs where tasks waited for a CPU for more than this fraction of the wall time")
    A = ap.parse_args(); R = load(A.files, A.filter, A.clean)
    sep = " | " if A.md else "  "
    def row(cells):
        print(("| " if A.md else "") + sep.join(cells) + (" |" if A.md else ""))
    if A.ab:
        a, b = A.ab.split(","); row([f"{'benchmark':38s}", f"{'metric':8s}", f"{a:>9s}", f"{b:>9s}", f"{'change':>8s}", f"{'95% interval':>18s}", f"{'agree':>6s}", "n"])
        if A.md: row(["---"] * 8)
        for bench in sorted({k[0] for k in R}):
            if (bench, a) not in R or (bench, b) not in R: continue
            ma = [metrics(r) for r in R[(bench, a)]]; mb = [metrics(r) for r in R[(bench, b)]]
            keys = [A.metric] if A.metric else ["wall"] + [k for k in ma[0] if k in ("startup", "load", "first", "prompt", "ready")]
            for k in keys:
                x = [m[k] for m in ma if k in m]; y = [m[k] for m in mb if k in m]
                if not x or not y or med(x) <= 0: continue
                pr = paired(R[(bench, a)], R[(bench, b)], k)
                if len(pr) > 2:
                    lo, hi = boot1(pr); ch = med(pr); nf = sum(1 for q in pr if q < 1); agree = f"{nf}/{len(pr)}"
                    flag = "" if len(pr) < 5 or not (hi < 1 or lo > 1) else (" **" if nf in (0, len(pr)) else " *")
                else:
                    lo, hi = boot(x, y) if min(len(x), len(y)) > 2 else (float("nan"), float("nan")); ch = med(y) / med(x); agree = "-"
                    flag = "" if not (lo == lo) else (" *" if hi < 1 or lo > 1 else "")
                row([f"{bench:38s}", f"{k:8s}", f"{med(x):9.3f}", f"{med(y):9.3f}", f"{100 * (ch - 1):+7.1f}%", f"{100 * (lo - 1):+6.1f}..{100 * (hi - 1):+6.1f}%{flag:3s}", f"{agree:>6s}", f"{len(x)}/{len(y)}"])
        return
    row([f"{'benchmark':38s}", f"{'variant':8s}", " n", f"{'median':>8s}", f"{'min':>8s}", f"{'spread':>7s}", f"{'cpu':>8s}", f"{'rss MB':>7s}", "parts (median seconds)"])
    if A.md: row(["---"] * 9)
    for (bench, v), rs in sorted(R.items()):
        ms = [metrics(r) for r in rs]; w = [m["wall"] for m in ms]
        parts = []
        for k in ms[0]:
            if k in ("wall", "cpu", "rss_mb"): continue
            x = med([m[k] for m in ms if k in m])
            if k.endswith((".gc", ".recompile")) and x < 0.01: continue
            parts.append(f"{k}={x:.3f}")
        if "n_images" in rs[0]: parts.append(f"images={rs[0]['n_images']}")
        spread = (max(w) - min(w)) / med(w) if len(w) > 1 else 0
        row([f"{bench:38s}", f"{v:8s}", f"{len(w):2d}", f"{med(w):8.3f}", f"{min(w):8.3f}", f"{100 * spread:6.0f}%", f"{med([m['cpu'] for m in ms]):8.3f}", f"{med([m['rss_mb'] for m in ms]):7.0f}", " ".join(parts)])

if __name__ == "__main__":
    main()
