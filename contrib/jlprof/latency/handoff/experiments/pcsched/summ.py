#!/usr/bin/env python3
"""Summarize pcrun.py results: per environment and arm the median/min of wall, CPU, memory and chain-package seconds,
and the per-round ratio to a reference arm (runs are paired by round: the i-th run of each arm in the file).

usage: summ.py RESULTS.jsonl [--ref ARM] [--arms a,b] [--envs dev,data] [--pk] [--timeline ARM ENV [N]]
"""
import argparse, json, statistics as st, sys
from collections import defaultdict

sys.path.insert(0, __file__.rsplit("/", 1)[0])
from pcrun import CHAINS


def load(path):
    R = defaultdict(list)
    for l in open(path):
        if not l.strip(): continue
        r = json.loads(l)
        R[(r["env"], r["arm"])].append(r)
    return R


def med(x): return st.median(x) if x else float("nan")


def fmt(x, w=6, d=1): return f"{x:{w}.{d}f}" if x == x else " " * (w - 1) + "-"


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("file"); ap.add_argument("--ref", default=None)
    ap.add_argument("--arms", default=None); ap.add_argument("--envs", default=None); ap.add_argument("--pk", action="store_true")
    ap.add_argument("--timeline", nargs="+", default=None)
    A = ap.parse_args()
    R = load(A.file)
    envs = A.envs.split(",") if A.envs else sorted({e for e, _ in R}, key=lambda e: ["dev", "data", "plots"].index(e) if e in ("dev", "data", "plots") else 9)
    arms_all = []
    for (e, a) in R:
        if a not in arms_all: arms_all.append(a)
    arms = A.arms.split(",") if A.arms else arms_all
    ref = A.ref or arms[0]
    if A.timeline:
        arm, env = A.timeline[0], A.timeline[1]; n = int(A.timeline[2]) if len(A.timeline) > 2 else 0
        r = R[(env, arm)][n]
        print(f"{arm}/{env} run {n}: wall {r['wall']:.1f} cpu {r['cpu']:.1f}")
        ph = r.get("phases", {})
        print(f"  {'package':30s} {'start':>6s} {'end':>6s} {'secs':>6s} {'cpu':>6s} {'share':>5s} {'wait':>5s} {'thr':>3s} {'nice':>4s} {'incl':>6s} {'img':>6s} {'anonMB':>6s}")
        for w in r["workers"]:
            if w["kind"] != "worker" or (w["t1"] - w["t0"]) < 1.0: continue
            p = ph.get(w["pkg"], {})
            d = w["t1"] - w["t0"]
            print(f"  {w['pkg']:30s} {w['t0']:6.1f} {w['t1']:6.1f} {r['packages'].get(w['pkg'], float('nan')):6.1f} {w['cpu']:6.1f} {w['cpu'] / d:5.2f} "
                  f"{w.get('wait_all', 0):5.1f} {w['thr']:3d} {w['nice']:4d} {fmt(p.get('include', float('nan')))} {fmt(p.get('img', float('nan')))} {w['anon_mb']:6d}")
        return
    for env in envs:
        print(f"\n== {env}  (reference arm: {ref})")
        chain = CHAINS.get(env, [])
        hdr = f"{'arm':12s} {'n':>2s} {'wall med':>8s} {'min':>6s} {'vs ref':>18s} {'cpu':>6s} {'idle':>6s} {'anonMB':>6s} {'rssMB1':>6s}"
        for c in chain: hdr += f" {c[:9]:>9s}"
        print(hdr)
        base = R.get((env, ref), [])
        for arm in arms:
            rs = [r for r in R.get((env, arm), []) if r["rc"] == 0 and not r.get("errors")]
            bad = len(R.get((env, arm), [])) - len(rs)
            if not rs:
                if bad: print(f"{arm:12s} all {bad} runs failed")
                continue
            w = [r["wall"] for r in rs]
            ratio = ""
            if arm != ref and base:
                q = [r["wall"] / b["wall"] for r, b in zip(R[(env, arm)], base) if r["rc"] == 0 and b["rc"] == 0]
                if q:
                    agree = sum(1 for x in q if (x < 1) == (med(q) < 1))
                    ratio = f"{100 * (med(q) - 1):+5.1f}% [{100 * (min(q) - 1):+.0f},{100 * (max(q) - 1):+.0f}] {agree}/{len(q)}"
            line = (f"{arm:12s} {len(rs):2d} {med(w):8.1f} {min(w):6.1f} {ratio:>18s} {med([r['cpu'] for r in rs]):6.1f} "
                    f"{med([r['idle_core_s'] for r in rs]):6.1f} {med([r['peak_anon_mb'] for r in rs]):6.0f} {med([r['maxrss_kb'] / 1024 for r in rs]):6.0f}")
            for c in chain:
                v = [r["packages"][c] for r in rs if c in r["packages"]]
                line += f" {fmt(med(v), 9)}"
            if bad: line += f"  ({bad} failed)"
            print(line)
        if A.pk:
            print(f"   per chain package: seconds (include + image), CPU share of the worker, seconds its threads waited for a CPU")
            for arm in arms:
                rs = [r for r in R.get((env, arm), []) if r["rc"] == 0]
                if not rs: continue
                line = f"   {arm:10s}"
                for c in chain:
                    inc = med([r["phases"][c]["include"] for r in rs if c in r.get("phases", {})])
                    img = med([r["phases"][c]["img"] for r in rs if c in r.get("phases", {})])
                    ws = [w for r in rs for w in r["workers"] if w["pkg"] == c and w["kind"] == "worker"]
                    share = med([w["cpu"] / max(0.05, w["t1"] - w["t0"]) for w in ws]); wait = med([w.get("wait_all", 0) for w in ws])
                    line += f" | {c[:10]:10s} {fmt(inc, 5)}+{fmt(img, 4)} sh{fmt(share, 4, 2)} w{fmt(wait, 4)}"
                print(line)


if __name__ == "__main__":
    main()
