#!/usr/bin/env python3
"""Dependency graph of an environment (from its Manifest.toml) and critical-path numbers for measured per-package seconds.

usage: graph.py ENV [RESULT.jsonl BENCH [VARIANT]]     print the longest chains by measured seconds
Importable: load_graph(env) -> (deps, names); critical(deps, secs) -> dict with es/ef/ls/slack/chain.
Node names follow the precompile log as bench.py stores it: "Pkg" or "Parent>Ext".
"""
import json, os, sys, tomllib

ENVS = os.environ.get("LAT_ENVS", "/opt/jl/envs")


def load_graph(env):
    """-> deps: {node: set(direct deps as node names)} for every manifest package and every loadable extension."""
    man = tomllib.load(open(f"{ENVS}/{env}/Manifest.toml", "rb"))
    pk = {}
    for name, entries in man["deps"].items():
        e = entries[0]
        d = e.get("deps", [])
        pk[name] = dict(deps=list(d.keys()) if isinstance(d, dict) else list(d), ext=e.get("extensions", {}),
                        weak=e.get("weakdeps", {}))
    deps = {n: set(p["deps"]) & set(pk) for n, p in pk.items()}
    for n, p in pk.items():
        for ext, trig in p["ext"].items():
            trig = [trig] if isinstance(trig, str) else list(trig)
            if all(t in pk for t in trig):  # loadable in this environment
                deps[f"{n}>{ext}"] = {n, *trig}
    # an extension also needs the extensions of its dependencies to be consistent? No: only parent and triggers.
    return deps


def toposort(deps):
    seen, out = set(), []

    def visit(n, stack=()):
        if n in seen: return
        if n in stack: return  # cycle: ignore
        for d in sorted(deps.get(n, ())): visit(d, stack + (n,))
        seen.add(n); out.append(n)
    for n in sorted(deps): visit(n)
    return out


def critical(deps, secs):
    """Earliest finish with unlimited workers and each package taking secs[n] (0 if not measured).
    -> dict(order, ef, es, ls, slack, total, chain, height) ; height[n] = secs[n] + longest chain of dependents."""
    order = toposort(deps)
    w = {n: float(secs.get(n, 0.0)) for n in order}
    es, ef, pred = {}, {}, {}
    for n in order:
        best, bp = 0.0, None
        for d in deps[n]:
            if ef[d] > best: best, bp = ef[d], d
        es[n], ef[n], pred[n] = best, best + w[n], bp
    total = max(ef.values()) if ef else 0.0
    dependents = {n: [] for n in order}
    for n in order:
        for d in deps[n]: dependents[d].append(n)
    height = {}
    for n in reversed(order):
        height[n] = w[n] + max((height[c] for c in dependents[n]), default=0.0)
    lf = {n: total - (height[n] - w[n]) for n in order}
    ls = {n: lf[n] - w[n] for n in order}
    slack = {n: ls[n] - es[n] for n in order}
    end = max(order, key=lambda n: ef[n]) if order else None
    chain = []
    while end is not None:
        chain.append(end); end = pred[end]
    chain.reverse()
    return dict(order=order, es=es, ef=ef, ls=ls, slack=slack, total=total, chain=chain, height=height, dependents=dependents, w=w)


def transitive_dependents(deps):
    order = toposort(deps)
    dependents = {n: set() for n in order}
    for n in order:
        for d in deps[n]: dependents[d].add(n)
    td = {}
    for n in reversed(order):
        s = set()
        for c in dependents[n]: s |= {c} | td[c]
        td[n] = s
    return td


if __name__ == "__main__":
    env = sys.argv[1]
    deps = load_graph(env)
    print(f"{env}: {len(deps)} nodes")
    if len(sys.argv) > 3:
        variant = sys.argv[4] if len(sys.argv) > 4 else None
        rows = [json.loads(l) for l in open(sys.argv[2])]
        rows = [r for r in rows if r["bench"] == sys.argv[3] and r["rc"] == 0 and (variant is None or r["variant"] == variant)]
        for r in rows:
            secs = r["packages"]
            missing = [k for k in secs if k not in deps]
            c = critical(deps, secs)
            print(f"  wall {r['wall']:.1f}s cpu {r['user'] + r['sys']:.1f}s  images {len(secs)}  unlimited-worker bound {c['total']:.1f}s"
                  + (f"  NOT IN GRAPH: {missing}" if missing else ""))
            print("  critical chain: " + " -> ".join(f"{n} {c['w'][n]:.1f}" for n in c["chain"] if c["w"][n] >= 0.05))
            near = sorted((n for n in c["order"] if c["w"][n] >= 1.0), key=lambda n: c["slack"][n])
            print("  packages >= 1 s by slack (s):")
            for n in near[:30]:
                print(f"    {n:40s} secs {c['w'][n]:6.1f}  es {c['es'][n]:6.1f}  slack {c['slack'][n]:6.1f}  height {c['height'][n]:6.1f}")
