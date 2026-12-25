#!/usr/bin/env python3
"""Interleaved A/B timing of shell commands, several comparisons in ONE hold of the machine lock.

usage: /opt/jl/bin/excl python3 abx.py SPEC.json OUT.jsonl [--budget SECONDS]

Same measurement as /opt/jl/bin/abrun (one process at a time, rotating order, wall, CPU, `@@ name value`
lines), but it does not take the lock itself: start it under /opt/jl/bin/excl, so that a whole batch waits
for the lock once instead of once per run. SPEC.json: [{"name": G, "n": rounds, "w": warmup rounds,
"cmds": {LABEL: COMMAND, ...}}, ...]. No new round is started after --budget seconds (default 600), so
the lock is never held much longer; the summary reports the rounds actually done.
"""
import json, os, resource, statistics, subprocess, sys, time

spec = json.load(open(sys.argv[1])); outp = sys.argv[2]
budget = float(sys.argv[sys.argv.index("--budget") + 1]) if "--budget" in sys.argv else 600.0
T0 = time.monotonic()
out = open(outp, "a")


def cpu_busy(dt=0.1):
    def snap():
        f = [int(x) for x in open("/proc/stat").readline().split()[1:9]]
        return sum(f), f[3] + f[4]
    t0, i0 = snap(); time.sleep(dt); t1, i1 = snap()
    return (os.cpu_count() or 1) * (1 - (i1 - i0) / max(1, t1 - t0))


def run(g, k, v, record, R, fails):
    t0 = time.monotonic()
    while time.monotonic() - t0 < 30 and cpu_busy() >= 0.35: time.sleep(0.5)
    busy = cpu_busy()
    r0 = resource.getrusage(resource.RUSAGE_CHILDREN); t = time.monotonic()
    p = subprocess.run(v, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    wall = time.monotonic() - t; r1 = resource.getrusage(resource.RUSAGE_CHILDREN)
    if p.returncode != 0:
        fails[k] += 1; print(f"[{g}/{k}] exit {p.returncode}: {p.stderr[-400:]!r}", file=sys.stderr); return
    m = {"wall": wall, "cpu": (r1.ru_utime - r0.ru_utime) + (r1.ru_stime - r0.ru_stime), "maxrss_mb": r1.ru_maxrss / 1024}
    for l in p.stdout.splitlines():
        f = l.split()
        if len(f) == 3 and f[0] == "@@":
            try: m[f[1]] = float(f[2])
            except ValueError: pass
    if record:
        for a, b in m.items(): R[k].setdefault(a, []).append(b)
        out.write(json.dumps({"group": g, "label": k, "busy_before": round(busy, 2), **m}) + "\n"); out.flush()


for G in spec:
    g, cmds = G["name"], list(G["cmds"].items())
    R = {k: {} for k, _ in cmds}; fails = {k: 0 for k, _ in cmds}
    done = 0
    for rnd in range(G.get("w", 1) + G["n"]):
        if time.monotonic() - T0 > budget: break
        order = cmds[rnd % len(cmds):] + cmds[:rnd % len(cmds)]
        for k, v in order: run(g, k, v, rnd >= G.get("w", 1), R, fails)
        if rnd >= G.get("w", 1): done += 1
    print(f"==== {g}  (rounds done: {done} of {G['n']})")
    base = cmds[0][0]; names = []
    for k, _ in cmds:
        for a in R[k]:
            if a not in names: names.append(a)
    for a in names:
        if a == "maxrss_mb": continue  # RUSAGE_CHILDREN maxrss is a running maximum over all children: not per run
        print(f"-- {a}")
        b = statistics.median(R[base][a]) if R[base].get(a) else None
        for k, _ in cmds:
            x = R[k].get(a)
            if not x: print(f"  {k:10s} (no data, {fails[k]} failed)"); continue
            md = statistics.median(x); sp = (max(x) - min(x)) / md * 100 if md else 0
            rel = f"  {100 * (md / b - 1):+7.1f}% vs {base}" if b and k != base else ""
            print(f"  {k:10s} median {md:11.4f}  min {min(x):11.4f}  max {max(x):11.4f}  spread {sp:5.1f}%  n={len(x)}{rel}")
    sys.stdout.flush()
print(f"batch took {time.monotonic() - T0:.0f} s")
