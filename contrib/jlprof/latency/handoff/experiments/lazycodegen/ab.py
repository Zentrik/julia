#!/usr/bin/env python3
"""Interleaved A/B timing of commands in ONE hold of the machine lock (start under /opt/jl/bin/excl).

usage: /opt/jl/bin/excl python3 ab.py [-n ROUNDS] [-w WARMUP] [-o OUT.jsonl] [--ok-rc N] LABEL=COMMAND ...

Like /opt/jl/bin/abrun (rotating order, median/min/spread of wall, CPU), plus peak RSS and page faults
of each command (wait4 rusage of the shell that runs it and its children)."""
import argparse, json, os, statistics, subprocess, sys, time

ap = argparse.ArgumentParser()
ap.add_argument("-n", type=int, default=7); ap.add_argument("-w", type=int, default=1); ap.add_argument("-o", default=None)
ap.add_argument("--ok-rc", type=int, action="append", default=[0]); ap.add_argument("--budget", type=float, default=600.0)
ap.add_argument("cmds", nargs="+")
A = ap.parse_args()
cmds = [c.split("=", 1) for c in A.cmds]
R = {k: [] for k, _ in cmds}; out = open(A.o, "a") if A.o else None; T0 = time.monotonic()


def busy(dt=0.1):
    def snap():
        f = [int(x) for x in open("/proc/stat").readline().split()[1:9]]
        return sum(f), f[3] + f[4]
    t0, i0 = snap(); time.sleep(dt); t1, i1 = snap()
    return (os.cpu_count() or 1) * (1 - (i1 - i0) / max(1, t1 - t0))


def run(k, v, record):
    t0 = time.monotonic()
    while time.monotonic() - t0 < 30 and busy() >= 0.35: time.sleep(0.5)
    t = time.monotonic()
    p = subprocess.Popen(v, shell=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    _, st, ru = os.wait4(p.pid, 0); wall = time.monotonic() - t; p.returncode = os.waitstatus_to_exitcode(st)
    if p.returncode not in A.ok_rc:
        print(f"[{k}] exit {p.returncode}", file=sys.stderr); return
    m = dict(label=k, wall=wall, cpu=ru.ru_utime + ru.ru_stime, rss_mb=ru.ru_maxrss / 1024, minflt=ru.ru_minflt, majflt=ru.ru_majflt)
    if record:
        R[k].append(m)
        if out: out.write(json.dumps(m) + "\n"); out.flush()


for rnd in range(A.w + A.n):
    if rnd >= A.w and time.monotonic() - T0 > A.budget: break
    k = rnd % len(cmds)
    for label, c in cmds[k:] + cmds[:k]: run(label, c, rnd >= A.w)
print(f"{'label':14s} {'n':>3s} {'wall med':>9s} {'min':>8s} {'spread':>7s} {'cpu med':>8s} {'rss MB':>7s} {'minflt':>7s}")
for k, _ in cmds:
    ms = R[k]
    if not ms: print(f"{k:14s}   0"); continue
    w = sorted(m["wall"] for m in ms); med = statistics.median
    print(f"{k:14s} {len(w):3d} {1000 * med(w):8.1f}ms {1000 * w[0]:6.1f}ms {100 * (w[-1] - w[0]) / med(w):6.0f}% "
          f"{1000 * med([m['cpu'] for m in ms]):6.1f}ms {med([m['rss_mb'] for m in ms]):7.1f} {med([m['minflt'] for m in ms]):7.0f}")
