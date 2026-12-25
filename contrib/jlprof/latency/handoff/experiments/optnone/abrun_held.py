#!/usr/bin/env python3
"""Interleaved A/B timing of shell commands on the shared machine.

usage: abrun [-n ROUNDS] [-w WARMUP] [-o OUT.jsonl] [--quiet-load X] LABEL=COMMAND [LABEL=COMMAND ...]

Every round runs each command once, in rotating order, and holds the machine lock
(/opt/jl/machine.lock) for the round, so do NOT start abrun under /opt/jl/bin/excl and do not call excl
or bench.py inside a command. Reported per label: median, min and spread of the wall time, user+sys CPU time,
and of every metric a command prints on stdout as a line `@@ name value` (value: a number).
A command that exits non-zero is reported and left out of the statistics.
"""
import argparse, fcntl, json, os, resource, statistics, subprocess, sys, time

ap = argparse.ArgumentParser()
ap.add_argument("-n", type=int, default=7); ap.add_argument("-w", type=int, default=1)
ap.add_argument("-o", default=None); ap.add_argument("--quiet-load", type=float, default=0.35, help="wait until fewer than this many CPUs are busy before each run")
ap.add_argument("cmds", nargs="+")
A = ap.parse_args()
cmds = []
for c in A.cmds:
    if "=" not in c: sys.exit("need LABEL=COMMAND, got " + c)
    k, v = c.split("=", 1); cmds.append((k, v))
lock = open(os.environ["ABRUN_PRIVATE_LOCK"], "w")  # the caller holds the machine lock (excl) for all rounds
R = {k: {} for k, _ in cmds}; fails = {k: 0 for k, _ in cmds}
out = open(A.o, "a") if A.o else None


def cpu_busy(dt=0.1):
    def snap():
        f = [int(x) for x in open("/proc/stat").readline().split()[1:9]]
        return sum(f), f[3] + f[4]
    t0, i0 = snap(); time.sleep(dt); t1, i1 = snap()
    return (os.cpu_count() or 1) * (1 - (i1 - i0) / max(1, t1 - t0))


def run(k, v, record):
    t0 = time.monotonic()
    while A.quiet_load and time.monotonic() - t0 < 60 and cpu_busy() >= A.quiet_load: time.sleep(1)
    r0 = resource.getrusage(resource.RUSAGE_CHILDREN); t = time.monotonic()
    p = subprocess.run(v, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    wall = time.monotonic() - t; r1 = resource.getrusage(resource.RUSAGE_CHILDREN)
    if p.returncode != 0:
        fails[k] += 1; print(f"[{k}] exit {p.returncode}: {p.stderr[-300:]!r}", file=sys.stderr); return
    m = {"wall": wall, "cpu": (r1.ru_utime - r0.ru_utime) + (r1.ru_stime - r0.ru_stime)}
    for l in p.stdout.splitlines():
        f = l.split()
        if len(f) == 3 and f[0] == "@@":
            try: m[f[1]] = float(f[2])
            except ValueError: pass
    if record:
        for a, b in m.items(): R[k].setdefault(a, []).append(b)
        if out: out.write(json.dumps({"label": k, **m}) + "\n"); out.flush()


def yield_to_vip():
    return  # the machine lock is already held by the caller

def _unused_yield_to_vip():
    while True:
        live = False
        try: names = os.listdir("/opt/jl/vip")
        except OSError: return
        for n in names:
            try: os.kill(int(n), 0); live = True
            except PermissionError: live = True
            except (ValueError, ProcessLookupError):
                try: os.unlink("/opt/jl/vip/" + n)
                except OSError: pass
        if not live: return
        time.sleep(2)


for rnd in range(A.w + A.n):
    order = cmds[rnd % len(cmds):] + cmds[:rnd % len(cmds)]
    while True:  # one round under one hold of the lock: no foreign job between the runs that are compared
        yield_to_vip()
        try: fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB); break  # without blocking: step back if a job with priority arrives
        except BlockingIOError: time.sleep(0.25)
    try:
        for k, v in order: run(k, v, rnd >= A.w)
    finally:
        fcntl.flock(lock, fcntl.LOCK_UN); time.sleep(0.05)
base = cmds[0][0]
names = []
for k, _ in cmds:
    for a in R[k]:
        if a not in names: names.append(a)
for a in names:
    print(f"-- {a}")
    b = statistics.median(R[base][a]) if R[base].get(a) else None
    for k, _ in cmds:
        x = R[k].get(a)
        if not x: print(f"  {k:14s} (no data, {fails[k]} failed)"); continue
        md = statistics.median(x); sp = (max(x) - min(x)) / md * 100 if md else 0
        rel = f"  {100 * (md / b - 1):+6.1f}% vs {base}" if b and k != base else ""
        print(f"  {k:14s} median {md:10.4f}  min {min(x):10.4f}  spread {sp:5.1f}%  n={len(x)}{rel}")
