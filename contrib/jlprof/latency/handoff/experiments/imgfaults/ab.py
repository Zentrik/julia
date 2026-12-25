#!/usr/bin/env python3
"""Interleaved A/B runs of shell commands in ONE process, to be started under the machine lock:

    /opt/jl/bin/excl python3 ab.py [-n ROUNDS] [-w WARMUP] [-o OUT.jsonl] [--budget SEC] [--drop-caches] LABEL=COMMAND ...

Every round runs each command once, in rotating order. Per run: wall time, and from the rusage of the
child: user, sys, minflt, majflt, maxrss, inblock; plus every `@@ name value` line the command prints.
Unlike /opt/jl/bin/abrun this does not take the lock per run (the lock is contended; one acquisition per
batch is what works), so it MUST run under `excl`. Summary: median, min, n per label and metric, and the
median of the per-round paired differences against the first label with a bootstrap 95% interval.
"""
import argparse, json, os, random, statistics, subprocess, sys, time

ap = argparse.ArgumentParser()
ap.add_argument("-n", type=int, default=7); ap.add_argument("-w", type=int, default=1)
ap.add_argument("-o", default=None); ap.add_argument("--budget", type=float, default=780.0)
ap.add_argument("--drop-caches", action="store_true"); ap.add_argument("--show", default=None, help="comma list of metrics to print (default all)")
ap.add_argument("cmds", nargs="+")
A = ap.parse_args()
cmds = []
for c in A.cmds:
    k, v = c.split("=", 1); cmds.append((k, v))
out = open(A.o, "a") if A.o else None
R = {k: [] for k, _ in cmds}  # label -> list of dicts (one per recorded round, None if failed)
t_start = time.monotonic()


def run_ru(k, v):
    """run with rusage of exactly this child (and its waited-for descendants)"""
    if A.drop_caches:
        subprocess.run("sync; echo 3 > /proc/sys/vm/drop_caches", shell=True, check=True)
    rfd, wfd = os.pipe()
    t0 = time.monotonic()
    pid = os.fork()
    if pid == 0:
        os.close(rfd); os.dup2(wfd, 1); devnull = os.open(os.devnull, os.O_RDWR); os.dup2(devnull, 0)
        errf = os.open("/tmp/claude-0/s/846713419066/scratchpad/proto/imgfaults/raw/last_stderr.txt", os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o644)
        os.dup2(errf, 2); os.setsid()
        os.execv("/bin/sh", ["sh", "-c", v])
    os.close(wfd); chunks = []
    while True:
        b = os.read(rfd, 65536)
        if not b: break
        chunks.append(b)
    os.close(rfd)
    _, status, ru = os.wait4(pid, 0)
    wall = time.monotonic() - t0
    rc = os.waitstatus_to_exitcode(status)
    m = dict(wall=wall, user=ru.ru_utime, sys=ru.ru_stime, cpu=ru.ru_utime + ru.ru_stime, minflt=ru.ru_minflt, majflt=ru.ru_majflt,
             maxrss_mb=ru.ru_maxrss / 1024, inblock=ru.ru_inblock)
    for l in b"".join(chunks).decode("utf-8", "replace").splitlines():
        f = l.split()
        if len(f) == 3 and f[0] == "@@":
            try: m[f[1]] = float(f[2])
            except ValueError: pass
    return rc, m


done_rounds = 0
for rnd in range(A.w + A.n):
    if rnd > A.w and time.monotonic() - t_start > A.budget:
        print(f"budget reached after {done_rounds} recorded rounds", file=sys.stderr); break
    order = cmds[rnd % len(cmds):] + cmds[:rnd % len(cmds)]
    row = {}
    for k, v in order:
        rc, m = run_ru(k, v)
        if rc != 0:
            err = open("/tmp/claude-0/s/846713419066/scratchpad/proto/imgfaults/raw/last_stderr.txt", errors="replace").read()[-400:]
            print(f"[{k}] exit {rc}: {err!r}", file=sys.stderr); row[k] = None
        else:
            row[k] = m
    if rnd >= A.w:
        done_rounds += 1
        for k, _ in cmds:
            R[k].append(row[k])
            if out and row[k] is not None: out.write(json.dumps({"label": k, "round": rnd - A.w, **row[k]}) + "\n")
        if out: out.flush()

base = cmds[0][0]
names = []
for k, _ in cmds:
    for r in R[k]:
        for a in (r or {}):
            if a not in names: names.append(a)
show = A.show.split(",") if A.show else names
rng = random.Random(1)
print(f"rounds recorded: {done_rounds}; total time {time.monotonic() - t_start:.0f}s; first label is the reference")
for a in names:
    if a not in show: continue
    print(f"-- {a}")
    for k, _ in cmds:
        x = [r[a] for r in R[k] if r is not None and a in r]
        if not x: print(f"  {k:10s} (no data)"); continue
        md = statistics.median(x)
        line = f"  {k:10s} median {md:12.4f}  min {min(x):12.4f}  max {max(x):12.4f}  n={len(x)}"
        if k != base:
            d = [r[a] - b[a] for r, b in zip(R[k], R[base]) if r is not None and b is not None and a in r and a in b]
            bm = statistics.median([b[a] for b in R[base] if b is not None and a in b]) if any(b is not None and a in b for b in R[base]) else None
            if d and bm:
                boots = sorted(statistics.median(rng.choices(d, k=len(d))) for _ in range(2000))
                lo, hi = boots[49], boots[1949]
                line += f"   paired diff median {statistics.median(d):+10.4f} [{lo:+.4f}, {hi:+.4f}]  = {100 * statistics.median(d) / bm:+6.1f}% [{100 * lo / bm:+.1f}, {100 * hi / bm:+.1f}]"
        print(line)
