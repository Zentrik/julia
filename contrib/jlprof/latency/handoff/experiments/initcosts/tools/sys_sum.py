#!/usr/bin/env python3
"""Per-start syscall counts and time from a jlprof run directory (exact counters from the kernel side, no ptrace).
usage: sys_sum.py RUNDIR"""
import re, sys, collections
d = sys.argv[1]
NR = {}
for l in open("/usr/include/x86_64-linux-gnu/asm/unistd_64.h"):
    m = re.match(r"#define __NR_(\w+) (\d+)", l)
    if m: NR[int(m[2])] = m[1]
jl = set()
for l in open(f"{d}/procs.tsv"):
    pid, ts, cmd = l.rstrip("\n").split("\t")
    if "/bin/julia" in cmd.split(" ")[0] or "/tools/jl_" in cmd.split(" ")[0]: jl.add(int(pid))
n = len(jl)
cnt, ns, err = collections.Counter(), collections.Counter(), collections.Counter()
for l in open(f"{d}/syscalls.tsv"):
    pid, nr, c, t, rs, e = map(int, l.split("\t"))
    if pid in jl: k = NR.get(nr, str(nr)); cnt[k] += c; ns[k] += t; err[k] += e
print(f"{n} julia processes; per start: {sum(cnt.values()) / n:.1f} syscalls, {sum(ns.values()) / n / 1e3:.1f} us in syscalls")
print(f"{'syscall':18s} {'calls':>7s} {'errors':>7s} {'us':>9s} {'us/call':>8s}")
for k, t in ns.most_common(30):
    print(f"{k:18s} {cnt[k] / n:7.2f} {err[k] / n:7.2f} {t / n / 1e3:9.1f} {t / cnt[k] / 1e3:8.2f}")
