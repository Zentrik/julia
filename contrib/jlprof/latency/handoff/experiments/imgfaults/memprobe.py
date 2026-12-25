#!/usr/bin/env python3
"""memprobe.py NPROC LABEL=COMMAND ...   (run under /opt/jl/bin/excl)

For each LABEL: start NPROC copies of COMMAND at the same time. COMMAND must print a line "ready" when it has
loaded what it loads and then stay alive (sleep). When all are ready, read /proc/PID/smaps of each and report,
summed over the processes, in MiB:
  whole process:          Rss, Pss, Private_Dirty, Private_Clean, Shared_Clean, Anonymous, AnonHugePages
  package image heaps:    the same, for mappings inside the reserved 64 GiB package image range
  system image heap:      the same, for the mapping(s) of sys.so.ji at 0x400000000000 (file-backed and anonymous parts)
Pss divides a shared page by the number of processes that map it, so the Pss total is the memory the group really uses.
"""
import os, re, select, signal, subprocess, sys, time

KEYS = ["Rss", "Pss", "Private_Dirty", "Private_Clean", "Shared_Clean", "Shared_Dirty", "Anonymous", "AnonHugePages"]
SYS_BASE = 0x400000000000


def smaps(pid):
    vmas = []; cur = None
    for l in open(f"/proc/{pid}/smaps"):
        m = re.match(r"^([0-9a-f]+)-([0-9a-f]+) (\S+) \S+ \S+ \S+\s*(.*)$", l)
        if m:
            cur = dict(a=int(m[1], 16), b=int(m[2], 16), perm=m[3], name=m[4].strip()); vmas.append(cur); continue
        k, _, v = l.partition(":"); v = v.split()
        if v and v[0].isdigit(): cur[k] = int(v[0])
    return vmas


def classify(vmas):
    # the package image range: the 64 GiB PROT_NONE reservation, of which the largest piece is left at the end
    res = [v for v in vmas if v["perm"].startswith("---") and not v["name"] and v["b"] - v["a"] > (1 << 34)]
    lo = hi = 0
    if res:
        hi = max(v["b"] for v in res); lo = hi - (1 << 36) - (1 << 21)
    tot = {g: {k: 0 for k in KEYS} for g in ("all", "pkgheap", "sysheap")}
    n_pkg = 0
    for v in vmas:
        groups = ["all"]
        if lo <= v["a"] < hi and not v["perm"].startswith("---"): groups.append("pkgheap"); n_pkg += 1
        if SYS_BASE <= v["a"] < SYS_BASE + (1 << 32): groups.append("sysheap")
        for g in groups:
            for k in KEYS: tot[g][k] += v.get(k, 0)
    return tot, n_pkg


def main():
    nproc = int(sys.argv[1]); cmds = [c.split("=", 1) for c in sys.argv[2:]]
    for label, cmd in cmds:
        procs = [subprocess.Popen(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL, start_new_session=True) for _ in range(nproc)]
        pids = []; ok = True
        for p in procs:
            line = b""; t0 = time.time()
            while not line.startswith(b"ready") and time.time() - t0 < 120:
                r, _, _ = select.select([p.stdout], [], [], 1.0)
                if r:
                    line = p.stdout.readline()
                    if not line: break
            if not line.startswith(b"ready"): ok = False
            if line.startswith(b"ready"): pids.append(int(line.split()[1]) if len(line.split()) > 1 else p.pid)
        time.sleep(0.3)
        if ok:
            sums = {g: {k: 0 for k in KEYS} for g in ("all", "pkgheap", "sysheap")}; npk = 0
            for pid in pids:
                t, n = classify(smaps(pid)); npk = n
                for g in sums:
                    for k in KEYS: sums[g][k] += t[g][k]
            for g in ("all", "pkgheap", "sysheap"):
                print(f"{label:8s} n={nproc} {g:8s} " + " ".join(f"{k}={sums[g][k] / 1024:8.1f}" for k in KEYS) + (f"  vmas/proc={npk}" if g == "pkgheap" else ""), flush=True)
        else:
            print(f"{label}: a process did not get ready", flush=True)
        for p in procs:
            try: os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError: pass
        for p in procs: p.wait()


main()
