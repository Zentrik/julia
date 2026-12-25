#!/usr/bin/env python3
"""One arm of a precompile experiment: build the images of each environment into an empty private cache, once.

usage: pcrun.py --arm NAME --envs dev,data,plots [--julia PATH] [--set K=V ...] [--load FILE.jl] [--plain]
                [--out RESULTS.jsonl] [--series DIR] [--sample SECONDS] [--check-load]

Meant to be one command of /opt/jl/bin/abrun (which holds the machine lock for a round); it takes no lock itself.
The build is the one bench.py times for `precompile.<env>@par` (same environment variables, empty `compiled` and
object cache), except that the driver asks for the verbose timing columns (`--plain` gives exactly bench.py's command).
While the build runs, a sampler thread reads /proc every --sample seconds: machine CPU, the driver's child processes
(the precompile workers: CPU seconds, threads, memory, nice), and the free tokens of the precompile jobserver.
Prints `@@ <env>.<metric> <value>` lines for abrun and appends one JSON line per build to --out.
"""
import argparse, glob, json, os, re, shutil, signal, struct, subprocess, sys, threading, time

DEPOT = os.environ.get("LAT_DEPOT", "/opt/jl/depot")
ENVS = os.environ.get("LAT_ENVS", "/opt/jl/envs")
PCROOT = "/opt/jl/pc/pcsched"
ANSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b[=>]|\r")
CLK = os.sysconf("SC_CLK_TCK"); PAGE = os.sysconf("SC_PAGE_SIZE"); NCPU = os.cpu_count() or 1
CODE_PLAIN = "using Pkg; Pkg.precompile(; timing=true)"
# what Pkg.precompile does (Pkg/src/API.jl:1440-1480), plus verbose=true for the per-package phase columns
CODE_VERBOSE = ("using Pkg; Pkg.instantiate(; allow_autoprecomp=false); "
                "Base.Precompilation.precompilepkgs(; timing=true, verbose=true)")
# packages reported as @@ lines: the critical chain of the baseline run, then the next chains
CHAINS = {
    "dev": ["Parsers", "JSON", "BenchmarkTools", "JuliaSyntax", "JuliaInterpreter", "LoweredCodeUtils", "Revise"],
    "data": ["StringManipulation", "PrettyTables", "DataFrames", "Parsers", "CSV"],
    "plots": ["Parsers", "JSON", "GR", "Plots", "FixedPointNumbers", "Colors", "PlotUtils"],
    "sci": ["PureKLU", "LinearSolve", "NonlinearSolveFirstOrder", "NonlinearSolve"],
    "flux": ["LLVM", "JuliaIR", "GPUCompiler", "KernelAbstractions", "NNlib", "MLUtils", "Flux"],
    "units": [], "stats": [], "ad": ["MacroTools", "IRTools", "Zygote"],
}


def machine_cpu():
    f = open("/proc/stat").readline().split()
    v = [int(x) for x in f[1:9]]
    return sum(v), v[3] + v[4], v[7]  # total, idle+iowait, steal (jiffies)


def psi_cpu():
    try:
        for l in open("/proc/pressure/cpu"):
            if l.startswith("some"): return int(l.rsplit("total=", 1)[1])
    except OSError: pass
    return 0


def read_stat(pid):
    """-> (utime+stime jiffies, nice, num_threads, starttime jiffies, ppid) or None"""
    try:
        s = open(f"/proc/{pid}/stat").read()
    except OSError:
        return None
    f = s[s.rindex(")") + 2:].split()  # f[0] is field 3 (state)
    return int(f[11]) + int(f[12]), int(f[16]), int(f[17]), int(f[19]), int(f[1])


def read_statm(pid):
    """-> (rss bytes, anonymous rss bytes) or None"""
    try:
        f = open(f"/proc/{pid}/statm").read().split()
    except OSError:
        return None
    return int(f[1]) * PAGE, (int(f[1]) - int(f[2])) * PAGE


def read_sched(pid, tid):
    """-> (seconds on a CPU, seconds runnable but waiting for a CPU) of one thread, or None"""
    try:
        f = open(f"/proc/{pid}/task/{tid}/schedstat").read().split()
    except OSError:
        return None
    return int(f[0]) / 1e9, int(f[1]) / 1e9


def children(pid):
    out = []
    try:
        for t in os.listdir(f"/proc/{pid}/task"):
            try: out += open(f"/proc/{pid}/task/{t}/children").read().split()
            except OSError: pass
    except OSError: pass
    return [int(x) for x in out]


class Sampler(threading.Thread):
    def __init__(self, pid, dt):
        super().__init__(daemon=True)
        self.pid, self.dt = pid, dt
        self.stop = threading.Event()
        self.t0 = time.monotonic(); self.boot0 = time.clock_gettime(time.CLOCK_BOOTTIME)
        self.series = []   # [t, busy cores, free tokens (-1: no jobserver), workers alive, threads of workers, tree anon MB]
        self.procs = {}    # pid -> dict
        self.peak_anon = 0; self.peak_rss = 0
        self.cpu0 = machine_cpu(); self.idle_j = 0; self.total_j = 0
        self.busy_hist = [0.0] * (NCPU + 1)  # seconds with about k cores busy
        self.tok_hist = {}  # free tokens -> seconds
        self.idle_tok = 0.0  # idle core-seconds while at least one token was free
        self.idle_notok = 0.0  # idle core-seconds while no token was free
        self.n = 0; self.sched_every = 4

    def run(self):
        last = self.cpu0; tlast = time.monotonic(); sem = None
        while not self.stop.wait(self.dt):
            now = time.monotonic(); t = now - self.t0
            cur = machine_cpu(); dtot = cur[0] - last[0]; didle = cur[1] - last[1]
            busy = NCPU * (1 - didle / dtot) if dtot > 0 else 0.0
            if sem is None:
                c = glob.glob(f"/dev/shm/sem.jl_pc_{self.pid}_*")
                if c:
                    try: sem = open(c[0], "rb", buffering=0)
                    except OSError: sem = None
            tok = -1
            if sem is not None:
                try: tok = struct.unpack("<I", os.pread(sem.fileno(), 4, 0))[0]
                except (OSError, struct.error): tok = -1
            anon = rss = 0; nw = nthr = 0
            m = read_statm(self.pid)
            if m: rss += m[0]; anon += m[1]
            for c in children(self.pid):
                st = read_stat(c)
                if st is None: continue
                p = self.procs.get(c)
                if p is None:
                    try: args = open(f"/proc/{c}/cmdline", "rb").read().decode("utf-8", "replace").split("\0")
                    except OSError: args = []
                    kind, pkg = "other", ""
                    if "--output-ji" in args:
                        kind = "worker"; pkg = os.path.basename(os.path.dirname(args[args.index("--output-ji") + 1]))
                    elif any("lld" in os.path.basename(a) for a in args[:1]) or any(a.endswith("lld") for a in args[:2]):
                        kind = "link"
                    p = self.procs[c] = dict(pid=c, kind=kind, pkg=pkg, t0=st[3] / CLK - self.boot0, t1=t, cpu=0.0, nice=st[1],
                                             thr=0, rss=0, anon=0, first_seen=t, sched={})
                p["t1"] = t; p["cpu"] = st[0] / CLK; p["nice"] = st[1]; p["thr"] = max(p["thr"], st[2])
                mm = read_statm(c)
                if mm:
                    p["rss"] = max(p["rss"], mm[0]); p["anon"] = max(p["anon"], mm[1]); rss += mm[0]; anon += mm[1]
                if p["kind"] == "worker": nw += 1; nthr += st[2]
                if self.n % self.sched_every == 0:  # per-thread CPU time and time spent waiting for a CPU
                    try: tids = os.listdir(f"/proc/{c}/task")
                    except OSError: tids = []
                    for tid in tids:
                        v = read_sched(c, tid)
                        if v: p["sched"][tid] = v
            self.n += 1
            self.peak_anon = max(self.peak_anon, anon); self.peak_rss = max(self.peak_rss, rss)
            dts = now - tlast; tlast = now; last = cur
            self.busy_hist[min(NCPU, int(busy + 0.5))] += dts
            self.tok_hist[tok] = self.tok_hist.get(tok, 0.0) + dts
            if tok > 0: self.idle_tok += didle / CLK
            elif tok == 0: self.idle_notok += didle / CLK
            self.series.append([round(t, 3), round(busy, 2), tok, nw, nthr, round(anon / 2**20)])
        end = machine_cpu()
        self.idle_j = end[1] - self.cpu0[1]; self.total_j = end[0] - self.cpu0[0]; self.steal_j = end[2] - self.cpu0[2]


LINE = re.compile(r"^\s*([\d.]+) (m?s)(?:\s*│(.*?)│(.*?))?\s+([✓?✗])\s+(.+?)\s*$", re.M)


def parse_log(txt):
    pk, phases = {}, {}
    for m in LINE.finditer(txt):
        name = m[6].replace(" → ", ">")
        pk[name] = float(m[1]) / (1000 if m[2] == "ms" else 1)
        if m[3] is not None:
            a = re.findall(r"([\d.]+)s", m[3]); b = m[4].split()
            try:
                phases[name] = dict(include=float(a[0]), deps=float(a[1]), comp=float(a[2]), methods=int(b[0]),
                                    img=float(b[1].rstrip("s")), cache_mb=float(b[2].rstrip("MB")) if b[2] != "-" else 0.0,
                                    rss_mb=float(b[3].rstrip("MB")) if b[3] != "-" else 0.0)
            except (IndexError, ValueError):
                pass
    return pk, phases


def images(pc):
    """[(package dir, cache name without build id, .ji bytes, .so bytes or 0)] of a depot"""
    out = []
    for ji in sorted(glob.glob(f"{pc}/compiled/v*/*/*.ji")):
        d = os.path.basename(os.path.dirname(ji)); base = os.path.basename(ji)[:-3]
        so = ji[:-3] + ".so"
        out.append([d, "_".join(base.split("_")[:2]), os.path.getsize(ji), os.path.getsize(so) if os.path.exists(so) else 0])
    return out


def build(A, env, extra):
    pc = f"{PCROOT}/{A.arm}/{env}"
    os.makedirs(pc, exist_ok=True)
    for sub in ("compiled", "objcache", "objcache_pc", "logs", "scratchspaces"): shutil.rmtree(f"{pc}/{sub}", ignore_errors=True)
    e = dict(os.environ)
    for k in ("JULIA_PROJECT", "JULIA_LOAD_PATH", "JULIA_DEPOT_PATH", "JULIA_OBJCACHE", "JULIA_OBJCACHE_PATH", "JULIA_NUM_THREADS",
              "JULIA_NUM_PRECOMPILE_TASKS", "JULIA_IMAGE_THREADS", "JULIA_PRECOMPILE_THREADS", "JULIA_CPU_THREADS"):
        e.pop(k, None)
    e["JULIA_DEPOT_PATH"] = f"{pc}:{DEPOT}:"; e["JULIA_PROJECT"] = f"{ENVS}/{env}"
    e["JULIA_PKG_OFFLINE"] = "true"; e["JULIA_PKG_PRECOMPILE_AUTO"] = "0"
    e["JULIA_CONDAPKG_BACKEND"] = "Null"; e["GKSwstype"] = "100"; e["TERM"] = "xterm-256color"
    e["JULIA_OBJCACHE_PATH"] = f"{pc}/objcache_pc"
    e["PCSCHED_LOG"] = f"{pc}/driver_events.jsonl"; e["PCSCHED_ENV"] = env
    e["JULIA_IMAGE_TOKEN_STATS"] = f"{pc}/token_stats.txt"  # read only by the pcsched C variant
    for f in (e["PCSCHED_LOG"], e["JULIA_IMAGE_TOKEN_STATS"]):
        if os.path.exists(f): os.unlink(f)
    if A.times_dir: e["PCSCHED_TIMES"] = f"{A.times_dir}/{env}.tsv"
    e.update(extra)
    cmd = [A.julia, "--startup-file=no"] + (["-L", A.load] if A.load else []) + ["-e", A.code or (CODE_PLAIN if A.plain else CODE_VERBOSE)]
    log = f"{pc}/precompile.log"
    # wait for a quiet machine like bench.py does (abrun already waited once per command, not per environment)
    tq = time.monotonic()
    while not A.no_quiet and time.monotonic() - tq < 60:
        a = machine_cpu(); time.sleep(0.1); b = machine_cpu()
        if NCPU * (1 - (b[1] - a[1]) / max(1, b[0] - a[0])) < 0.35: break
        time.sleep(1)
    psi0 = psi_cpu(); self0 = os.times()
    with open(log, "wb") as lf:
        t_epoch = time.time(); t0 = time.monotonic()
        p = subprocess.Popen(cmd, env=e, stdin=subprocess.DEVNULL, stdout=lf, stderr=lf, start_new_session=True)
        s = Sampler(p.pid, A.sample); s.start()
        try:
            _, status, ru = os.wait4(p.pid, 0)
        except KeyboardInterrupt:
            os.killpg(p.pid, signal.SIGKILL); raise
        wall = time.monotonic() - t0
        s.stop.set(); s.join()
    rc = os.waitstatus_to_exitcode(status)
    self1 = os.times(); sampler_cpu = (self1.user - self0.user) + (self1.system - self0.system)
    txt = ANSI.sub("", open(log, errors="replace").read())
    pk, phases = parse_log(txt)
    r = dict(arm=A.arm, env=env, rc=rc, wall=wall, user=ru.ru_utime, sys=ru.ru_stime, cpu=ru.ru_utime + ru.ru_stime,
             maxrss_kb=ru.ru_maxrss, peak_anon_mb=s.peak_anon / 2**20, peak_rss_mb=s.peak_rss / 2**20,
             idle_core_s=s.idle_j / CLK, machine_core_s=s.total_j / CLK, steal_j=s.steal_j, psi_cpu_us=psi_cpu() - psi0,
             idle_tok_free_s=s.idle_tok, idle_tok_none_s=s.idle_notok,
             busy_hist=[round(x, 2) for x in s.busy_hist], tok_hist={str(k): round(v, 2) for k, v in sorted(s.tok_hist.items())},
             packages=pk, phases=phases, n_images=len(pk), t_epoch=t_epoch, time=time.strftime("%FT%T"), set=extra,
             load=A.load or "", julia=A.julia, sampler_cpu=round(sampler_cpu, 3), nivcsw=ru.ru_nivcsw, nvcsw=ru.ru_nvcsw, minflt=ru.ru_minflt, majflt=ru.ru_majflt)
    m = re.search(r"(\d+) dependenc\w+ successfully precompiled in (\d+) seconds", txt); r["reported"] = m[0] if m else None
    if re.search(r"✗|errored|failed to precompile", txt): r["errors"] = re.findall(r"^\s*✗\s+(.+)$", txt, re.M)
    def wk(q):
        main = q["sched"].get(str(q["pid"]), (0.0, 0.0))
        return dict(pkg=q["pkg"], pid=q["pid"], t0=round(q["t0"], 3), t1=round(q["t1"], 3), cpu=round(q["cpu"], 2), nice=q["nice"],
                    thr=q["thr"], rss_mb=round(q["rss"] / 2**20), anon_mb=round(q["anon"] / 2**20), kind=q["kind"],
                    run_main=round(main[0], 3), wait_main=round(main[1], 3),
                    run_all=round(sum(v[0] for v in q["sched"].values()), 3), wait_all=round(sum(v[1] for v in q["sched"].values()), 3))
    r["workers"] = [wk(q) for q in sorted(s.procs.values(), key=lambda q: q["t0"])]
    r["images"] = images(pc)
    if os.path.exists(e["PCSCHED_LOG"]):
        try: r["driver"] = [json.loads(l) for l in open(e["PCSCHED_LOG"]) if l.strip()]
        except ValueError: r["driver"] = "unparsable"
    if os.path.exists(e["JULIA_IMAGE_TOKEN_STATS"]):
        pid2pkg = {q["pid"]: q["pkg"] for q in s.procs.values()}
        ts = []
        for l in open(e["JULIA_IMAGE_TOKEN_STATS"]):
            d = {}
            for kv in l.split():
                k, _, v = kv.partition("=")
                try: d[k] = float(v) if "." in v else int(v)
                except ValueError: pass
            d["pkg"] = pid2pkg.get(d.get("pid"), "")
            ts.append(d)
        r["token_stats"] = ts
    if A.check_load and rc == 0:
        proj = open(f"{ENVS}/{env}/Project.toml").read()
        names = re.findall(r"^(\w+) = \"", proj.split("[deps]", 1)[1].split("\n[", 1)[0], re.M)
        t1 = time.monotonic()
        q = subprocess.run([A.julia, "--startup-file=no", "--compiled-modules=strict", "-e", "using " + ", ".join(names)],
                           env=e, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        r["check_load"] = dict(rc=q.returncode, wall=time.monotonic() - t1, out=q.stdout[-400:])
    if A.series:
        os.makedirs(A.series, exist_ok=True)
        json.dump(s.series, open(f"{A.series}/{A.arm}.{env}.{int(t_epoch)}.json", "w"))
    return r


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--arm", required=True); ap.add_argument("--envs", default="dev,data,plots")
    ap.add_argument("--julia", default="/opt/jl/build/usr/bin/julia"); ap.add_argument("--set", action="append", default=[])
    ap.add_argument("--load", default=None); ap.add_argument("--plain", action="store_true"); ap.add_argument("--code", default=None)
    ap.add_argument("--out", default=None); ap.add_argument("--series", default=None); ap.add_argument("--sample", type=float, default=0.05)
    ap.add_argument("--no-quiet", action="store_true", help="do not wait for a quiet machine (smoke tests)")
    ap.add_argument("--times-dir", default=None, help="directory with <env>.tsv (package, seconds) for PCSCHED_TIMES")
    ap.add_argument("--check-load", action="store_true"); ap.add_argument("--keep", action="store_true", help="keep the built caches")
    A = ap.parse_args()
    extra = dict(x.split("=", 1) for x in A.set)
    bad = 0
    for env in A.envs.split(","):
        r = build(A, env, extra)
        if A.out:
            with open(A.out, "a") as f: f.write(json.dumps(r) + "\n")
        ok = r["rc"] == 0 and not r.get("errors") and (not A.check_load or r["check_load"]["rc"] == 0)
        if not ok:
            bad += 1
            print(f"[{A.arm}/{env}] rc={r['rc']} errors={r.get('errors')} check={r.get('check_load')}", file=sys.stderr)
            continue
        print(f"@@ {env}.wall {r['wall']:.3f}"); print(f"@@ {env}.cpu {r['cpu']:.2f}")
        print(f"@@ {env}.peak_anon_mb {r['peak_anon_mb']:.0f}"); print(f"@@ {env}.idle_core_s {r['idle_core_s']:.2f}")
        print(f"@@ {env}.images {r['n_images']}")
        wmap = {w["pkg"]: w for w in r["workers"] if w["kind"] == "worker"}
        for n in CHAINS.get(env, []):
            if n in r["packages"]: print(f"@@ {env}.{n} {r['packages'][n]:.2f}")
            if n in wmap: print(f"@@ {env}.{n}.cpuwait {wmap[n]['wait_all']:.2f}")
        if not A.keep:
            for sub in ("compiled", "objcache_pc"): shutil.rmtree(f"{PCROOT}/{A.arm}/{env}/{sub}", ignore_errors=True)
    sys.exit(1 if bad else 0)


if __name__ == "__main__":
    main()
