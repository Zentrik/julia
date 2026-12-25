#!/usr/bin/env python3
"""Run the latency suite (suite.py), strictly one process at a time, and append one JSON line per run.

usage: bench.py list [--filter REGEX]
       bench.py run OUT.jsonl [--variants a,b] [--filter REGEX] [--exclude REGEX] [--reps N | --scale F]
                              [--jlprof DIR] [--trace DIR] [--quiet-load X]
       bench.py prime [--variants a,b] [--filter REGEX]      precompile the environments the selected benchmarks need

Variants (Julia builds to compare) come from $LAT_VARIANTS (default: variants.json next to this file):
  {"name": {"julia": "/path/bin/julia", "pc": "/dir/for/compiled/caches", "env": {...}, "flags": [...]}}
Repetitions are interleaved: every round runs each selected benchmark once for each variant, and the variant that goes
first alternates from round to round, so drift and order effects hit all alike. Each row also records how long tasks
waited for a CPU during the run (psi_cpu_us) and stolen time (steal): report.py can leave disturbed runs out.
Shared, read-only: $LAT_DEPOT (packages, artifacts; default /opt/jl/depot) and $LAT_ENVS (default /opt/jl/envs).
"""
import atexit, argparse, json, os, pty, re, select, shutil, signal, struct, subprocess, sys, tempfile, threading, time, fcntl, termios

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import suite as suite_mod

DEPOT = os.environ.get("LAT_DEPOT", "/opt/jl/depot")
ENVS = os.environ.get("LAT_ENVS", "/opt/jl/envs")
JLPROF = os.path.join(HERE, "..", "build", "jlprof")
ANSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)|\x1b[=>]|\r")

MARK = ("let c = Base.cumulative_compile_time_ns(), g = Base.gc_num(); push!(__LAT, time_ns()); push!(__LAT, c[1]); push!(__LAT, c[2]); "
        "push!(__LAT, g.total_time % UInt64); push!(__LAT, Base.gc_total_bytes(g) % UInt64); push!(__LAT, reinterpret(UInt64, time())); end\n")
NFIELD = 6


def drop_caches():
    subprocess.run("sync; echo 3 > /proc/sys/vm/drop_caches", shell=True, check=True)


def cpu_busy(dt=0.1):
    """Number of busy CPUs over the next `dt` seconds (from /proc/stat)."""
    def snap():
        f = [int(x) for x in open("/proc/stat").readline().split()[1:9]]
        return sum(f), f[3] + f[4]
    t0, i0 = snap(); time.sleep(dt); t1, i1 = snap()
    return (os.cpu_count() or 1) * (1 - (i1 - i0) / max(1, t1 - t0))


def contention():
    """(microseconds some task waited for a CPU, steal jiffies), both machine-wide and cumulative."""
    psi = 0
    try:
        for l in open("/proc/pressure/cpu"):
            if l.startswith("some"): psi = int(l.rsplit("total=", 1)[1])
    except OSError: pass
    return psi, int(open("/proc/stat").readline().split()[8])


VIP_DIR = "/opt/jl/vip"


def yield_to_vip():
    """Wait while a job with priority (JL_VIP=1: it keeps a ticket named by its process id) waits for the machine or has it."""
    while True:
        live = False
        try: names = os.listdir(VIP_DIR)
        except OSError: return
        for n in names:
            try: os.kill(int(n), 0); live = True
            except PermissionError: live = True
            except (ValueError, ProcessLookupError):  # its owner is gone
                try: os.unlink(os.path.join(VIP_DIR, n))
                except OSError: pass
        if not live: return
        time.sleep(2)


def lock_politely(lock):
    """Take the machine lock without blocking on it, so that a job with priority that arrives later still goes first."""
    while True:
        yield_to_vip()
        try: fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB); return
        except BlockingIOError: time.sleep(0.25)


def wait_quiet(limit, patience=120.0):
    """Wait until less than `limit` CPUs are busy (other work on the machine makes timings useless).
    The load average is no use for this: it takes a minute to fall after a build that held the lock."""
    t0 = time.monotonic()
    while limit and time.monotonic() - t0 < patience:
        if cpu_busy() < limit: return
        time.sleep(1)


class Variant:
    def __init__(self, name, d):
        self.name, self.julia, self.pc = name, d["julia"], d["pc"]
        self.env, self.flags = d.get("env", {}), d.get("flags", [])

    def environ(self, env, extra=None):
        e = dict(os.environ)
        for k in ("JULIA_PROJECT", "JULIA_LOAD_PATH", "JULIA_DEPOT_PATH", "JULIA_OBJCACHE", "JULIA_OBJCACHE_PATH", "JULIA_NUM_THREADS"):
            e.pop(k, None)
        e["JULIA_DEPOT_PATH"] = f"{self.pc}/{env}:{DEPOT}:"
        if env != "none": e["JULIA_PROJECT"] = f"{ENVS}/{env}"
        e["JULIA_PKG_OFFLINE"] = "true"; e["JULIA_PKG_PRECOMPILE_AUTO"] = "0"
        e["JULIA_CONDAPKG_BACKEND"] = "Null"; e["GKSwstype"] = "100"; e["TERM"] = "xterm-256color"
        e.update(self.env); e.update(extra or {})
        return e

    def objcache(self, e, mode, bench):
        """mode: off | cold (empty cache for this run) | warm (kept between runs; caller primes it) | default"""
        if mode == "off": e["JULIA_OBJCACHE"] = "0"; return None
        if mode == "cold":
            d = tempfile.mkdtemp(prefix="objcold_", dir=f"{self.pc}/tmp"); e["JULIA_OBJCACHE_PATH"] = d; return d
        d = f"{self.pc}/objcache/{bench}"; os.makedirs(d, exist_ok=True); e["JULIA_OBJCACHE_PATH"] = d
        return None


def run_proc(cmd, env, timeout, log, jlprof_dir=None):
    """-> dict(wall, user, sys, maxrss_kb, ..., rc, t_epoch); rusage covers the process and its waited-for descendants."""
    if jlprof_dir:
        shutil.rmtree(jlprof_dir, ignore_errors=True); os.makedirs(jlprof_dir)
        cmd = [JLPROF, "-o", jlprof_dir, "--", *cmd]
    with open(log, "ab") as lf:
        t_epoch = time.time(); t0 = time.monotonic()
        p = subprocess.Popen(cmd, env=env, stdin=subprocess.DEVNULL, stdout=lf, stderr=lf, start_new_session=True)
        killed = []
        def kill():
            killed.append(1)
            try: os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError: pass
        timer = threading.Timer(timeout, kill); timer.start()
        _, status, ru = os.wait4(p.pid, 0)
        wall = time.monotonic() - t0; timer.cancel()
        p.returncode = os.waitstatus_to_exitcode(status)
    return dict(wall=wall, user=ru.ru_utime, sys=ru.ru_stime, maxrss_kb=ru.ru_maxrss, minflt=ru.ru_minflt, majflt=ru.ru_majflt,
                nvcsw=ru.ru_nvcsw, nivcsw=ru.ru_nivcsw, inblock=ru.ru_inblock, rc=-999 if killed else p.returncode, t_epoch=t_epoch)


def phased_script(sections, out):
    s = "const __LAT = UInt64[]\nBase.cumulative_compile_timing(true)\n" + MARK
    for _, code in sections: s += code + ("" if code.endswith("\n") else "\n") + MARK
    s += f'let io = open({json.dumps(out)}, "w"); write(io, __LAT); close(io); end\n'
    return s


def run_phased(v, b, log, tmp, jlprof_dir=None, trace=None):
    e = v.environ(b["env"], b.get("extra_env")); cold = v.objcache(e, b.get("objcache", "warm"), b["name"])
    out = os.path.join(tmp, "marks.bin"); script = os.path.join(tmp, "workload.jl")
    if os.path.exists(out): os.unlink(out)
    open(script, "w").write(phased_script(b["sections"], out))
    cmd = [v.julia, "--startup-file=no", *v.flags, *b.get("flags", [])]
    if trace: cmd += [f"--trace-compile={trace}", "--trace-compile-timing"]
    r = run_proc(cmd + [script], e, b.get("timeout", 1200), log, jlprof_dir)
    if cold: shutil.rmtree(cold, ignore_errors=True)
    if os.path.exists(out):
        raw = open(out, "rb").read(); n = len(raw) // 8; a = struct.unpack(f"<{n}Q", raw)
        m = [a[i:i + NFIELD] for i in range(0, n, NFIELD)]
        ep = [struct.unpack("<d", struct.pack("<Q", x[5]))[0] for x in m]
        r["startup"] = ep[0] - r["t_epoch"]; r["exit"] = r["t_epoch"] + r["wall"] - ep[-1]; r["sections"] = {}
        r["marks_ns"] = [x[0] for x in m]  # CLOCK_MONOTONIC, the clock of the jlprof samples (ts + meta.t0)
        for i, (name, _) in enumerate(b["sections"]):
            x, y = m[i], m[i + 1]
            r["sections"][name] = dict(wall=(y[0] - x[0]) / 1e9, compile=(y[1] - x[1]) / 1e9, recompile=(y[2] - x[2]) / 1e9,
                                       gc=(y[3] - x[3]) / 1e9, alloc_mb=((y[4] - x[4]) % 2**64) / 2**20)
    else:
        r["rc"] = r["rc"] or -998  # the workload did not finish
    return r


def run_cmd(v, b, log, tmp, jlprof_dir=None, trace=None):
    e = v.environ(b["env"], b.get("extra_env")); cold = v.objcache(e, b.get("objcache", "warm"), b["name"])
    cmd = [v.julia] + ([] if b.get("raw") else ([] if b.get("startup_file") else ["--startup-file=no"]) + v.flags)
    if b.get("startup_file"):
        e["HOME"] = tmp; os.makedirs(f"{tmp}/.julia/config", exist_ok=True)
        open(f"{tmp}/.julia/config/startup.jl", "w").write('ENV["LAT_STARTUP"] = "1"\nconst __x = 1 + 1\n')
        e["JULIA_DEPOT_PATH"] = f"{tmp}/.julia:" + e["JULIA_DEPOT_PATH"]
    if trace and not b.get("raw"): cmd += [f"--trace-compile={trace}", "--trace-compile-timing"]
    cmd += b["args"]
    if jlprof_dir and b["cat"] == "startup" and b.get("setup") != "drop_caches":  # too short for one run to give enough samples
        cmd = ["sh", "-c", 'for i in $(seq 25); do "$@"; done', "loop", *cmd]
    r = run_proc(cmd, e, b.get("timeout", 3600), log, jlprof_dir)
    if cold: shutil.rmtree(cold, ignore_errors=True)
    return r


def run_precompile(v, b, log, tmp, jlprof_dir=None, trace=None):
    pc = f"{v.pc}/{b['env']}"
    for sub in ("compiled", "objcache", "objcache_pc", "logs", "scratchspaces"): shutil.rmtree(f"{pc}/{sub}", ignore_errors=True)
    e = v.environ(b["env"], b.get("extra_env")); e["JULIA_OBJCACHE_PATH"] = f"{pc}/objcache_pc"
    plog = os.path.join(tmp, "precompile.log")
    code = "using Pkg; Pkg.precompile(; timing=true)"
    r = run_proc([v.julia, "--startup-file=no", *v.flags, "-e", code], e, b.get("timeout", 7200), plog, jlprof_dir)
    txt = ANSI.sub("", open(plog, errors="replace").read()); open(log, "a").write(txt)
    pk = {}
    for m in re.finditer(r"^\s*([\d.]+) (m?s)\s+[✓?✗]\s+(.+?)\s*$", txt, re.M):
        pk[m[3].replace(" → ", ">")] = float(m[1]) / (1000 if m[2] == "ms" else 1)
    r["packages"] = pk; r["n_images"] = len(pk)
    if r["rc"] == 0: open(f"{pc}/.primed", "w").write(time.strftime("%F %T"))
    m = re.search(r"(\d+) dependenc\w+ successfully precompiled in (\d+) seconds", txt); r["reported"] = m[0] if m else None
    if re.search(r"✗|errored|failed to precompile", txt): r["errors"] = re.findall(r"^\s*✗\s+(.+)$", txt, re.M)
    return r


def run_repl(v, b, log, tmp, jlprof_dir=None, trace=None):
    """A session in a pseudo terminal. Times: spawn -> first prompt, then each step from sending keys to seeing the pattern."""
    e = v.environ("none", b.get("extra_env")); v.objcache(e, b.get("objcache", "warm"), b["name"])
    e["HOME"] = tmp  # an empty history, no startup file
    e["JULIA_DEPOT_PATH"] = f"{tmp}/.julia:" + e["JULIA_DEPOT_PATH"]
    cmd = [v.julia, "--startup-file=no", *v.flags, *b.get("args", [])]
    if jlprof_dir:
        shutil.rmtree(jlprof_dir, ignore_errors=True); os.makedirs(jlprof_dir); cmd = [JLPROF, "-o", jlprof_dir, "--", *cmd]
    if b.get("setup") == "drop_caches": drop_caches()
    t0 = time.monotonic(); marks = [("spawn", time.monotonic_ns())]; pid, fd = pty.fork()
    if pid == 0:
        os.execvpe(cmd[0], cmd, e)
    fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", 50, 200, 0, 0))
    buf = ""; raw = b""; res = dict(steps={}, rc=0)

    def expect(rx, start, timeout):
        nonlocal buf, raw
        pat = re.compile(rx); end = time.monotonic() + timeout
        while True:
            m = pat.search(buf, start)
            if m: return time.monotonic(), m.end()
            left = end - time.monotonic()
            if left <= 0: return None, start
            r, _, _ = select.select([fd], [], [], min(left, 0.5))
            if r:
                try: chunk = os.read(fd, 65536)
                except OSError: chunk = b""
                if not chunk: return None, start
                # the REPL asks the terminal where the cursor is before it draws; answer like a terminal would
                if b"\x1b[6n" in chunk: os.write(fd, b"\x1b[1;1R")
                raw += chunk; buf = ANSI.sub("", raw.decode("utf-8", "replace"))

    pos = 0; T = b.get("timeout", 120)
    if b.get("typeahead"):  # keys are sent before the prompt appears
        for name, keys, rx in b["steps"]: os.write(fd, keys.encode())
    t, pos = expect(r"julia> ", 0, T)
    if t is None: res["rc"] = -997
    else:
        res["prompt"] = t - t0; marks.append(("prompt", int(t * 1e9)))
        if b.get("idle"): time.sleep(b["idle"])
        for name, keys, rx in b["steps"]:
            ts = time.monotonic(); marks.append((name + ".send", int(ts * 1e9)))
            if not b.get("typeahead"): os.write(fd, keys.encode())
            t, pos = expect(rx, pos, T)
            if t is None: res["rc"] = -996; break
            res["steps"][name] = t - (t0 if b.get("typeahead") else ts); marks.append((name + ".done", int(t * 1e9)))
        res["total"] = time.monotonic() - t0
        # Let the session come back to an idle prompt, so that "exit" times the exit alone. A benchmark that leaves text
        # in the input line says clear=True: ^U empties the line. (^U or backspace on an empty line would make the prompt
        # blink for 0.2 s, and the REPL holds back the next key until that is over.)
        if res["rc"] == 0 and b.get("clear"):
            try: os.write(fd, b"\x15")
            except OSError: pass
        elif res["rc"] == 0 and b["steps"] and not b["steps"][-1][2].endswith("julia> "):
            ts = time.monotonic(); marks.append(("settle.send", int(ts * 1e9)))
            t, pos = expect(r"julia> ", pos, T)
            if t is None: res["rc"] = -996
            else: res["steps"]["settle"] = t - ts; marks.append(("settle.done", int(t * 1e9)))
    # leave: ask politely, then make sure. Benchmarks leave sticky modes (pkg>, shell>) themselves.
    ts = time.monotonic(); marks.append(("exit.send", int(ts * 1e9))); res["marks"] = marks  # CLOCK_MONOTONIC, as jlprof's ts + meta.t0
    try: os.write(fd, b"exit()\r")
    except OSError: pass
    end = time.monotonic() + 20; status = None
    while time.monotonic() < end:
        try:
            if select.select([fd], [], [], 0.05)[0]: raw += os.read(fd, 65536)
        except OSError: pass
        p, st, ru = os.wait4(pid, os.WNOHANG)
        if p: status = (st, ru); break
    if status is None:
        os.kill(pid, signal.SIGKILL); _, st, ru = os.wait4(pid, 0); status = (st, ru); res["rc"] = res["rc"] or -995
    res["exit"] = time.monotonic() - ts; ru = status[1]
    res.update(wall=time.monotonic() - t0, user=ru.ru_utime, sys=ru.ru_stime, maxrss_kb=ru.ru_maxrss, minflt=ru.ru_minflt, majflt=ru.ru_majflt)
    os.close(fd)
    open(log, "a").write(ANSI.sub("", raw.decode("utf-8", "replace")) + "\n")
    return res


RUNNERS = dict(cmd=run_cmd, phased=run_phased, precompile=run_precompile, repl=run_repl)


def prime(v, env, log):
    """Make sure the images of an environment exist for this variant (not timed)."""
    stamp = f"{v.pc}/{env}/.primed"
    if os.path.exists(stamp) or env == "none": return
    with open(os.environ.get("LAT_LOCK", "/opt/jl/machine.lock"), "w") as lk:
        if os.environ.get("JL_VIP"): fcntl.flock(lk, fcntl.LOCK_EX)
        else: lock_politely(lk)
        _prime(v, env, log, stamp)


def _prime(v, env, log, stamp):
    os.makedirs(f"{v.pc}/{env}", exist_ok=True)
    e = v.environ(env); e["JULIA_OBJCACHE_PATH"] = f"{v.pc}/{env}/objcache_pc"
    print(f"priming {v.name}/{env} ...", end="", flush=True); t0 = time.monotonic()
    r = run_proc([v.julia, "--startup-file=no", *v.flags, "-e", "using Pkg; Pkg.precompile()"], e, 7200, log)
    print(f" {time.monotonic() - t0:.0f}s rc={r['rc']}", flush=True)
    if r["rc"] == 0: open(stamp, "w").write(time.strftime("%F %T"))


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("cmd", choices=["list", "run", "prime"]); ap.add_argument("out", nargs="?")
    ap.add_argument("--variants", default=None); ap.add_argument("--filter", default=""); ap.add_argument("--exclude", default=None)
    ap.add_argument("--reps", type=int, default=None); ap.add_argument("--scale", type=float, default=1.0)
    ap.add_argument("--jlprof", default=None, help="record each run with jlprof into DIR/<variant>/<benchmark> (use --reps 1)")
    ap.add_argument("--trace", default=None, help="write --trace-compile-timing output to DIR/<variant>/<benchmark>.trace")
    ap.add_argument("--quiet-load", type=float, default=0.35, help="wait until fewer than this many CPUs are busy before each run; 0 = never wait")
    ap.add_argument("--tag", default="")
    ap.add_argument("--slice", type=float, default=30.0, help="seconds to keep the machine lock before letting other jobs in (between benchmarks)")
    ap.add_argument("--vip-yield", type=float, default=45.0, help="with JL_VIP=1 (priority over jobs that use excl, abrun or this harness): seconds to leave the machine to the others after each slice")
    A = ap.parse_args()
    B = [b for b in suite_mod.suite() if re.search(A.filter, b["name"]) and not (A.exclude and re.search(A.exclude, b["name"]))]
    if A.cmd == "list":
        for b in B: print(f"{b['name']:40s} {b['cat']:10s} {b['kind']:10s} env={b.get('env', 'none'):7s} reps={b['reps']}")
        print(len(B), "benchmarks"); return
    allv = json.load(open(os.environ.get("LAT_VARIANTS", os.path.join(HERE, "variants.json"))))
    V = [Variant(n, allv[n]) for n in (A.variants.split(",") if A.variants else allv)]
    for v in V: os.makedirs(f"{v.pc}/tmp", exist_ok=True); os.makedirs(f"{v.pc}/logs", exist_ok=True)
    envs = sorted({b.get("env", "none") for b in B if b["kind"] != "precompile"})
    for v in V:
        for env in envs: prime(v, env, f"{v.pc}/logs/prime_{env}.log")
    if A.cmd == "prime": return
    reps = {b["name"]: (A.reps or max(1, round(b["reps"] * A.scale))) for b in B}
    out = open(A.out, "a"); primed = set(); lock = open(os.environ.get("LAT_LOCK", "/opt/jl/machine.lock"), "w")
    held = [None]  # when the machine lock was taken, or None

    ticket = os.path.join(VIP_DIR, str(os.getpid())) if os.environ.get("JL_VIP") else None
    if ticket: os.makedirs(VIP_DIR, exist_ok=True); atexit.register(lambda: os.path.exists(ticket) and os.unlink(ticket))

    def take():  # other measurements and heavy jobs on this machine take the same lock
        if held[0] is None:
            if ticket:
                open(ticket, "w").close()  # jobs without priority stop asking for the lock while this exists
                fcntl.flock(lock, fcntl.LOCK_EX)
            else: lock_politely(lock)
            held[0] = time.monotonic()

    def give(force=False):  # keep the lock for a time slice: fewer foreign jobs between the runs that are compared
        if held[0] is not None and (force or time.monotonic() - held[0] > A.slice):
            fcntl.flock(lock, fcntl.LOCK_UN); held[0] = None; time.sleep(0.05)  # let a waiting job have its turn
            if ticket and not force: os.unlink(ticket); time.sleep(A.vip_yield)  # a share of the machine for the others
    for rnd in range(max(reps.values())):
        for bi, b in enumerate(B):
            if rnd >= reps[b["name"]]: continue
            k = (rnd + bi) % len(V)  # alternate who goes first, so that order effects and drift cancel between variants
            for v in V[k:] + V[:k]:
                tmp = tempfile.mkdtemp(prefix="run_", dir=f"{v.pc}/tmp"); log = f"{v.pc}/logs/{b['name']}.log"
                run = RUNNERS[b["kind"]]
                take()
                if b.get("objcache", "warm") == "warm" and b["kind"] in ("phased", "cmd", "repl") and (v.name, b["name"]) not in primed:
                    run(v, b, log, tmp); primed.add((v.name, b["name"]))  # fills the object cache and the page cache; not recorded
                wait_quiet(A.quiet_load)
                if b.get("setup") == "drop_caches" and b["kind"] != "repl": drop_caches()  # under the lock: nothing refills the cache
                c0 = contention()
                jd = f"{A.jlprof}/{v.name}/{b['name']}#{rnd}" if A.jlprof else None
                tr = None
                if A.trace: os.makedirs(f"{A.trace}/{v.name}", exist_ok=True); tr = f"{A.trace}/{v.name}/{b['name']}.trace"
                if tr and os.path.exists(tr): os.unlink(tr)
                r = run(v, b, log, tmp, jd, tr)
                c1 = contention(); r.update(psi_cpu_us=c1[0] - c0[0], steal=c1[1] - c0[1])
                r.update(bench=b["name"], cat=b["cat"], variant=v.name, rep=rnd, tag=A.tag, time=time.strftime("%FT%T"), load1=float(open("/proc/loadavg").read().split()[0]))
                out.write(json.dumps(r) + "\n"); out.flush(); shutil.rmtree(tmp, ignore_errors=True)
                extra = ""
                if "sections" in r: extra = " start=%.3f " % r["startup"] + " ".join(f"{k}={x['wall']:.3f}(c{x['compile']:.2f})" for k, x in r["sections"].items()) + " exit=%.3f" % r["exit"]
                if "prompt" in r: extra = " prompt=%.3f " % r["prompt"] + " ".join(f"{k}={x:.3f}" for k, x in r["steps"].items()) + " exit=%.3f" % r["exit"]
                if "n_images" in r: extra = f" images={r['n_images']} {r.get('reported')}" + (f" ERRORS={r['errors']}" if r.get("errors") else "")
                print(f"{b['name']:36s} {v.name:10s} #{rnd} rc={r['rc']} wall={r['wall']:8.3f} cpu={r['user'] + r['sys']:8.3f} rss={r['maxrss_kb'] / 1024:6.0f}MB{extra}", flush=True)
            give()


if __name__ == "__main__":
    main()
