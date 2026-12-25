#!/usr/bin/env python3
"""gcrun.py PLAN.json OUT.jsonl [--budget SECONDS] [--vip-budget SECONDS] [--nolock] [--only REGEX]

Runs the cells of a plan with the functions of the latency harness (bench.py), but takes the machine lock ONCE per
call and gives it back when the budget is used up (the lock queue is long: few long holds instead of many short ones).
Exit status 0: plan finished; 3: budget used up, call again.

PLAN: {"cells": [{"id": "A", "bench": "ttfx.data@off", "variants": ["off", "pf32", "adv:off"], "rounds": 7, "stats": 0}]}
  bench     a name of the suite (jit.*, ttfx.*@off, startup.*, precompile.*@par) or worker.<Package> (one precompile
            worker: Base.compilecache of that package of the `data` environment, everything else already compiled)
  variants  [adv:]CONFIG. CONFIG: base | mb | off | pfN[r] | huge | both | both32 | reuse | all (see config()).
            adv: = run under prctl(PR_SET_THP_DISABLE, 1, PR_THP_DISABLE_EXCEPT_ADVISED) (tools/thpjulia): no THP of any
            size without MADV_HUGEPAGE, as on a kernel with default settings. Without it: this VM as it is (16 kB mTHP always).
  stats     1: JULIA_GC_PAGESTATS (counters only); 2: also JULIA_GC_PAGESTATS_TOUCH=1 (times the first touch; not for timing runs)
One round of a cell = each variant once, back to back, in rotating order. A round is never split across lock holds.
OUT.jsonl: one line per run, in the format of bench.py plus cell, mode, config and the page statistics (pg_*).
"""
import argparse, fcntl, json, os, re, shutil, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
W = os.path.dirname(HERE)
sys.path.insert(0, "/home/user/julia/contrib/jlprof/latency")
import bench  # noqa: E402
import suite as suite_mod  # noqa: E402

JULIA = {"base": "/opt/jl/build/usr/bin/julia", "mb": "/opt/jl/wt/mb/usr/bin/julia"}
GCP = "/opt/jl/wt/gcpages/usr/bin/julia"
PC_SHARED = "/opt/jl/pc/base"          # images of the base system image: read only for us
PC_PRIV = "/opt/jl/pc/gcpages"         # p: precompile benchmarks, w: the single worker
EST = {"jit.jit_many_small": 12, "jit.infer_compiler": 25, "ttfx.base_print@off": 4.5, "ttfx.data@off": 6.5, "startup.e0": 0.1,
       "startup.hello": 0.1, "precompile.units@par": 17, "precompile.dev@par": 35, "worker.PrettyTables": 22, "worker.DataFrames": 30}


def config(name):
    """-> (julia, env)"""
    if name in JULIA: return JULIA[name], {}
    if name == "off": return GCP, {}
    if name == "huge": return GCP, {"JULIA_GC_HUGEPAGES": "1"}
    if name == "both": return GCP, {"JULIA_GC_HUGEPAGES": "1", "JULIA_GC_PREFAULT": "128"}
    if name == "both32": return GCP, {"JULIA_GC_HUGEPAGES": "1", "JULIA_GC_PREFAULT": "32"}
    if name == "reuse": return GCP, {"JULIA_GC_REUSE_FREED": "1"}
    if name == "all": return GCP, {"JULIA_GC_HUGEPAGES": "1", "JULIA_GC_PREFAULT": "32", "JULIA_GC_REUSE_FREED": "1"}
    m = re.fullmatch(r"pf(\d+)(r?)", name)
    if m:
        e = {"JULIA_GC_PREFAULT": m[1]}
        if m[2]: e["JULIA_GC_PREFAULT_RAMP"] = "1"
        return GCP, e
    sys.exit("unknown config " + name)


def variant(name, pc):
    mode, cfg = ("advised", name[4:]) if name.startswith("adv:") else ("native", name)
    julia, env = config(cfg)
    if mode != "native":
        env = dict(env, THP_JULIA=julia, THP_MODE=mode); julia = os.path.join(HERE, "thpjulia")
    v = bench.Variant(name, {"julia": julia, "pc": pc, "env": env})
    v.mode, v.config = mode, cfg
    return v


def parse_pagestats(path):
    """-> fields of the process that took the most never-used pages, the sums over all processes, number of processes"""
    procs = []
    try:
        for l in open(path):
            if not l.startswith("exit "): continue
            d = {}
            for kv in l.split()[1:]:
                k, x = kv.split("=", 1); d[k] = int(x)
            d["fresh"] = d["clean"] + d["spare"]; d["fault_ns"] = d["populate_ns"] + d["touch_ns"]
            procs.append(d)
    except OSError:
        return {}
    if not procs: return {}
    top = max(procs, key=lambda d: d["fresh"])
    tot = {k: sum(d[k] for d in procs) for k in top if k not in ("pid", "maxrss_kb")}
    return {"pg": top, "pg_all": tot, "pg_nproc": len(procs)}


def run_worker(v, b, log, tmp, jlprof_dir=None, trace=None):
    pkg = b["pkg"]; pc = f"{v.pc}/data"
    shutil.rmtree(f"{pc}/compiled/v1.15/{pkg}", ignore_errors=True); shutil.rmtree(f"{pc}/objcache_w", ignore_errors=True)
    e = v.environ("data", b.get("extra_env")); e["JULIA_OBJCACHE_PATH"] = f"{pc}/objcache_w"
    code = f'p = Base.identify_package("{pkg}"); r = Base.compilecache(p); r isa Exception && throw(r); println(r)'
    r = bench.run_proc([v.julia, "--startup-file=no", *v.flags, "-e", code], e, 1800, log, jlprof_dir)
    made = os.listdir(f"{pc}/compiled/v1.15/{pkg}") if os.path.isdir(f"{pc}/compiled/v1.15/{pkg}") else []
    r["made"] = sorted(made)
    if r["rc"] == 0 and not any(x.endswith(".so") for x in made): r["rc"] = -994
    return r


def vip_waiting():
    try: names = os.listdir(bench.VIP_DIR)
    except OSError: return False
    for n in names:
        try: os.kill(int(n), 0); return True
        except PermissionError: return True
        except (ValueError, ProcessLookupError): pass
    return False


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("plan"); ap.add_argument("out"); ap.add_argument("--budget", type=float, default=600)
    ap.add_argument("--vip-budget", type=float, default=150, help="give the lock back after this many seconds if a job with priority waits")
    ap.add_argument("--nolock", action="store_true"); ap.add_argument("--only", default=""); ap.add_argument("--quiet-load", type=float, default=0.35)
    A = ap.parse_args()
    plan = json.load(open(A.plan)); S = {b["name"]: b for b in suite_mod.suite()}
    done = set(); est = dict(EST)
    if os.path.exists(A.out):
        for l in open(A.out):
            r = json.loads(l); done.add((r["cell"], r["variant"], r["rep"]))
            if r.get("rc") == 0: est[r["bench"]] = max(est.get(r["bench"], 0), r["wall"] * 1.15 + 1)
    cells = [c for c in plan["cells"] if re.search(A.only, c["id"])]
    todo = [(rnd, ci) for rnd in range(max(c["rounds"] for c in cells)) for ci, c in enumerate(cells)
            if rnd < c["rounds"] and any((c["id"], v, rnd) not in done for v in c["variants"])]
    if not todo: print("plan finished"); return 0
    os.makedirs(f"{W}/tmp", exist_ok=True); os.makedirs(f"{W}/logs", exist_ok=True)
    lock = open("/opt/jl/machine.lock", "w"); tq = time.monotonic()
    if not A.nolock: bench.lock_politely(lock)  # as bench.py does: steps back while a job with priority wants the machine
    t0 = time.monotonic(); print(f"[gcrun] lock after {t0 - tq:.0f}s, {len(todo)} cell rounds to do", flush=True)
    out = open(A.out, "a"); primed = set(); left = False
    for rnd, ci in todo:
        c = cells[ci]; name = c["bench"]
        need = est.get(name, 30) * len(c["variants"])
        if time.monotonic() - t0 + need > A.budget and time.monotonic() - t0 > 1: left = True; continue
        if not A.nolock and vip_waiting() and time.monotonic() - t0 > A.vip_budget: left = True; break  # a job with priority waits: let it in
        if name.startswith("worker."):
            b = dict(name=name, cat="worker", kind="worker", env="data", pkg=name.split(".", 1)[1]); pc = f"{PC_PRIV}/w"
        else:
            b = dict(S[name]); pc = f"{PC_PRIV}/p" if b["kind"] == "precompile" else PC_SHARED
        if c.get("extra_env"): b["extra_env"] = dict(b.get("extra_env", {}), **c["extra_env"])
        V = [variant(n, pc) for n in c["variants"]]; k = (rnd + ci) % len(V)
        for v in V[k:] + V[:k]:
            if (c["id"], v.name, rnd) in done: continue
            tmp = tempfile.mkdtemp(prefix="run_", dir=f"{W}/tmp"); log = f"{W}/logs/{c['id']}.{name}.log"
            run = {"cmd": bench.run_cmd, "phased": bench.run_phased, "precompile": bench.run_precompile, "worker": run_worker}[b["kind"]]
            bb = dict(b); st = c.get("stats", 0); psf = None
            if st and v.config not in JULIA:
                psf = os.path.join(tmp, "pagestats.txt"); xe = {"JULIA_GC_PAGESTATS": psf}
                if st == 2: xe["JULIA_GC_PAGESTATS_TOUCH"] = "1"
                bb["extra_env"] = dict(bb.get("extra_env", {}), **xe)
            if bb.get("objcache", "warm") == "warm" and bb["kind"] == "cmd" and (v.name, name) not in primed:
                run(v, bb, log, tmp); primed.add((v.name, name))  # fills the object cache and the page cache; not recorded
                if psf and os.path.exists(psf): os.unlink(psf)
            bench.wait_quiet(A.quiet_load)
            jd = None
            if c.get("jlprof"):  # record with the eBPF profiler (tools/jlprof_wrap sets the rates); keeps the page statistics next to it
                jd = f"{W}/prof/{c['id']}/{v.name.replace(':', '_')}#{rnd}"; os.makedirs(os.path.dirname(jd), exist_ok=True)
                bench.JLPROF = os.path.join(HERE, "jlprof_wrap"); xe = {"JULIA_GC_PAGESTATS_SMAPS": "1"}
                if psf: psf = jd + ".pagestats"; xe["JULIA_GC_PAGESTATS"] = psf
                for f in __import__("glob").glob(jd + ".pagestats*"): os.unlink(f)
                bb["extra_env"] = dict(bb.get("extra_env", {}), **xe)
            c0 = bench.contention(); r = run(v, bb, log, tmp, jd); c1 = bench.contention()
            r.update(psi_cpu_us=c1[0] - c0[0], steal=c1[1] - c0[1], bench=name, cat=b["cat"], variant=v.name, rep=rnd, tag=c["id"], cell=c["id"],
                     mode=v.mode, config=v.config, stats=st, time=time.strftime("%FT%T"), load1=float(open("/proc/loadavg").read().split()[0]))
            if psf: r.update(parse_pagestats(psf))
            out.write(json.dumps(r) + "\n"); out.flush(); shutil.rmtree(tmp, ignore_errors=True)
            pg = r.get("pg", {})
            extra = f" fresh={pg['fresh']} fault_ms={pg['fault_ns'] / 1e6:.1f} lazily={pg['lazily']} freed={pg['freed']}" if pg else ""
            print(f"{c['id']:10s} {name:24s} {v.name:12s} #{rnd} rc={r['rc']} wall={r['wall']:8.3f} cpu={r['user'] + r['sys']:8.3f} sys={r['sys']:6.3f} "
                  f"minflt={r['minflt']:7d} rss={r['maxrss_kb'] / 1024:6.0f}MB{extra}", flush=True)
            if r["rc"] == 0: est[name] = max(est.get(name, 0), r["wall"] * 1.15 + 1)
    print(f"[gcrun] held the lock {time.monotonic() - t0:.0f}s; {'more to do' if left else 'plan finished'}", flush=True)
    return 3 if left else 0


if __name__ == "__main__":
    sys.exit(main())
