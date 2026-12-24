#!/usr/bin/env python3
"""Run the compiler workload suite under jlprof, strictly one at a time.
usage: run.py OUTDIR [workload-regex]     (env: JULIA_BIN, JLPROF_WORK, REPS)"""
import json, os, re, shutil, subprocess, sys, time
HERE = os.path.dirname(os.path.abspath(__file__)); J = os.environ.get("JULIA_BIN", "/opt/jl/nightly/bin/julia")
WORK = os.environ.get("JLPROF_WORK", "/opt/jl"); REPS = int(os.environ.get("REPS", "1"))
BASE = os.path.join(os.path.dirname(J), "../share/julia/base")
ENVS = {
  "plots": ("Plots", 'ENV["GKSwstype"]="100"; savefig(plot(rand(10)), tempname()*".png")'),
  "data": ("DataFrames, CSV", 'df=DataFrame(a=1:9,b=string.(1:9)); io=IOBuffer(); CSV.write(io,df); CSV.read(seekstart(io),DataFrame); combine(groupby(df,:b),:a=>sum)'),
  "jump": ("JuMP, HiGHS", 'm=Model(HiGHS.Optimizer); set_silent(m); @variable(m,0<=x[1:3]<=1); @constraint(m,sum(x)<=2); @objective(m,Max,x[1]+2x[2]+x[3]); optimize!(m)'),
  "makie": ("CairoMakie", 'save(tempname()*".png", lines(rand(10)))'),
  "ad": ("StaticArrays, ForwardDiff, Zygote", 'f(x)=sum(abs2,x)*x[1]; ForwardDiff.hessian(f,rand(3)); ForwardDiff.gradient(f,@SVector rand(3)); Zygote.gradient(f,rand(3))'),
  "ode": ("OrdinaryDiffEq", 'solve(ODEProblem((du,u,p,t)->(du.=-u),[1.0,2.0],(0.0,1.0)),Tsit5()); solve(ODEProblem((du,u,p,t)->(du.=-u),[1.0,2.0],(0.0,1.0)),Rodas5P())'),
}
loop = lambda n, cmd: ["sh", "-c", f"for i in $(seq {n}); do " + cmd + "; done"]
def drop(): subprocess.run("sync; echo 3 > /proc/sys/vm/drop_caches", shell=True, check=True)
def fresh(p):
    def f(): shutil.rmtree(p, ignore_errors=True); os.makedirs(p)
    return f
W = {}  # name -> (cmd, extra env, setup)
NC = {"JULIA_OBJCACHE": "0"}  # the persistent JIT object cache hides codegen cost; off unless a workload is about it
W["startup"] = (loop(30, f"{J} --startup-file=no -e 0"), {}, None)
W["startup_cold"] = ([J, "--startup-file=no", "-e", "0"], {}, drop)
for w in ("jit_many_small", "jit_huge_fn", "infer_compiler"): W[w] = ([J, "--startup-file=no", f"{HERE}/workloads/{w}.jl"], NC, None)
oc = f"{WORK}/pc/objcache"
W["objcache_miss"] = ([J, "--startup-file=no", f"{HERE}/workloads/jit_many_small.jl"], {"JULIA_OBJCACHE_PATH": oc}, fresh(oc))
W["objcache_hit"] = ([J, "--startup-file=no", f"{HERE}/workloads/jit_many_small.jl"], {"JULIA_OBJCACHE_PATH": oc}, None)
for n in (1, 2, 4): W[f"jit_parallel@t{n}"] = ([J, "--startup-file=no", f"-t{n}", f"{HERE}/workloads/jit_parallel.jl"], NC, None)
# The corpus from build_corpus.jl. "isolated" builds one package at a time (each with all image threads), for
# per-package statistics without contention; "par" is what users get.
for mode, extra in (("par", {}), ("isolated", {"JULIA_NUM_PRECOMPILE_TASKS": "1"})):
    pc = f"{WORK}/pc/top_{mode}"  # kept separate: ingest.py needs the images to symbolize the run
    W[f"precompile_top@{mode}"] = ([J, "--startup-file=no", "-e", "using Pkg; Pkg.precompile()"], {
        "JULIA_DEPOT_PATH": f"{pc}:{WORK}/depot:", "JULIA_PROJECT": f"{WORK}/envs/top", "JULIA_CONDAPKG_BACKEND": "Null",
        "JULIA_PYTHONCALL_EXE": sys.executable, **extra}, fresh(pc))
for t in ("broadcast", "ranges", "sorting", "numbers"): W[f"test_{t}"] = ([J, "--startup-file=no", f"{HERE}/workloads/base_tests.jl", t], NC, None)
for e, (pk, code) in ENVS.items():
    pc = f"{WORK}/pc/{e}"; env = {"JULIA_DEPOT_PATH": f"{pc}:{WORK}/depot:", "JULIA_PROJECT": f"{WORK}/envs/{e}"}
    pre = [J, "--startup-file=no", "-e", "using Pkg; Pkg.precompile()"]
    if e in ("ad", "data"):  # fully serial baseline
        W[f"precompile_{e}@serial"] = (pre, {**env, "JULIA_NUM_PRECOMPILE_TASKS": "1", "JULIA_IMAGE_THREADS": "1"}, fresh(pc))
    W[f"precompile_{e}@par"] = (pre, env, fresh(pc))
    W[f"load_{e}"] = (loop(5, f"{J} --startup-file=no -e 'using {pk}'"), env, None)
    W[f"loadcold_{e}"] = ([J, "--startup-file=no", "-e", f"using {pk}"], env, drop)
    W[f"ttfx_{e}"] = ([J, "--startup-file=no", "-e", f"using {pk}; {code}"], {**env, **NC}, None)
if __name__ == "__main__":
    out, rx = sys.argv[1], re.compile(sys.argv[2] if len(sys.argv) > 2 else "")
    for name, (cmd, env, setup) in W.items():
        if not rx.search(name): continue
        for r in range(REPS):
            if setup: setup()
            d = f"{out}/{name}" + (f".{r}" if REPS > 1 else ""); shutil.rmtree(d, ignore_errors=True); os.makedirs(d)
            p = subprocess.run([f"{HERE}/build/jlprof", "-o", d, "--", *cmd], env={**os.environ, **env}, stdout=open(f"{d}/stdout", "w"), stderr=open(f"{d}/stderr", "w"))
            if not os.path.exists(f"{d}/meta.json"): print(f"{name:24s} COLLECTOR FAILED ({p.returncode})", flush=True); continue
            m = json.load(open(f"{d}/meta.json")); k = m["stacks"] or 1
            print(f"{name:24s} exit={p.returncode} wall={m['wall_s']:7.2f} cpu={m['user_s']+m['sys_s']:7.2f} stacks={k:7d} trunc={100*m['trunc']/k:.1f}% nomap={100*m['nomap']/k:.1f}% drops={m['drops']} collector={m['collector_cpu_s']:.1f}s", flush=True)
