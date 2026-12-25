"""The latency benchmark suite: what is measured. `bench.py` runs it, `report.py` summarizes it.

Categories
  startup     process start to exit for trivial programs, and loading a standard library
  repl        an interactive session in a pseudo terminal: first prompt, and the first use of each REPL feature
  load        `using X` for a package environment whose images are up to date
  ttfx        load, first call and second call of a typical task (time to first execution)
  jit         compiler throughput: workloads that mostly compile
  precompile  building the package images of an environment from scratch

Each benchmark is a dict; `kind` selects how bench.py runs it:
  cmd         a julia command line
  phased      a workload file split into sections (`#= load =#`, `#= def =#`, `#= first =#`, `#= second =#`), each timed
  repl        a list of steps (send keys, wait for a pattern) after the first prompt
  precompile  `Pkg.precompile()` into an empty cache
"""
import glob, os, re

HERE = os.path.dirname(os.path.abspath(__file__))
WL = os.path.join(HERE, "workloads")
OLD_WL = os.path.join(HERE, "..", "workloads")

# Package environments (installed by install_envs.jl): name -> packages loaded by the `load` benchmark
ENVS = {
    "plots": "Plots", "data": "DataFrames, CSV", "jump": "JuMP, HiGHS", "makie": "CairoMakie",
    "ad": "StaticArrays, ForwardDiff, Zygote", "ode": "OrdinaryDiffEq", "flux": "Flux",
    "stats": "Distributions, StatsBase, GLM", "sym": "Symbolics", "web": "HTTP, JSON",
    "dev": "Revise, BenchmarkTools, JET, Aqua", "sci": "LinearSolve, NonlinearSolve, Optimization, OptimizationOptimJL",
    "tables": "Tables, PrettyTables, Arrow, JSON3, StructTypes", "units": "Unitful, Measurements, IntervalArithmetic",
    "mtk": "ModelingToolkit",
}
STDLIBS = ["LinearAlgebra", "Random", "Dates", "Printf", "Test", "Pkg", "REPL", "Distributed", "SparseArrays", "Statistics",
           "Markdown", "Serialization", "Sockets", "TOML", "Logging", "InteractiveUtils", "Downloads", "LibGit2", "UUIDs",
           "SHA", "Profile", "Artifacts", "Base64", "Mmap", "Unicode", "DelimitedFiles", "SharedArrays", "FileWatching"]


def parse_workload(path):
    """-> (env, [(section, code)])"""
    env, sections, cur = "none", [], None
    for line in open(path):
        m = re.match(r"#= (\w+) =#\s*$", line)
        if m:
            cur = [m[1], ""]; sections.append(cur); continue
        if cur is None:
            if m := re.match(r"# env: (\w+)", line): env = m[1]
            continue
        cur[1] += line
    return env, [(n, c) for n, c in sections]


def _repl(name, steps, reps=8, **kw):
    return dict(name=f"repl.{name}", cat="repl", kind="repl", steps=steps, reps=reps, **kw)


def suite():
    B = []
    add = B.append
    # ---- startup
    S = dict(cat="startup", kind="cmd", env="none")
    add(dict(S, name="startup.version", args=["--version"], reps=25, raw=True))  # loader only: the runtime is not started
    add(dict(S, name="startup.e0", args=["-e", "0"], reps=40))
    add(dict(S, name="startup.e0.cold", args=["-e", "0"], reps=6, setup="drop_caches"))
    add(dict(S, name="startup.e0.t4", args=["-t4", "-e", "0"], reps=25))
    add(dict(S, name="startup.e0.tauto", args=["-tauto", "-e", "0"], reps=15))
    add(dict(S, name="startup.e0.nopkgimg", args=["--pkgimages=no", "-e", "0"], reps=15))
    add(dict(S, name="startup.e0.O0", args=["-O0", "-e", "0"], reps=15))
    add(dict(S, name="startup.e0.project", args=["-e", "0"], reps=15, env="mtk"))
    add(dict(S, name="startup.hello", args=["-e", 'println("hello")'], reps=25))
    add(dict(S, name="startup.E", args=["-E", "1+1"], reps=15))  # -E shows the value
    add(dict(S, name="startup.script", args=[os.path.join(WL, "hello_script.jl")], reps=15))
    add(dict(S, name="startup.startupfile", args=["-e", "0"], reps=15, startup_file=True))
    add(dict(S, name="startup.i", args=["-i", "-e", "exit()"], reps=15))  # loads the REPL without a terminal
    for lib in STDLIBS:
        add(dict(S, name=f"stdlib.{lib}", args=["-e", f"using {lib}"], reps=10))
    # ---- REPL in a pseudo terminal. Every benchmark is a fresh session; "prompt" is always measured.
    P = r"julia> "
    # The first prompt is drawn early, before the REPL is loaded; "ready" is the prompt that the loaded REPL draws.
    add(_repl("prompt", [("ready", "", P)], reps=20))
    add(_repl("prompt.cold", [("ready", "", P)], reps=5, setup="drop_caches"))
    add(_repl("prompt.banner_no", [("ready", "", P)], reps=10, args=["--banner=no"]))
    add(_repl("prompt.t4", [("ready", "", P)], reps=10, args=["-t4"]))
    add(_repl("eval", [("eval", "40+2\r", r"(?m)^42\s")]))
    add(_repl("eval.typeahead", [("eval", "40+2\r", r"(?m)^42\s")], typeahead=True))
    add(_repl("eval.idle2s", [("eval", "40+2\r", r"(?m)^42\s")], idle=2.0))
    # backspace on an empty line makes the prompt blink; the keys typed next wait for the blink to end
    add(_repl("eval.afterbeep", [("eval", "\x7f40+2\r", r"(?m)^42\s")]))
    add(_repl("print", [("print", 'println("@@", 6*7, "@@")\r', r"@@42@@")]))
    add(_repl("matrix", [("show", "[1.5 2.5; 3.5 4.5]\r", r"3\.5\s+4\.5")]))
    add(_repl("define_call", [("call", "f(x) = x^2 + 1; f(3)\r", r"(?m)^10\s")]))
    add(_repl("error", [("error", "sqrt(-1)\r", r"Stacktrace:[\s\S]*" + P)]))
    add(_repl("undefvar", [("error", "foo_undefined_xyz\r", r"UndefVarError[\s\S]*" + P)]))
    add(_repl("methoderror", [("error", '1 + "a"\r', r"MethodError[\s\S]*" + P)]))
    add(_repl("help", [("mode", "?", r"help\?> "), ("help", "sin\r", r"sine|Compute")]))
    add(_repl("tab", [("tab", "printl\t", r"println")], clear=True))
    add(_repl("tab.path", [("tab", "Base.Iterators.par\t", r"partition")], clear=True))
    add(_repl("pkg", [("mode", "]", r"pkg> "), ("status", "st\r", r"(Status|empty|No packages)[\s\S]*pkg> "), ("leave", "\x7f", P)]))
    add(_repl("shell", [("mode", ";", r"shell> "), ("run", "echo hi_$((6*7))\r", r"hi_42[\s\S]*shell> "), ("leave", "\x7f", P)]))
    add(_repl("using", [("using", "using LinearAlgebra\r", r"\n" + P), ("call", "det([1 2; 3 4])\r", r"-2\.0")]))
    add(_repl("time", [("time", "@time sum(rand(1000))\r", r"seconds")]))
    add(_repl("history", [("eval", "40+2\r", r"(?m)^42\s[\s\S]*" + P), ("up", "\x1b[A", r"40\+2"), ("eval2", "\r", r"(?m)^42\s")]))
    # ---- load: `using X` only
    for env, pk in ENVS.items():
        add(dict(name=f"load.{env}", cat="load", kind="phased", env=env, sections=[("load", f"using {pk}\n")], objcache="warm", reps=8))
    for env in ("plots", "makie", "data", "ode"):
        add(dict(name=f"load.{env}.cold", cat="load", kind="phased", env=env, sections=[("load", f"using {ENVS[env]}\n")], objcache="warm", reps=3, setup="drop_caches"))
    for env in ("plots", "makie", "ode", "mtk"):  # how much of a load is JIT work that the object cache hides
        add(dict(name=f"load.{env}@off", cat="load", kind="phased", env=env, sections=[("load", f"using {ENVS[env]}\n")], objcache="off", reps=5))
    # ---- ttfx: with the persistent JIT object cache off (raw compile cost), empty (first run ever) and warm (later sessions)
    for f in sorted(glob.glob(os.path.join(WL, "*.jl"))):
        w = os.path.basename(f)[:-3]
        if w == "hello_script": continue
        env, sections = parse_workload(f)
        for mode, reps in (("off", 3), ("cold", 2), ("warm", 3)):
            add(dict(name=f"ttfx.{w}@{mode}", cat="ttfx", kind="phased", env=env, sections=sections, objcache=mode, reps=reps))
    # ---- jit: compiler throughput (object cache off)
    J = dict(cat="jit", kind="cmd", env="none", objcache="off", reps=3)
    for w in ("jit_many_small", "jit_huge_fn", "infer_compiler"):
        add(dict(J, name=f"jit.{w}", args=[os.path.join(OLD_WL, f"{w}.jl")]))
    for lvl in ("-O0", "-O1", "-O3"):
        add(dict(J, name=f"jit.jit_many_small{lvl}", args=[lvl, os.path.join(OLD_WL, "jit_many_small.jl")]))
    add(dict(J, name="jit.jit_many_small.min", args=["--compile=min", os.path.join(OLD_WL, "jit_many_small.jl")]))
    add(dict(J, name="jit.jit_many_small@objcold", args=[os.path.join(OLD_WL, "jit_many_small.jl")], objcache="cold"))
    add(dict(J, name="jit.jit_many_small@objwarm", args=[os.path.join(OLD_WL, "jit_many_small.jl")], objcache="warm"))
    for n in (1, 2, 4):
        add(dict(J, name=f"jit.jit_parallel@t{n}", args=[f"-t{n}", os.path.join(OLD_WL, "jit_parallel.jl")]))
    for t in ("broadcast", "ranges", "sorting", "numbers"):
        add(dict(J, name=f"jit.test_{t}", args=[os.path.join(OLD_WL, "base_tests.jl"), t], reps=2))
    # ---- precompile: build all images of an environment into an empty cache
    for env in ENVS:
        add(dict(name=f"precompile.{env}@par", cat="precompile", kind="precompile", env=env, reps=1))
    for env in ("data", "ad", "plots"):
        add(dict(name=f"precompile.{env}@serial", cat="precompile", kind="precompile", env=env, reps=1,
                 extra_env={"JULIA_NUM_PRECOMPILE_TASKS": "1", "JULIA_IMAGE_THREADS": "1"}))
    for env in ("plots", "makie", "mtk"):  # everything is up to date: only the staleness checks
        add(dict(name=f"precompile.noop.{env}", cat="precompile", kind="cmd", env=env, reps=5, args=["-e", "using Pkg; Pkg.precompile()"]))
    return B
