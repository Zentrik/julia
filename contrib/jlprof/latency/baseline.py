#!/usr/bin/env python3
"""baseline.py OUT.json RESULTS.jsonl... [--variant nt] [--note TEXT]

Tables of baseline medians for the ideas page (ideas.py --html OUT --baseline OUT.json), from bench.py result files.
Later files win over earlier ones for the same benchmark, so pass the profiled single runs first and the timing runs last.
"""
import argparse, collections, json, statistics

from suite import ENVS  # environment -> the packages its benchmarks load

STARTUP = [("startup.version", "`julia --version` (loader only)"), ("startup.e0", "`julia -e 0`"), ("startup.e0.t4", "`julia -t4 -e 0`"),
           ("startup.e0.tauto", "`julia -tauto -e 0`"), ("startup.e0.nopkgimg", "`julia --pkgimages=no -e 0`"), ("startup.e0.O0", "`julia -O0 -e 0`"),
           ("startup.hello", "`julia -e 'println(\"hello\")'`"), ("startup.E", "`julia -E 1+1`"), ("startup.script", "a small script file"),
           ("startup.startupfile", "`julia -e 0` with a startup file"), ("startup.i", "`julia -i -e 'exit()'` (loads the REPL)"),
           ("startup.e0.project", "`julia -e 0` with the ModelingToolkit environment active"), ("startup.e0.cold", "`julia -e 0`, page cache dropped")]
REPL = [("repl.prompt", "ready", "start until the REPL takes input"), ("repl.eval", "eval", "first `40+2`"),
        ("repl.eval.afterbeep", "eval", "`40+2` typed after a backspace on the empty prompt"), ("repl.print", "print", "first `println`"),
        ("repl.matrix", "show", "first matrix shown"), ("repl.define_call", "call", "define and call a function"),
        ("repl.error", "error", "first error with a stack trace (`sqrt(-1)`)"), ("repl.undefvar", "error", "first undefined variable"),
        ("repl.methoderror", "error", "first MethodError (`1 + \"a\"`)"), ("repl.help", "mode", "first `?`"), ("repl.help", "help", "first help query (`sin`)"),
        ("repl.tab", "tab", "first tab completion"), ("repl.pkg", "mode", "first `]`"), ("repl.pkg", "status", "`st` in Pkg mode"),
        ("repl.shell", "mode", "first `;`"), ("repl.using", "using", "`using LinearAlgebra`"), ("repl.time", "time", "first `@time`")]
JIT = [("jit.jit_many_small", "1500 small functions, each compiled and called once"), ("jit.jit_many_small-O0", "the same at `-O0`"),
       ("jit.jit_many_small.min", "the same with `--compile=min`"), ("jit.jit_many_small@objwarm", "the same with a warm object cache"),
       ("jit.jit_huge_fn", "a few very large functions"), ("jit.infer_compiler", "inference only: the compiler inferring itself"),
       ("jit.jit_parallel@t1", "800 functions compiled from 1 thread"), ("jit.jit_parallel@t4", "the same from 4 threads")]


def med(xs): return statistics.median(xs) if xs else None
def ms(x): return "-" if x is None else f"{x * 1000:,.0f}" if x >= 0.1 else f"{x * 1000:.1f}"
def sec(x): return "-" if x is None else f"{x:.2f}" if x < 10 else f"{x:.1f}"


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("out"); ap.add_argument("files", nargs="+"); ap.add_argument("--variant", default="nt"); ap.add_argument("--note", default="")
    A = ap.parse_args()
    R = {}  # bench -> rows of the last file that has it
    for f in A.files:
        cur = collections.defaultdict(list)
        try:
            for l in open(f):
                r = json.loads(l)
                if r.get("variant") == A.variant and r.get("rc") == 0: cur[r["bench"]].append(r)
        except FileNotFoundError: continue
        R.update(cur)
    n = lambda b: len(R.get(b, []))
    wall = lambda b: med([r["wall"] for r in R.get(b, [])])
    sect = lambda b, s, k="wall": med([r["sections"][s][k] for r in R.get(b, []) if s in r.get("sections", {})])
    G = []

    rows = [[d, ms(wall(b)), str(n(b))] for b, d in STARTUP if n(b)]
    if rows: G.append(dict(title="Startup", note="Whole process, wall time.", cols=["What", "Median, ms", "Runs"], num=[0, 1, 1], rows=rows))

    rows = sorted(([b.split(".", 1)[1], ms(wall(b)), str(n(b))] for b in R if b.startswith("stdlib.")), key=lambda r: -float(r[1].replace(",", "")))[:10]
    if rows: G.append(dict(title="`using` a standard library", note="`julia -e 'using X'`, whole process. The ten slowest.", cols=["Library", "Median, ms", "Runs"], num=[0, 1, 1], rows=rows))

    rows = []
    for b, step, d in REPL:
        if not n(b): continue
        v = med([r["steps"][step] for r in R[b] if step in r.get("steps", {})])
        rows.append([d, ms(med([r["prompt"] for r in R[b]])) if b == "repl.prompt" else "", ms(v), str(n(b))])
    if rows: G.append(dict(title="REPL", note="A pseudo-terminal drives a real REPL. Step = from the last key press to the next prompt.",
                           cols=["Action", "Prompt drawn, ms", "Step, ms", "Runs"], num=[0, 1, 1, 1], rows=rows))

    rows = []
    for e, d in ENVS.items():
        b = f"load.{e}"
        if not n(b): continue
        rows.append([d, sec(sect(b, "load")), sec(sect(b, "load", "compile")), sec(sect(b + ".cold", "load")), str(n(b))])
    if rows: G.append(dict(title="Loading packages", note="`using` the packages of one environment, all precompiled. Cold = page cache dropped before the run.",
                           cols=["Environment", "Load, s", "Of which compiling, s", "Cold cache, s", "Runs"], num=[0, 1, 1, 1, 1], rows=rows))

    rows = []
    for e, d in ENVS.items():
        if not n(f"ttfx.{e}@off"): continue
        rows.append([d, sec(sect(f"ttfx.{e}@off", "first")), sec(sect(f"ttfx.{e}@warm", "first")), sec(sect(f"ttfx.{e}@off", "second")), str(n(f"ttfx.{e}@off"))])
    if rows: G.append(dict(title="First call in a package environment", note="A small typical workload after `using`, run twice in one process. The object cache keeps compiled code between sessions.",
                           cols=["Environment", "First run, object cache off, s", "First run, cache warm, s", "Second run, s", "Runs"], num=[0, 1, 1, 1, 1], rows=rows))

    rows = []
    for b in sorted(R):
        if not (b.startswith("ttfx.base_") and b.endswith("@off")): continue
        w = b[len("ttfx.base_"):-4]
        rows.append([w, sec(sect(b, "first")), sec(sect(b.replace("@off", "@warm"), "first")), str(n(b))])
    if rows: G.append(dict(title="First call with Base and standard libraries only", note="Scripts that use only what ships with Julia.",
                           cols=["Workload", "First run, object cache off, s", "First run, cache warm, s", "Runs"], num=[0, 1, 1, 1], rows=rows))

    rows = [[d, sec(wall(b)), str(n(b))] for b, d in JIT if n(b)]
    if rows: G.append(dict(title="Compiling in a session", note="Whole process, wall time.", cols=["Workload", "Median, s", "Runs"], num=[0, 1, 1], rows=rows))

    rows = []
    for e, d in ENVS.items():
        b = f"precompile.{e}@par"
        if not n(b): continue
        r = R[b][-1]; s = wall(f"precompile.{e}@serial")
        rows.append([d, str(r.get("n_images", "")), sec(wall(b)), sec(med([x["user"] + x["sys"] for x in R[b]])), sec(s), str(n(b))])
    if rows: G.append(dict(title="Precompiling an environment from scratch", note="`Pkg.precompile()` with empty caches on 4 cores. Serial = one package at a time.",
                           cols=["Environment", "Images", "Wall, s", "CPU, s", "Serial wall, s", "Runs"], num=[0, 1, 1, 1, 1, 1], rows=rows))
    json.dump(dict(note=A.note, groups=G), open(A.out, "w"), indent=1)
    print(len(G), "groups,", sum(len(g["rows"]) for g in G), "rows ->", A.out)


if __name__ == "__main__":
    main()
