# Shared rules and tools for prototype agents (read this first, completely)

You are one of several agents working at the same time on ONE 4-core Linux VM (15 GB RAM, root, no hardware
performance counters). Goal of the whole effort: make Julia's compile latency smaller (startup, first REPL prompt,
package load, time to first execution, precompilation) and end with a ranked list of ideas. Each agent tests one idea
with a real code change or a real measurement. The orchestrator (not you) decides what is opened as a pull request.

## Layout

| Path | What |
|---|---|
| `/opt/jl/src` | git clone of JuliaLang/julia at commit `fde6b21ac` (= nightly 1.15.0-DEV.1444, 2026-12-24, LLVM 23). Read it freely. Do not commit or check out anything in it; make your own worktree (below). |
| `/opt/jl/build` | the base build of that commit (`/opt/jl/build/usr/bin/julia`). READ-ONLY. Variant name: `base`. |
| `/opt/jl/nt` | the official nightly binary of the same commit. READ-ONLY. Variant name: `nt`. |
| `/opt/jl/wt/<name>` | variant builds (a copy of `/opt/jl/build` with a patch). Yours only is the one with your name. |
| `/opt/jl/wt/src-<name>` | your source worktree (you create it). |
| `/opt/jl/patches/<name>*.diff` | where your patch(es) go. `/opt/jl/patches/membarrier-early.diff` is a finished startup fix (see below). |
| `/opt/jl/depot`, `/opt/jl/envs/<env>` | shared package depot and project environments (plots, data, makie, ode, mtk, flux, ...). READ-ONLY. |
| `/opt/jl/pc/<variant>/<env>` | compiled caches of a variant. `/opt/jl/pc/base` has the environments `none`, `plots`, `data` ready. `/opt/jl/pc/nt` has all 15, READ-ONLY (never delete or write there by hand). |
| `/home/user/julia/contrib/jlprof/latency` | the benchmark harness (`bench.py`, `suite.py`, `report.py`, `profile.py`, `workloads/`). READ-ONLY for you. |
| `/opt/jl/jlprof/build/jlprof` | eBPF sampling profiler; guide: `/tmp/claude-0/s/846713419066/scratchpad/understand/jlprof_guide.md` |
| `/tmp/claude-0/s/846713419066/scratchpad/understand/landscape_*.md` | research reports (startup, loading, ttfx, precompile, llvm, frontend_runtime, benchmarks) with measurements, code pointers (file:line at `fde6b21ac`) and upstream status. Their work files are in `understand/<lens>_work/`. Your task names the sections to read. |
| `/tmp/claude-0/s/846713419066/scratchpad/proto/<name>/` | your work directory (scripts, raw outputs, report). |
| `/opt/jl/results/nt_*.jsonl`, `/opt/jl/prof/reports_nt/`, `/opt/jl/trace/nt/` | baseline of the nightly: timings, per-benchmark profile reports, `--trace-compile-timing` logs. They are still being produced; use what exists, never write there. |

## The machine lock (most important rule)

Timed runs are only valid when nothing else runs. Everything that uses a CPU for more than about two seconds must
hold the machine lock:

- prefix the command with `/opt/jl/bin/excl`, e.g. `/opt/jl/bin/excl make -C /opt/jl/wt/NAME/src -j4`;
- `bench.py` and `/opt/jl/bin/abrun` take the lock themselves for each single run. NEVER start them under `excl`
  and never call `excl` inside a command given to them: they would wait for themselves forever;
- hold the lock only for the command, never while you think. A locked command should take under 15 minutes;
- waiting for the lock can take many minutes (a long baseline run and other agents share it). That is normal.
  Start long things in the background (`run_in_background`, or `nohup setsid CMD > LOG 2>&1 &`) and poll the log
  with short sleeps instead of blocking; use the waiting time to read code.
- quick, light commands (grep, reading files, `git diff`, a `julia -e` that takes under 2 s) need no lock.

Stop only processes that you started. Do not touch other agents' directories. Do not push anything, do not open
pull requests, do not post on GitHub. Do not run state-changing git commands inside `/opt/jl/build` or `/opt/jl/wt/<name>`
(the copies share git metadata with the base build); `git diff`/`git status` in your own `src-<name>` worktree is fine.
Disk is limited: ONE variant directory (2.2 GB) per agent unless your task says otherwise.

## Making a variant

```sh
git -C /opt/jl/src worktree add --detach /opt/jl/wt/src-NAME fde6b21ac     # once; edit sources here
git -C /opt/jl/wt/src-NAME diff > /opt/jl/patches/NAME.diff
/opt/jl/bin/excl /opt/jl/bin/mkvariant NAME /opt/jl/patches/NAME.diff            # C/C++ only: rebuilds src/ and cli/ (2-4 min)
/opt/jl/bin/excl /opt/jl/bin/mkvariant NAME --full /opt/jl/patches/NAME.diff     # Julia sources changed: full `make` (12-15 min)
```

`mkvariant` copies `/opt/jl/build` to `/opt/jl/wt/NAME` on first use, applies the patches with `patch -p1` and builds.
It cannot re-apply a changed patch. To iterate, copy the changed files and rebuild:

```sh
cp /opt/jl/wt/src-NAME/src/gf.c /opt/jl/wt/NAME/src/gf.c
/opt/jl/bin/excl make -C /opt/jl/wt/NAME/src -j4 && /opt/jl/bin/excl make -C /opt/jl/wt/NAME/cli -j4     # C/C++ only
/opt/jl/bin/excl make -C /opt/jl/wt/NAME -j4                                                               # after Julia changes
```

A C/C++-only variant keeps the system image of the base build, so it can use the package caches in `/opt/jl/pc/base`.
A `--full` variant has a new system image: every package cache must be rebuilt for it (use `"pc": "/opt/jl/pc/NAME"`),
so restrict such a variant to benchmarks with `env=none` unless you really need a package environment (then `plots`
or `data` only; priming them takes 1-2 minutes each and happens automatically in `bench.py`).

Startup-sensitive work: every `julia` process of this nightly waits 8-24 ms at exit (a fresh upstream regression,
fixed by `/opt/jl/patches/membarrier-early.diff`; built as `/opt/jl/wt/mb`, variant `mb`). If your measurements are at
the millisecond level, build your variant WITH that patch too (`mkvariant NAME /opt/jl/patches/membarrier-early.diff
/opt/jl/patches/NAME.diff`) and compare against `mb`, not `base`.

## Measuring

Harness (interleaves variants round by round, one process at a time, takes the lock per run):

```sh
cd /home/user/julia/contrib/jlprof/latency
cat > $W/variants.json <<'J'
{"base": {"julia": "/opt/jl/build/usr/bin/julia", "pc": "/opt/jl/pc/base"},
 "NAME": {"julia": "/opt/jl/wt/NAME/usr/bin/julia", "pc": "/opt/jl/pc/base"}}
J
python3 bench.py list --filter 'REGEX'                     # what exists: startup.*, repl.*, stdlib.*, load.*, ttfx.*@{off,cold,warm}, jit.*, precompile.*
LAT_VARIANTS=$W/variants.json python3 bench.py run $W/ab.jsonl --variants base,NAME --filter 'REGEX' --reps N
python3 report.py $W/ab.jsonl                               # medians per benchmark and variant, with the parts of a run
python3 report.py $W/ab.jsonl --ab base,NAME                # paired by round: median of per-round ratios, 95% interval, rounds that agree
```

(Updated 02:15 UTC: the harness now alternates which variant goes first, runs the variants of a round back to back under
one hold of the lock, and records CPU contention per run; `report.py --ab` pairs the runs of a round, shows how many
rounds agree in direction and marks `**` only when the interval excludes zero AND every round agrees (5+ rounds).
`report.py --clean 0.02` leaves out runs that were disturbed by other processes. Prefer these paired numbers.)

`precompile.*` benchmarks DELETE the caches of their environment in the variant's `pc` directory before rebuilding them.
Never run them with a variant whose `pc` is `/opt/jl/pc/base` or `/opt/jl/pc/nt`: give both sides private directories,
e.g. `"pcbase": {"julia": "/opt/jl/build/usr/bin/julia", "pc": "/opt/jl/pc/NAME/a"}` and
`"pcnew": {"julia": "/opt/jl/wt/NAME/usr/bin/julia", "pc": "/opt/jl/pc/NAME/b"}`, and remove those directories when done.
Small environments for that: `units` (15 s), `stats` (11 s), `dev` (32 s), `ad` (38 s), `data` (55 s), `plots` (73 s)
of wall time on 4 cores; the others take 1.5 to 6 minutes each.

A variant entry may carry `"flags": ["-O1"]` and `"env": {"VAR": "value"}`. `ttfx.X@off` runs with the persistent JIT
object cache disabled (raw compile cost), `@cold` with an empty one, `@warm` with a filled one. Workload sources are in
`workloads/`; `suite.py` defines every benchmark.

Anything else: `/opt/jl/bin/abrun -n 7 LABEL=COMMAND LABEL=COMMAND ...` runs shell commands interleaved under the lock
and prints median/min/spread of wall time, CPU time and of every `@@ name value` line the command prints
(`/opt/jl/bin/abrun -h`). Example:

```sh
E='JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0'
/opt/jl/bin/abrun -n 9 base="$E /opt/jl/build/usr/bin/julia --startup-file=no $W/t.jl" new="$E /opt/jl/wt/NAME/usr/bin/julia --startup-file=no $W/t.jl"
```

Rules for numbers:
- Nightly has a persistent JIT object cache that is ON by default and shared in `~/.julia`. For every ad-hoc run set
  `JULIA_OBJCACHE=0` (raw cost) or a private `JULIA_OBJCACHE_PATH=$W/oc...`; never leave the default.
- Use `JULIA_DEPOT_PATH=/opt/jl/pc/<variant>/<env>:/opt/jl/depot:` (the trailing colon keeps the bundled stdlib caches)
  and `--startup-file=no`. For a package environment also `JULIA_PROJECT=/opt/jl/envs/<env>`, `JULIA_PKG_OFFLINE=true`,
  `JULIA_PKG_PRECOMPILE_AUTO=0`.
- Always interleave base and variant; sequential blocks are useless on this VM (drift of tens of percent was seen).
  At least 5 rounds for effects above 5%, at least 30 for millisecond-level startup effects. Report median, min, n.
- Say for every number whether it is measured or an estimate. A negative or null result is a good result: report it plainly.
- Check at least one guard benchmark: something your change could make slower (run-time speed of affected code,
  memory, startup, image size).

## Tests and quality

Run the test sets that cover what you touched, under the lock, in your variant:
`cd /opt/jl/wt/NAME && JULIA_TEST_FAILFAST=1 /opt/jl/bin/excl ./usr/bin/julia --startup-file=no test/runtests.jl SET...`
(stdlib sets by name, e.g. `REPL`, `Test`, `Profile`; some take 5+ minutes: pick the relevant ones).
Follow the code style around you. Comments in code: short, about why. Do not reformat unrelated code.
If your change touches C/C++ under `src/`, note which files, so the orchestrator can run the Clang static analysis.

## What to deliver

1. `/opt/jl/patches/<name>.diff` (or several, `<name>-<part>.diff`), made with `git diff` in your worktree, applying to `fde6b21ac`.
2. `/tmp/claude-0/s/846713419066/scratchpad/proto/<name>/report.md`: what you changed and why; exact commands; tables of
   measured results (base vs variant, median/min/n); guard results; tests run and their outcome; what is unfinished;
   risks; how likely upstream would take it and what would have to be true; overlap with upstream work named in the reports.
3. The structured summary you return (same content in short form). Never invent a number; leave fields empty instead.

## Second batch (added 02:40 UTC): the machine is very busy, and disk is short

- About 17 agents share the one machine lock now. A lock request can wait 10-30 minutes. Do ALL reading, design and
  patch writing first, then ask for the machine in few, well prepared steps: one build that carries every switch you
  need (see below), one script that runs all your measurements. Never hold the lock while you think. Do not poll more
  often than every 60-120 s; read code or write the report while you wait.
- Disk: about 30 GB are free for everybody. ONE variant directory per agent (2.2 GB), plus private cache directories
  only for the environments you need. Delete private `pc` directories and scratch build outputs when you are done
  (keep the variant itself for the reviewer).
- One build, several experiments: put each independent change behind a switch that is read at run time, so that one
  variant gives several A/B comparisons against ITSELF with the switch off (this also removes build-to-build noise).
  In C/C++ read an environment variable once into a static. In Base (e.g. `base/loading.jl`) `get(ENV, "JULIA_X", "")`
  works at run time. Inside the Compiler module ENV is not available: use `ccall(:getenv, Cstring, (Cstring,), "X")`
  at the point of use or cache it in a `Ref` that is filled on first use (a value computed while the system image is
  built would be frozen into the image). Always ALSO compare the variant with every switch off against `base`, to show
  that the switches themselves cost nothing. The final patch must not contain the switches unless the feature is
  meant to be optional: say in the report what the patch without switches looks like.
- `landscape_inference.md` (inference and the Julia-level optimizer) exists now in the same reports directory.
- The paired harness report (`report.py --ab`) and `/opt/jl/bin/abrun` hold the lock for a whole round, so the two sides
  of a pair see the same machine state. Use them; do not time by hand.
- A finished, tested change to stack-trace lookup exists as `/opt/jl/patches/symname-lazy2.diff` and
  `/opt/jl/patches/stacktrace-skipc.diff` (variant `/opt/jl/wt/st`, a `--full` build with its own caches in `/opt/jl/pc/st`).
  It makes `stacktrace(bt)` skip C frames before looking them up (`StackTraces.lookup(ip, skip_c::Bool)`).

## Variants are overlays now (added 02:45 UTC)

`mkvariant` no longer copies the base build for a NEW variant: `/opt/jl/wt/NAME` is a copy-on-write overlay mount of
`/opt/jl/build`; only files that the build rewrites are stored (in `/opt/jl/ovl/NAME/upper`). Use it exactly as before
(edit or copy files under `/opt/jl/wt/NAME`, run `make` there). Differences that matter:
- delete a variant with `umount /opt/jl/wt/NAME; rm -rf /opt/jl/wt/NAME /opt/jl/ovl/NAME` (never `rm -rf` a mounted one);
- if `/opt/jl/wt/NAME` is suddenly empty (the mount was lost), run `/opt/jl/bin/mkvariant NAME` with no patch to mount it again;
- do not create variants by hand with `cp -a /opt/jl/build ...`: disk is short;
- variants that existed before (mb, st, imgfaults, lazycodegen, macrointerp, optnone) are plain copies and stay as they are.

## Priority jobs (added 02:55 UTC)

The orchestrator's baseline run has priority on the machine for about the next hour (it takes the machine for up to 150 s,
then leaves at least 40 s to everybody else). `excl`, `abrun` and `bench.py` handle this by themselves: they wait while a
priority job wants the machine. Always go through them; never call `flock /opt/jl/machine.lock` directly.
