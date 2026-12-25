# Latency benchmarks and measurement methodology: what exists, what was published, and what to run here

Lens: "Existing latency benchmarks and measurement methodology" (understand-prior-work phase).
Written 2026-12-25 (UTC). Upstream tree: `/opt/jl/src` at `fde6b21ac` (nightly 1.15.0-DEV.1444, LLVM 23.1.4).

## 0. Provenance and limits of this report

- Nothing was benchmarked for this report. No Julia process was started. Every number below is one of:
  - **published by upstream**: read from the public JSON API of `https://perf.julialang.org` on 2026-12-25 (files kept in `/tmp/claude-0/s/846713419066/scratchpad/understand/bench_lens/`), measured by upstream CI on Apple M2 (TTFX) or Apple M6 (runtime benchmarks) machines;
  - **measured earlier by the main session on this VM**: read from `/opt/jl/logs/`, `/opt/jl/probe/`, `/opt/jl/results/` and the scratchpad `*.jsonl` files; I only re-read them;
  - **from memory** (repository memory notes; listed in section 12);
  - **estimate**: marked as such.
- File and line references are to `/opt/jl/src` at `fde6b21ac` unless a different root is given.
- Upstream driver sources were downloaded (as untrusted data) from `raw.githubusercontent.com/JuliaCI/julia-buildkite/main/utilities/ttfx/` into `/tmp/claude-0/s/846713419066/scratchpad/understand/bench_lens/dl_ttfx/`; line numbers for `ttfx_bench.jl`, `ttfx_compare.jl`, `ttfx_metrics.jl`, `ttfx_ci.sh` refer to those copies.

## 1. Summary

1. Upstream now has a complete, public latency-measurement stack, and it has numbers for exactly the nightly commit this project uses. `perf.julialang.org` runs 43 tasks from `tecosaur/Julia-TTFX-Snippets` on every master build and on PRs that touch `src/`, `Compiler/`, `base/loading.jl` or `base/precompilation.jl`. For `fde6b21ac` (41 tasks measured, Apple M2, 4 threads, minimum over 2 ABBA blocks) it reports: precompile 776.5 s in total, cold load 7.6 s, cold run 53.2 s, warm load+run 19.9 s, startup 22.4 ms and 252 M instructions.
2. The upstream methodology is the part most worth copying: interleaved ABBA blocks, the minimum of 3 repeats per block, a regression counted only when every block agrees beyond a per-metric threshold and the samples do not overlap, repeats with the GC off, a "stdlibs first" copy of every task, an untimed warm-up load after precompiling, an idle "parked" process per build, and instruction counters next to wall time.
3. This VM cannot count instructions: there is no hardware PMU, the MSR event source exposes only `tsc` and `smi`, and `/usr/bin/perf` is a wrapper with no tool for kernel 6.18.44-fc. What does work: wall time, CPU time from `wait4`, `/proc/<pid>/schedstat`, the steal column of `/proc/stat`, CPU pressure in `/proc/pressure/cpu`, context-switch and page-fault counts, `strace`, `valgrind` 3.22.0, and the eBPF profiler the main session built.
4. Noise here is large. Forty consecutive runs of `julia --startup-file=no -t4,0 --gcthreads=1,0 -e 0` recorded by the main session (`/opt/jl/probe/hf.json`) range from 39.5 ms to 64.3 ms with a median of 48.1 ms: a spread of 51% of the median and a standard deviation of 14% of the mean. The open upstream loading PRs are worth 1% to 6% each on upstream's suite. Unpaired wall-clock comparison cannot resolve effects of that size on this machine.
5. The main session's suite (`/home/user/julia/contrib/jlprof/latency/`) already covers startup, REPL actions, load, TTFX in three object-cache states, JIT and precompile. Its gaps against upstream practice are in section 10. The largest are: variants always run in the same order, no paired or blocked verdict, no GC-off or stdlibs-first runs, compile traces are written but never read, and none of its workloads are the upstream tasks, so results cannot be compared with `perf.julialang.org` or with an upstream PR report.
6. Section 11 defines twelve benchmarks, best first. The first four are cheap and change what can be concluded from everything else: ABBA blocks with an all-blocks-agree verdict; the upstream TTFX suite run locally with upstream's own driver; a deterministic "compile census" from the trace files; contention gating from PSI and steal counters.

## 2. How latency is measured today: hooks built into Julia

### 2.1 Command-line and macro hooks (no rebuild needed)

| Hook | What it reports | Where |
|---|---|---|
| `--trace-compile={stderr,FILE}` | one `precompile(Tuple{...})` line per method compiled in the session; recompiles get a trailing ` # recompile` | option text `src/jloptions.c:364-374`, parsing `:1006-1016`; writer `record_precompile_statement`, `src/gf.c:4164-4200` |
| `--trace-compile-timing` | prefixes each line with `#= %6.1f ms =#` | `src/gf.c:4186-4187` |
| `@trace_compile expr`, `@trace_dispatch expr` | the same for one expression | `jl_force_trace_compile_timing_enable`, `src/gf.c:4125-4137` |
| `--trace-dispatch`, `--trace-eval={loc,full,no}`, `--task-metrics=yes` | dynamic dispatches, top-level evaluation, per-task CPU time | `src/jloptions.c:364-374` |
| `@time`, `@timed` | wall, allocations, GC %, compile % and recompile % | `base/timing.jl:741-764` |
| `Base.cumulative_compile_time_ns()` / `cumulative_compile_timing(true)` | process-wide (compile ns, recompile ns) | `base/timing.jl:120-131` |
| `@time_imports using X` | per package image: time, % compilation, % recompilation | `base/timing.jl:773`; implementation `base/loading.jl:1568-1647` |
| `Base.Precompilation.precompilepkgs(; timing=true)` / `Pkg.precompile(; timing=true)` | seconds per package (0.1 s granularity) | `base/precompilation.jl:1324-1327`, `:1426-1447` |
| `Base.Precompilation.precompilepkgs(; verbose=true)` | per package: total, include, (deps), (comp), methods, img-gen, cache bytes, peak RSS | formatter `base/precompilation.jl:397-449`, docs `:1328-1345`; worker side `base/loading.jl:3912-3913`, `:3977`, `:4042` |
| `Base.PRECOMPILE_TRACE_COMPILE[] = "stderr"` | `--trace-compile` inside precompile workers | `base/loading.jl:3974`, `:4025-4026` |
| `JULIA_LLVM_ARGS="-time-passes"` | LLVM pass timers at exit | `src/codegen.cpp:11767`, `:11809-11811`; `src/pipeline.cpp:933`, `:1052` |
| `JULIA_LLVM_ARGS="-time-trace -time-trace-file=F"` | Chrome/Perfetto trace of JIT and AOT compilation | `src/codegen.cpp:11813-11822`; spans `src/jitlayers.cpp:1134`, `:1615`; `src/aotcompile.cpp:1707`, `:1782`, `:2088-2089`; written at exit `src/jitlayers.cpp:2248-2258`; test `test/cmdlineargs.jl:323-328` |
| `JULIA_IMAGE_TIMINGS=1` | per-shard timers of package image codegen | `src/aotcompile.cpp:1987-2019` |
| `JULIA_OBJCACHE=0`, `JULIA_OBJCACHE_PATH`, `JULIA_OBJCACHE_LOG`, `JULIA_OBJCACHE_CAPACITY` | JIT object cache off, relocated, logged, capped | `src/objcache.cpp:56`, `:70`, `:102`, `:219`; `doc/src/manual/environment-variables.md:198-208` |
| `ccall(:jl_debug_method_invalidation, Any, (Cint,), 1)` | log of invalidations caused by method definitions | `src/gf.c:2272-2284`; `doc/src/devdocs/diagnostics.md:13-14` |
| `Base.ReinferUtils.debug_method_invalidation(true)` | log of package-image code rejected while loading | `Compiler/src/reinfer.jl:12-14`; used in `test/precompile.jl:1139` |
| `ENABLE_JITPROFILING=1`, `ENABLE_GDBLISTENER=1` | perf/VTune/gdb symbols for JIT code | `src/codegen.cpp:11832`, `:11843` |

Facts that decide how these can be used as benchmarks:

- **`--trace-compile-timing` times are inclusive and nested.** `jl_compile_method_internal` starts the clock at `src/gf.c:4513`, runs inference and `jl_compile_codeinst` (`:4557`), and records `jl_hrtime() - compilation_start` (`:4558`, `:4564-4565`). A method compiled while another is being compiled is counted in both lines. A sibling agent measured ten lines summing to 279.6 ms in a process that ran about 250 ms (`/tmp/claude-0/s/846713419066/scratchpad/understand/jlprof_guide.md`, section 10.3). Do not add these times up; count the lines and use `cumulative_compile_time_ns` for totals. Upstream fixed the nested case in `be59100b` (#59363) and added inference time in `888c2c32` (#59220).
- **A line is written only when `did_compile && codeinst->owner == jl_nothing`** (`src/gf.c:4564`), and never for opaque-closure methods or signatures with free type variables (`:4174-4179`). The count is therefore "native compiles of ordinary methods", which is what a user waits for.
- **`is_recompile`** is set when an older CodeInstance of the same MethodInstance already had native code (`src/gf.c:4517-4521`): the direct, countable cost of invalidation.
- **`@time_imports` starts timing inside `_include_from_serialized`** (`base/loading.jl:1575-1647`): it covers restoring the image, `ReinferUtils.insert_backedges_typeinf` (`:1620-1621`) and `__init__`, and excludes locating the package, staleness checks and header reads. So `using X` wall time minus the sum of its lines is the loader's own overhead. `66879e7d` (#63755) stopped charging the report printing to the package.
- **`Pkg.precompile` forwards `timing` but not `verbose`** (`/opt/jl/nt/share/julia/stdlib/v1.15/Pkg/src/API.jl:1413`, `:1478`). The include/deps/comp/img-gen breakdown needs a direct `Base.Precompilation.precompilepkgs(; verbose=true)` call, or the interactive `v` key.
- **`-time-passes` forces image codegen onto one thread** (`src/aotcompile.cpp:2226`, citing an LLVM thread-safety bug), so its totals describe a different schedule from a normal precompile. `-time-trace` has no such restriction, but every process writes the same file name at exit, so trace one worker at a time.
- **The first prompt is drawn before the REPL stdlib loads** (`base/client.jl:685-698`, called at `:743`). Time to the first `julia> ` is not time to an interactive session.

### 2.2 Hooks that need a special build

- `JL_TIMING` zones compile to nothing unless one of `USE_TRACY`, `USE_ITTAPI`, `USE_NVTX`, `USE_TIMING_COUNTS`, `USE_APPLE_OSLOG` is defined (`src/timing.h:71-78`). All default to off in `Make.inc` (`WITH_DTRACE :118`, `WITH_ITTAPI :121`, `WITH_TRACY :127`, `WITH_TIMING_COUNTS :134`).
- Subsystems (`src/timing.h:167-198`): ROOT, GC, LOWERING, PARSING, INFERENCE, CODEGEN, METHOD_LOOKUP_SLOW/FAST, CODEINST_COMPILE, LLVM_JIT, METHOD_MATCH, TYPE_CACHE_LOOKUP/INSERT, STAGED_FUNCTION, MACRO_INVOCATION, AST_COMPRESS/UNCOMPRESS, SYSIMG_DUMP, NATIVE_AOT, ADD_METHOD, LOAD_MODULE, LOAD_IMAGE, VERIFY_IMAGE, VERIFY_IR, SAVE_MODULE, INIT_MODULE, LOCK_SPIN, STACKWALK, DL_OPEN, JULIA_INIT, CORE_COMPILER. Counters (`:201-207`): Invalidations, HeapSize, JITSize, JITCodeSize, JITDataSize, ImageSize.
- `WITH_TIMING_COUNTS=1` prints a "JULIA TIMINGS" table (self and total cycles per subsystem) and "JULIA COUNTERS" at exit (`src/timing.c:71-117`). The clock is `cycleclock()`, so on this VM the "cycles" are TSC ticks and include time the thread was descheduled.
- Tracy 0.13.1 is bundled; LLVM passes are Tracy zones (`src/pipeline.cpp:934-936`); `tracy_csvexport -e` gives self time per zone (`doc/src/devdocs/external_profilers.md`). Julia-side zones use `Compiler.@zone` (`Compiler/src/utilities.jl:7`), for example `base/loading.jl:1620` "CC: INSERT_BACKEDGES", `:3107` "LOAD_Require", `:3902` "PRECOMPILE_INCLUDE", `:4207` "PRECOMPILE_LINK".
- USDT probes (`doc/src/devdocs/probes.md`, `contrib/bpftrace/`) cover GC and task scheduling only; there is no compile or load probe. The official nightly has no `.note.stapsdt` section (checked with `readelf -n` on `/opt/jl/nt/lib/julia/libjulia-internal.so*`: 0 probes).

### 2.3 A count-based guard already in the test suite

`stdlib/REPL/test/precompilation.jl:15-44` starts `julia --trace-compile=F -q --startup-file=no -i` on a pty with `TERM=""`, presses Enter twice and asserts that the number of `precompile(` lines is at most `expected_precompiles = 0` (`:40`). It is the model for a noise-free latency metric: count compiles, do not time them.

`contrib/generate_precompile.jl` is the other end of that contract: the system image's precompile workload is collected with `--trace-compile` from scripted sessions. Upstream tracks its size: 443 statements on x86_64 Linux at `fde6b21ac` (`perf.julialang.org/api/sysimage/summary`).

### 2.4 Official user-facing guidance

`doc/src/manual/performance-tips.md:1468-1625` recommends `@time @eval`, `@time @time_imports @trace_compile using X`, `--startup-file=no`, PrecompileTools, SnoopCompile, `--trace-eval`, `Base.PRECOMPILE_TRACE_COMPILE[] = "stderr"`, Tracy for precompilation, and the `i` key during precompilation for a profile peek. SnoopCompile 3 (`@snoop_inference`, `@snoop_invalidations`, built on `Compiler.Timings`, `Compiler/src/typeinfer.jl:11-90`, and on the hooks `jl_dump_compiles` and `jl_dump_llvm_opt`, `src/jitlayers.cpp:145-150`) is a package-author tool for finding inference triggers; it is not used by any upstream tracker.

## 3. The upstream benchmark stack

### 3.1 perf.julialang.org

Repository `JuliaCI/julia-ci-timing`; linked from the README badge since `49717ff0` (#61668). It stores CI results in SQLite and serves a JSON API, a Datasette (`/db/ci-timing`, 70 tables) and a machine guide (`/llms.txt`). The in-tree agent skill `doc/src/devdocs/agents/skills/perf-site/SKILL.md` (`3c0f56de`, #64764) points at it. Useful endpoints:

- `/api/ttfx/summary?since=YYYY-MM-DD`: every master build with per-task values for 22 metrics, plus the reference series (`releases`, `lts`, `branch_nightly`, `opt`).
- `/api/commit/<sha or PR number>`: everything measured for one commit or pull request.
- `/api/ttfx/prs`: latest head-against-merge-base comparison of every open PR that has one (223 on 2026-12-25).
- `/api/runtime/summary`, `/api/sysimage/summary`, `/api/pkgeval/package/<name>`.

Tables relevant here (descriptions from `/db/-/metadata.json`): `ttfx_jobs`, `ttfx_results`, `ttfx_samples` (every record, so other statistics than the minimum can be recomputed), `ttfx_startup`, `ttfx_traces` and `ttfx_recompiles` (from one untimed `--trace-compile --trace-compile-timing` run per task), `ttfx_invalidation_causes`, `ttfx_packages` and `ttfx_package_sets` (resolved package versions per task), `ttfx_prs`, `sysimage_jobs`, `sysimage_stdlibs`, `pkgeval_results` (only `duration_s` of the test run; PkgEval is not a latency benchmark).

### 3.2 The TTFX job

Source: `JuliaCI/julia-buildkite`, `utilities/ttfx/`. Live since 2026-09-07 according to the 1.13 highlights post (https://julialang.org/blog/2026/09/julia-1.13-highlights/). It runs on macOS aarch64 agents (Apple M2):

- on every master build;
- on PRs touching `src/`, `Compiler/`, `base/loading.jl`, `base/precompilation.jl` (`dl_ttfx/paths.txt`) or labelled `needs TTFX check`, head against the master build of the merge base;
- as references: the newest release and the LTS weekly (2026-12-13 and 2026-12-20 in the data), the release-branch nightly several times a week (five jobs between 2026-12-11 and 2026-12-20), and a PGO+ThinLTO build ("opt") daily.

Workload: every task directory in `tecosaur/Julia-TTFX-Snippets` (43 at snippets commit `a322fa68`), minus `JET/Type-Stability-Analysis` and `Enzyme/Gradient-Of-Square-Norm` (`dl_ttfx/exclude.txt`). A task is a small project plus a script with three markers: `__t1 = time()` before `using`, `__t2` after it, `__t3` after the work.

What is measured per task and build (`ttfx_bench.jl:617-675` is the sequence):

1. clear compiled code, then `julia --startup-file=no --project=P -e 'using Pkg; t = @elapsed Pkg.precompile(); ...'` with `JULIA_PKG_PRECOMPILE_AUTO=0` (`:681-685`) gives **precompile**;
2. one untimed warm-up load (the first process that loads fresh package images pays a one-time OS cost: 55 to 110 ms per task, up to 670 ms, on macOS);
3. clear the object cache, then 3 runs of `julia --startup-file=no --project=P script.jl` (`:627`): the first gives **load (cold)** and **run (cold)**, the later ones **warm** and **warm_run**;
4. the same 3 runs with the GC disabled (`TTFX_GC=off`, one forced collection after load, excluded) give the `*_gcoff` metrics;
5. one untimed run for hardware counters (macOS only: `thread_selfcounts`, `proc_pid_rusage`);
6. one run in a copy of the project that depends on every stdlib and imports them all before `__t1`: **load_stdlibs**, **run_stdlibs**;
7. one untimed run with `--trace-compile=F --trace-compile-timing` and both invalidation logs: **recompiled**, **recompile_s**, **invalidated**.

Before the tasks it times startup (`:822`: `julia --startup-file=no -e ''`) and the REPL to its first prompt (`:747`: `julia --startup-file=no --history-file=no --color=no --banner=no` on a pty with `TERM=xterm`), 30 runs each per build and block, the builds alternating run to run, the first run of a block discarded, the block summarised by its median.

Defaults in `ttfx_ci.sh:20-44`: `TTFX_THREADS=4` (exported as `JULIA_CPU_THREADS`), `TTFX_BLOCKS=2`, `TTFX_REPEATS=3`, `TTFX_STARTUP_RUNS=30`, `TTFX_STDLIBS=on`, `TTFX_COUNTERS=on`.

### 3.3 Runtime benchmarks with compiler categories

`JuliaCI/julia-ci-benchmarks`: 214 benchmarks in 14 categories, run on Apple M6 machines with 3 blocks. Two categories measure compile throughput:

- `compiler` (15): define_methods, define_structs, eval_toplevel, first_call, infer_base_new_type, infer_workload, llvm_large_function, llvm_unrolled_block, lower_closures_kwargs, lower_file, lower_large_function, macroexpand_block, method_invalidate, parse_file, parse_short. Run with the object cache off.
- `inference` (16): abstract_broadcast, abstract_numeric, abstract_show, abstract_show_collections, infer_many_const_calls, infer_many_constprop_entries, infer_many_invoke_calls, infer_many_local_vars, infer_many_method_matches, infer_many_opaque_closures, infer_rand, infer_sort, optimize_many_invoke_calls, optimize_many_local_vars, optimize_many_method_matches, optimize_many_opaque_closures. Judged on instructions.

Its README states the design rule "processes, not samples": every driver tested showed 6% to 11% spread in the minimum across fresh processes however long each process sampled, so the budget goes to more processes. It needs no package installs and runs on 1.10 through master.

### 3.4 BaseBenchmarks and Nanosoldier

`.github/workflows/NanosoldierDaily.yml` (added by `40922265`, #63589) posts `@nanosoldier runbenchmarks(isdaily = true, priority = "low")` every day at 10:00 UTC. BaseBenchmarks has 4823 benchmarks in 23 groups; only `inference` (36) and `frontend` (1) concern compile latency. The `inference` group times `abstract interpretation`, `allinference` and `optimization` on fixed entry points, for example `allinference/REPL.REPLCompletions.completions` at 4.15 to 4.37 s (minimum, 2026-12-22 to 24, from `perf.julialang.org`).

### 3.5 Sysimage build stages

`sysimage_jobs` parses eight stage times from each build log: compiler, compiler_output, base, stdlibs, sysbase_output, precompile, sys_output, stdlib_pkgimages. They are tracked but never judged, with reason: on the shared x86_64 Linux builders the same stage varies 3x to 5x between builds (table in section 5.5).

### 3.6 Community trackers

- `tecosaur/Julia-TTFX-Snippets`: the task collection upstream now runs. Tasks run offline and write only to temp or cache directories.
- JuliaEcosystemBenchmarks (https://juliaecosystembenchmarks.github.io/web-explorer/): nightly runs of the same snippets over juliaup channels `lts`, `release`, `alpha`, `nightly`, plus a historical sweep of about 1000 registry snapshots, on one lab server at raised priority. CSV columns: `precompile_time`, `precompile_cpu`, `precompile_resident`, `loading_time`, `task_time`, `task_cpu`, `task_resident` (https://discourse.julialang.org/t/a-visual-log-of-loading-and-precompilation-times-for-many-packages-over-a-variety-of-julia-versions/133887, 2025-11-14).
- "Startup time of 1000 packages" (https://discourse.julialang.org/t/startup-time-of-1000-packages-53-slower-in-julia-1-12-vs-1-10/128343, 2025-04-23): install, parallel precompile and `import` of the 1000 most downloaded packages on a fresh installation; the average was 37% slower on 1.11 and 53% slower on 1.12 than on 1.10. Machine and cold or warm state are not stated.
- An earlier personal tracker was folded into `perf.julialang.org` (commit message of `49717ff0`).

## 4. Upstream methodology in detail

These are the rules the upstream drivers implement, with the measurements the READMEs give for them. All of the measurements in this section are upstream's, on Apple hardware.

1. **Processes, not samples.** Across eight fresh processes of one build (M4 Pro): wall time spread 6.5% to 12% of the median, cycles 0.4% to 4%, instructions 0.000% (`dl_rt/jcb_README_main.md`).
2. **ABBA blocks.** Arms run `base head head base`, reversed in alternate blocks; the first arm also alternates from task to task (`ttfx_bench.jl:20-27`). Each block pairs a head sample with a base sample taken next to it in time.
3. **Statistic.** Minimum over the repeats of a block for precompile, load and run; median of 30 for startup (single REPL startups differed by up to 13%, block medians by 0.1%).
4. **Verdict** (`ttfx_compare.jl:271-277`): a regression is robust when every block's ratio exceeds `1 + threshold`, the smallest head sample is above the largest base sample, and the medians differ by at least the floor. The suite geometric mean is judged per block against a tighter threshold (`:286-308`). Exit status 1 for a robust regression, 3 for improvements only.
5. **Thresholds** (`ttfx_metrics.jl`, per task / suite geomean / absolute floor):

   | metric | task | suite | floor |
   |---|---|---|---|
   | startup, startup to REPL prompt | 5% | - | 5 ms |
   | precompile | 8% | 2% | 0.25 s |
   | load (cold), startup+load, load (stdlibs first) | 10% | 2% | 0.10 s |
   | run (cold), load+run (warm), run (warm), run (stdlibs first) | 15% | 3% | 0.05 s |

6. **GC is separated.** One collection (about 25 ms on M2) landing in a phase of a few milliseconds gives a 2x to 3x ratio; three such tasks moved the stdlibs-first load geomean by 9%. Load and run are therefore judged both with the GC on and with it off, and a difference that only shows with the GC on, with the extra GC time taken from the other phase, is reported as "GC moved" and not counted (`ttfx_compare.jl:17-21`, `:346-357`).
7. **Startup and load are judged together.** `startup_load` is spawn to end of load, so work moved between startup and load cancels.
8. **No instrumentation inside a timed window.** One extra top-level statement was a 10% to 25% regression on tasks of a few milliseconds. Nothing may be compiled before `__t1`: the first native compile initialises the JIT. Invalidation logging slows loading by up to a sixth, so it runs in a separate untimed process.
9. **A parked idle process per arm** (`ttfx_bench.jl:231`: `julia --startup-file=no -e 'println(); read(stdin)'`). A build already mapped by a live process starts with about 1% fewer instructions and 0.5% less time; without the parked process, whichever arm ran last gets that advantage.
10. **Object cache state is explicit.** The cache directory is removed before the timed repeats, so repeat 1 is a cold-cache run and repeats 2 and 3 are warm (`clear_objcache!`, `ttfx_bench.jl:193-196`). The default depot is excluded from `JULIA_DEPOT_PATH` (`:200-205`).
11. **Instruction counters beside times.** Precompile instruction counts agreed within 0.01% over three runs where wall time differed by 3%; run-phase instructions within 0.1%, load within 1%; startup instructions within 0.2% where startup times differed by 17%. They are reported and never judged in the TTFX job. In the runtime suite cycles are primary with 3% tolerance, time 6%, the category geomean 1.5% in every block; a cycles change not explained by instructions must exceed 15% because code placement alone moves hot kernels 4% to 12%. A/A calibration there: median worst-block deviation 1.25%.
12. **Package releases are a confounder.** Master and release jobs resolve packages when the job starts, so a package release looks like a Julia change. The site now marks tasks whose resolved versions changed (`packages_changed`; 13 of 43 tasks on the 2026-12-24 opt build). Background: https://discourse.julialang.org/t/how-to-distinguish-between-the-effects-of-julia-and-packages-in-the-ttfx-benchmark/143803 and JuliaCI/julia-buildkite PR 841, JuliaCI/julia-ci-timing PR 131.
13. **PR score.** Weighted mean of the metric changes: precompile 0.25, warm_run 0.25, load 0.125, run 0.125, and 0.0625 each for startup, startup_repl, load_stdlibs, run_stdlibs.

The runtime suite's README also states the fallback that applies to this VM: "Where no counters can be read (... a VM without a PMU), every benchmark is judged on wall time."

### 4.1 Noise floor of upstream's own series

Computed for this report from `ttfx_summary.json`: the suite geomean ratio between consecutive master builds, restricted to the 99 pairs in which no task's package versions changed (2026-12-10 to 2026-12-24, Apple M2). Real effects of the commits are included, so these are upper bounds on noise.

| metric | median deviation from 1 | 90th percentile |
|---|---|---|
| precompile time | 0.30% | 1.60% |
| precompile instructions | 0.03% | 0.08% |
| load (cold) time | 0.36% | 1.07% |
| load instructions | 0.02% | 0.20% |
| run (cold) time | 0.09% | 0.45% |
| run instructions | 0.03% | 0.12% |
| run (warm) time | 0.16% | 0.92% |
| load (stdlibs first) time | 0.17% | 0.68% |
| startup time (170 pairs) | 0.48% | 2.16% |
| startup instructions | 0.09% | 0.29% |

So on dedicated hardware a suite geomean in wall time repeats to about 0.5% to 1.6% at the 90th percentile (2.2% for startup), and in instructions to about 0.1% to 0.3%. Upstream's suite thresholds of 2% and 3% sit just above the wall-time floor. These are the figures the A/A run of benchmark B1 should be compared with; expect this VM to be several times worse (estimate).

## 5. Published numbers

All of section 5.1 to 5.4 is upstream's data: Apple M2, `aarch64-apple-darwin`, `JULIA_CPU_THREADS=4`, snippets commit `a322fa68`, each value the minimum over 2 ABBA blocks (startup: lowest block median of 30 runs). Tables were computed by `/tmp/claude-0/s/846713419066/scratchpad/understand/bench_lens/ttfx_tab.py` from `ttfx_summary.json`; the full per-task table is `/tmp/claude-0/s/846713419066/scratchpad/understand/bench_lens/ttfx_tab.txt`. The site has no 1.11 or 1.12 reference series.

### 5.1 Startup

| build | date | `julia -e ''` | to first REPL prompt | startup instructions | REPL instructions |
|---|---|---|---|---|---|
| 1.10.14 (LTS) | 2026-12-20 | 123.0 ms | 124.9 ms | 1.828e9 | 1.874e9 |
| 1.13.5 (release) | 2026-12-20 | 73.2 ms | 171.3 ms | 8.48e8 | 4.338e9 |
| 1.14.0-rc1 (release branch) | 2026-12-20 | 22.2 ms | 22.0 ms | 2.509e8 | 2.692e8 |
| master 1.15.0-DEV.1444 (`fde6b21ac`) | 2026-12-24 | 22.4 ms | 22.3 ms | 2.522e8 | 2.698e8 |
| opt (PGO+ThinLTO) DEV.1444 | 2026-12-24 | 22.1 ms | 22.2 ms | 2.532e8 | 2.710e8 |

For comparison, on this VM the main session recorded 39.5 ms minimum and 48.1 ms median for `/opt/jl/nt/bin/julia --startup-file=no -t4,0 --gcthreads=1,0 -e 0` (40 runs, hyperfine, `/opt/jl/probe/hf.json`), with 15.5 ms user and 17.2 ms system CPU on average. More than half of startup CPU time here is kernel time.

The 1.13 highlights post gives 69.1 ms (1.12) and 56.7 ms (1.13) for `julia --startup-file=no -e ''` with `hyperfine --warmup 3 --runs 20 -N` on an unnamed machine.

### 5.2 Suite totals and ratios

Sums over the tasks each build measured:

| build | tasks | precompile | load (cold) | run (cold) | load+run (warm) | run (warm) |
|---|---|---|---|---|---|---|
| 1.10.14 | 40 | 1527.1 s | 24.74 s | 91.25 s | 115.81 s | 91.06 s |
| 1.13.5 | 43 | 1285.3 s | 24.06 s | 79.05 s | 103.14 s | 79.11 s |
| 1.14.0-rc1 | 42 | 807.3 s | 7.08 s | 68.74 s | 20.27 s | 13.56 s |
| master DEV.1444 | 41 | 776.5 s | 7.64 s | 53.19 s | 19.89 s | 12.56 s |
| opt DEV.1444 | 41 | 659.9 s | 6.93 s | 46.39 s | 18.34 s | 11.65 s |

Geometric mean of (build / master) over the tasks both measured:

| build | precompile | load (cold) | run (cold) | load+run (warm) | run (warm) |
|---|---|---|---|---|---|
| 1.10.14 (38 tasks) | 2.194 | 2.659 | 1.475 | 3.310 | 4.407 |
| 1.13.5 (41) | 1.754 | 2.644 | 1.570 | 3.602 | 4.589 |
| 1.14.0-rc1 | 1.021 | 0.928 | 1.208 | 0.993 | 1.077 |
| opt (PGO+ThinLTO) | 0.874 | 0.917 | 0.843 | 0.920 | 0.917 |

Readings:

- Master's cold load is 7.8% slower than 1.14.0-rc1 in geomean (1/0.928) while its cold run is 17% faster. The site reports the same ratio on its commit page. The two builds were measured four days apart (2026-12-20 and 2026-12-24) and each job resolves packages when it starts, so package releases in between can contribute; treat it as a lead to check, not as a measured Julia regression.
- The optimized build is 12.6% faster in precompile on this suite. The earlier session measured about 17% (10% to 20% over three rounds) for `+opt` binaries on 224 packages on this VM (from memory).
- The 1.13 post says 1.13 takes about 30% less time to precompile than 1.12 and 10% to 20% less than 1.10 depending on the machine.

More totals for master `fde6b21ac` (41 tasks): precompile 2.056e13 instructions and 7.354e12 cycles; load 7.74e10 instructions; run 6.35e11 instructions; with the GC off, load 7.16 s, run 51.27 s, warm run 10.87 s; stdlibs-first load 6.50 s (geomean 0.587 of plain load, because shared stdlib dependencies are already loaded before the mark); extra precompile of the stdlibs copies 13.4 s; `startup_load - load` median 0.03 s; invalidated 27751 MethodInstances; recompiled 22 statements costing 0.092 s in total.

### 5.3 Per-task values on master `fde6b21ac`

Sorted by precompile time. Columns: precompile s, cold load s, cold run s, warm run s, stdlibs-first load s, invalidated, recompiled.

| task | precompile | load | run | warm run | load (stdlibs) | inval. | recomp. |
|---|---|---|---|---|---|---|---|
| FiniteDiff/Gradient-Of-Square-Norm | 0.32 | 0.003 | 0.143 | 0.051 | 0.002 | 0 | 0 |
| Measurements/Addition-With-Uncertainties | 0.39 | 0.005 | 0.032 | 0.011 | 0.003 | 42 | 0 |
| BaseDirs/User-Cache | 0.87 | 0.018 | 0.000 | 0.000 | 0.009 | 0 | 0 |
| BaseDirs/Project-Path | 0.87 | 0.018 | 0.003 | 0.001 | 0.009 | 0 | 0 |
| DifferentiationInterface/Jacobian-With-Finite-Differences | 0.99 | 0.014 | 0.272 | 0.094 | 0.004 | 0 | 0 |
| DotEnv/Load-And-Unload-Env-File | 1.00 | 0.013 | 0.111 | 0.019 | 0.003 | 0 | 0 |
| IterativeSolvers/Conjugate-Gradient-Solve | 1.31 | 0.067 | 0.260 | 0.124 | 0.004 | 101 | 0 |
| Krylov/Conjugate-Gradient-Solve | 1.42 | 0.049 | 0.292 | 0.152 | 0.005 | 18 | 0 |
| Optim/Rosenbrock-Minimization-With-Bfgs | 2.03 | 0.088 | 0.652 | 0.255 | 0.025 | 90 | 0 |
| StaticArrays/Matrix-Multiplication | 2.35 | 0.028 | 0.045 | 0.011 | 0.034 | 42 | 0 |
| ShareAdd/Get-Info-On-Stdlib-In-Internal-Shareadd-Format | 2.42 | 0.130 | 0.007 | 0.002 | 0.007 | 98 | 0 |
| ComponentArrays/Basic-Manipulations | 2.59 | 0.037 | 0.247 | 0.083 | 0.035 | 376 | 0 |
| Colors/Color-Parsing-And-De2000-Comparison | 2.63 | 0.017 | 0.247 | 0.112 | 0.012 | 0 | 0 |
| ForwardDiff/Gradient-Of-Square-Norm | 2.67 | 0.035 | 0.222 | 0.089 | 0.024 | 50 | 0 |
| SparseMatrixColorings/Basic-Coloring | 2.89 | 0.071 | 0.024 | 0.006 | 0.007 | 18 | 0 |
| StaticArrays/Nested-Duals-In-Staticarrays | 3.11 | 0.055 | 20.962 | 1.918 | 0.059 | 92 | 0 |
| Graphs/Graph-Construction | 3.71 | 0.119 | 0.051 | 0.012 | 0.049 | 119 | 0 |
| Distributions/Normal-Distribution | 4.09 | 0.125 | 0.058 | 0.015 | 0.096 | 127 | 0 |
| HiddenMarkovModels/Estimate-Hmm-With-Baum-Welch | 4.56 | 0.156 | 0.902 | 0.341 | 0.107 | 321 | 0 |
| ReverseDiff/Gradient-Of-Square-Norm | 5.64 | 0.074 | 0.253 | 0.077 | 0.293 | 607 | 0 |
| Ferrite/Heat-Equation | 6.74 | 0.171 | 2.852 | 1.064 | 0.145 | 289 | 0 |
| KangarooTwelve/Hash-Nothing | 7.16 | 0.023 | 0.000 | 0.000 | 0.012 | 60 | 0 |
| Mendeleev/Get-Properties-Of-A-Chemical-Element | 8.19 | 0.059 | 0.937 | 0.424 | 0.077 | 42 | 0 |
| ExplicitImports/Print_Explicit_Imports | 8.74 | 0.121 | 0.301 | 0.145 | 0.021 | 396 | 0 |
| QuantumAlgebra/Commute-Two-Operators | 10.46 | 0.051 | 0.005 | 0.001 | 0.073 | 29 | 0 |
| LoopVectorization/Dot-Product | 10.52 | 0.053 | 0.334 | 0.060 | 0.048 | 665 | 0 |
| Optimization/Rosenbrock-Minimization-With-Bfgs-Using-Forwarddiff | 11.87 | 0.222 | 0.970 | 0.425 | 0.166 | 766 | 0 |
| BenchmarkTools/Basic-Benchmark | 12.44 | 0.045 | 0.129 | 0.068 | 0.023 | 1 | 0 |
| ComplexityMeasures/Nonlinear-Timeseries-Analysis | 13.03 | 0.305 | 0.406 | 0.220 | 0.250 | 1460 | 0 |
| Zygote/Gradient-Of-Square-Norm | 15.92 | 0.210 | 0.052 | 0.019 | 0.145 | 1184 | 0 |
| UnROOT/Loading-A-Typical-Hep-Ex--Root-File | 16.84 | 0.201 | 0.585 | 0.262 | 0.166 | 3610 | 0 |
| JuliaFormatter/Format-Text | 19.00 | 0.068 | 0.005 | 0.001 | 0.063 | 20 | 0 |
| DataFrames/Dataframe-Construction | 23.13 | 0.109 | 0.014 | 0.003 | 0.128 | 637 | 0 |
| ClimaCore/Diffusion-Tendency-On-Sphere | 34.77 | 0.558 | 2.187 | 1.063 | 0.529 | 600 | 2 |
| Attractors/Multistability-Of-Discrete-Time-Systems | 36.80 | 0.531 | 0.487 | 0.243 | 0.517 | 2662 | 0 |
| GMT/Create-A-Xy-Plot | 41.00 | 0.551 | 0.007 | 0.003 | 0.486 | 2 | 0 |
| JLArrays/Matrix-Multiplication-On-Gpu-Like-Arrays | 53.55 | 0.372 | 1.504 | 0.831 | 0.298 | 1182 | 6 |
| StaticArrays/Nested-Duals-In-Staticarrays-And-Ordinarydiffeq | 63.84 | 0.386 | 16.651 | 3.948 | 0.340 | 937 | 4 |
| Flux/Basic-Model-Gradient | 82.39 | 0.702 | 0.488 | 0.228 | 0.609 | 3075 | 6 |
| CairoMakie/Plot-A-Sine-Wave | 103.45 | 1.069 | 0.315 | 0.100 | 0.905 | 4845 | 4 |
| OrdinaryDiffEq/Solve-The-Lorenz-Equation | 150.82 | 0.707 | 0.180 | 0.083 | 0.715 | 3188 | 0 |

`Manifolds/Geodesic-On-Sphere` and `Mooncake/Gradient-Of-Square-Norm` fail to precompile on master.

Structure of the suite that matters for a local subset:

- The 33 tasks up to and including DataFrames cost 209.9 s of the 776.5 s precompile (27%) and supply 33 of the 41 points of every geomean. The 8 largest supply 73% of the precompile time.
- Two tasks supply 37.6 s of the 53.2 s cold run total (`StaticArrays/Nested-Duals...` 20.96 s and its OrdinaryDiffEq variant 16.65 s). They are compile-bound: their warm runs are 1.92 s and 3.95 s. Sums of the run column are dominated by them; use geomeans.

Per-version rows for the canonical cases (precompile / load / run / warm run, seconds):

| task | 1.10.14 | 1.13.5 | master |
|---|---|---|---|
| CairoMakie/Plot-A-Sine-Wave | 172.66 / 3.475 / 0.273 / - | 151.0 / 3.184 / 0.394 / 0.391 | 103.45 / 1.069 / 0.315 / 0.100 |
| OrdinaryDiffEq/Solve-The-Lorenz-Equation | - | 224.69 / 1.845 / 0.265 / - | 150.82 / 0.707 / 0.180 / 0.083 |
| DataFrames/Dataframe-Construction | - | 33.72 / 0.269 / 0.017 / - | 23.13 / 0.109 / 0.014 / 0.003 |

("-" means I did not extract the value into my notes; it is in `ttfx_tab.txt`.) Two tasks precompiled faster on 1.14.0-rc1 (measured 2026-12-20) than on master (2026-12-24): Flux 66.0 s against 82.39 s and JLArrays 35.28 s against 53.55 s. The site's annotations record package releases in that window (GPUArrays 12 with JLArrays 0.4, DocStringExtensions 0.10) that raised precompile times by 12% to 53%, so these two differences are probably package changes, not Julia changes.

### 5.4 Step changes in the master series, 2026-12-10 to 2026-12-24

Found by comparing consecutive master builds in `ttfx_summary.json` (171 builds). Attribution is to the commit of the build where the step appears; I did not bisect, and a package release can coincide with a build.

| build date | commit | observed step |
|---|---|---|
| 2026-12-11 | `e584da7e` (#64840) "Improved image format" | startup 59.0 ms to 22.6 ms; startup instructions 531 M to 261 M (x0.491); REPL prompt 59.4 ms to 22.4 ms; precompile geomean x0.952 (instructions x0.959); cold load geomean x1.074 (load instructions x1.065) |
| 2026-12-14 | `645668a0` (merge of #65681, SparseArrays/SuiteSparse bump) | cold load geomean x1.163 (instructions x1.152) |
| 2026-12-15 | `e26f7f51` (merge of #65730) | cold load geomean x0.888 (instructions x0.895): the previous step undone |
| 2026-12-17 | `86e552f3` framehop-based unwinder | startup instructions 260 M to 271 M (x1.042) |
| 2026-12-18 | `05721288` (#65835) GMP, MPFR, PCRE2 via `LazyLibrary` | startup instructions 266 M to 256 M (x0.964) |
| 2026-12-18 | `af622845` (#65219) map package images without dyld on macOS | cold load geomean x0.905; stdlibs-first load x0.786; macOS only |
| 2026-12-22 | `025c0997` (#65949) assert types inference cannot see at call sites | cold load geomean x0.981 (instructions x0.982) |
| 2026-12-22 | `12fe0b1a` (#65971) SparseArrays bump | stdlibs-first load x0.931; cold load x0.976 |

Builds with no visible step (ratios within 0.6% in time and instructions): `1c32defc` (#65398, image output pipeline moved to Julia: precompile instructions x0.994, load instructions x0.996), `c10e45ea` (#65918, loader's cache file order: 1.000 throughout), `e64920bd` (#65535, functions only called directly kept private to each image shard: precompile instructions x1.000).

One apparent step is a package effect, not a Julia change: the build of `8fe5aec2` (2026-12-22, an nghttp2 update) shows precompile x0.965 and precompile instructions x0.956, and the site marks 13 tasks as having changed package versions at that build.

The release-1.14 branch went from 56.5 ms (2026-12-13, 1.14.0-beta2.124) to 22.5 ms (2026-12-17, 1.14.0-beta2.148), so the image format change is in 1.14.0-rc1.

### 5.5 Compiler microbenchmarks and sysimage stages

Runtime suite, `fde6b21ac`, Apple M6 (cycles / instructions / minimum time):

| benchmark | cycles | instructions | min time |
|---|---|---|---|
| compiler/first_call | 711.2 M | 2323.5 M | 154.1 ms |
| compiler/llvm_unrolled_block | 427.3 M | 1733.8 M | 92.2 ms |
| compiler/llvm_large_function | 366.6 M | 1633.0 M | 79.5 ms |
| compiler/infer_workload | 198.2 M | 725.3 M | 43.0 ms |
| compiler/infer_base_new_type | 100.5 M | 386.4 M | 21.5 ms |
| compiler/macroexpand_block | 44.9 M | 178.4 M | 9.6 ms |
| inference/infer_many_local_vars | - | 1704.2 M | 70.0 ms |
| inference/infer_many_constprop_entries | - | 1445.1 M | 61.1 ms |
| inference/optimize_many_local_vars | - | 607.7 M | 24.4 ms |

Over 32 master builds the cycles of `first_call` stayed within 709.1 M to 712.9 M and `llvm_large_function` within 364.4 M to 368.3 M. With the object cache off, `llvm_large_function` costs about 13.6x the cycles, `first_call` 4.1x and `infer_workload` 1.3x (site annotation at build 1800): the object cache removes most of LLVM's share of a repeated compile but not inference.

Sysimage stage seconds, 72 master builds since 2026-12-20 (min / median / max), and this VM's one source build (`/opt/jl/logs/build_base.log:646-924`, machine state during the build unknown):

| stage | x86_64 Linux CI | aarch64 macOS CI | this VM |
|---|---|---|---|
| compiler | 166.8 / 253.4 / 450.7 | 42.9 / 44.6 / 82.1 | 224.0 |
| compiler_output | 35.4 / 50.9 / 149.5 | 11.8 / 12.0 / 23.9 | not in log |
| base | 52.0 / 77.4 / 130.2 | 16.7 / 17.8 / 29.5 | 91.4 |
| stdlibs | 6.0 / 8.1 / 25.6 | 2.1 / 2.3 / 3.7 | 16.0 |
| sysbase_output | 67.7 / 102.9 / 342.3 | 28.6 / 29.3 / 59.4 | not in log |
| precompile (443 statements) | 3.5 / 4.7 / 8.2 | 1.2 / 1.2 / 2.0 | 4.4 |
| sys_output | 97.3 / 149.4 / 499.8 | 37.5 / 38.8 / 79.7 | 274.4 ("Output") |
| stdlib_pkgimages (54 images) | 112 / 212.5 / 677 | 43 / 53 / 110 | 220 |

## 6. Where the time goes: evidence relevant to choosing benchmarks

- **Precompile dominates a fresh install.** On upstream's suite, master spends 776.5 s precompiling against 53.2 s of cold runs and 7.6 s of cold loads. In the earlier session's 299-package corpus (673 images) LLVM image codegen was 52% to 54% of precompile CPU, inference and the optimizer 14% to 15%, the JIT for precompile workloads 11% to 12%, loading dependencies 5%, writing images 4%, lowering and macros 3% to 4% (from the task text and memory).
- **A warm session is dominated by load.** Warm load+run totals 19.9 s over 41 tasks, of which warm run is 12.6 s; cold load is 7.6 s. Startup is 22 ms.
- **The object cache is the difference between cold and warm runs.** Cold run 53.2 s, warm run 12.6 s. Re-enabling it after a runner change made warm runs about a third faster (suite geomean about 0.61 s to 0.40 s, site annotation). It is used by the JIT only, not by image codegen (memory; upstream draft #64480 would change that).
- **Recompilation is not where time goes on master.** 22 recompiled statements, 0.092 s in total, over 41 tasks. Invalidation counts are large (27751) but their direct recompile cost in these tasks is negligible. Benchmarks that count recompiles guard against regressions; they are not where the win is.
- **GC is 6% of cold load and 13.5% of warm run** in the suite totals (7.64 s against 7.16 s; 12.56 s against 10.87 s).
- **Startup on this VM is half kernel time** (15.5 ms user, 17.2 ms system, `/opt/jl/probe/hf.json`). Instruction counts taken in user space would miss half of it; page-fault and syscall counts are the matching deterministic metrics.

## 7. What upstream changed since 2025-06 (measurement-related and measured)

From `git -C /opt/jl/src log` (4877 commits since 2025-06-01).

Tracing and timing hooks:
- `888c2c32` 2025-08-18 (#59220) inference time included in `--trace-compile-timing`.
- `be59100b` 2025-08-25 (#59363) `--trace-compile-timing` correct with nested compilations.
- `720e23d1` 2025-07-16 (#59012) `--trace-dispatch` also in the full-cache path.
- `8052b91e` 2025-08-30 (#59424) `--trace-compile` during SIGUSR1/SIGINFO profile peeks.
- `8808706c` 2026-01-28 (#60777) LLVM `-time-trace` for the JIT and AOT pipelines.
- `03283c3c` 2026-01-28 (#58702) Apple os_signpost timing backend.
- `e7d85eaa` 2026-04-13 (#61532) and `f022e008` 2026-05-28 (#61896) precompile timing granularity and the `verbose` breakdown; follow-ups `51865f0c` (#61986), `436422c5` (#63947), `cf71d450` (#65867).
- `41dd3497` (#61956), `59e1c73e` (#61998), `39e57544` (#62017) Tracy 0.13.1, more zones, LLVM passes as zones.
- `d2936efd` 2026-06-13 (#62088) cumulative compile time no longer silenced by a leaked inference-timing bit.
- `b890a017` 2026-10-26 (#64156) inference self time no longer double counted; the overcount was about a third of recorded inference self time in OrdinaryDiffEqBDF precompile workers. Any per-method inference times collected before this commit are inflated.
- `66879e7d` 2026-10-13 (#63755) `@time_imports` no longer charges report printing to the package.
- `7d07fd5b` 2026-11-14 (#64980) audit fixes for `@time`, `@timev`, `@lock_conflicts`.
- `02a72c62`, `cd59d46d` 2026-12 (#65708) trace files written in a GC-safe region.

Infrastructure:
- `c431e140` (#60498), `49717ff0` (#61668) CI timing badge, then `perf.julialang.org`.
- `630228af` (#62508), `81093121` (#63243), `3c0f56de` (#64764) agent skills for CI timing, TTFX logs, then the perf site.
- `40922265`, `f7fc3bd5` 2026-10-05 (#63589, #63590) daily Nanosoldier request from GitHub Actions.

Changes that alter what a benchmark means:
- `6aa38364` 2026-07-07 (#61527) the object cache; `bfe862ff` (#62944) build configuration in the key; `08011970` (#63651) `Base.Experimental.prune_objcache`. Every TTFX measurement now has three states: cache off, cold, warm.
- `e319a303` 2026-06-19 (#61958) one jobserver budget for precompile workers and image threads (`JULIA_PRECOMPILE_THREADS`). A serial precompile now needs both `JULIA_NUM_PRECOMPILE_TASKS=1` and `JULIA_IMAGE_THREADS=1`.
- `e584da7e` 2026-12-11 (#64840) image format: startup instructions halved (section 5.4).
- `1c32defc` 2026-12-15 (#65398) image output pipeline moved to Julia; `c10e45ea` 2026-12-22 (#65918) precompile uses the loader's cache file order.

Loading-latency changes (the second and third name the TTFX benchmarks in their title or branch; I did not read effect sizes for these four):
- `cfde0ec7` 2026-07-02 (#62238) package load time optimizations.
- `df8b6ac5` 2026-10-11 (#63736) two recompiles seen in the TTFX benchmarks avoided.
- `85abe47a` 2026-10-13 (#63668, branch `kc/ttfx-subtype-overheads`) subtyping and method-activation overheads in package loading.
- `6aa7e639` 2026-10-26 (#64208) type instabilities that let package loading invalidate REPL code.

## 8. In flight upstream

Open PRs with a TTFX comparison on `perf.julialang.org/api/ttfx/prs` (fetched 2026-12-25; 223 open PRs; full table `/tmp/claude-0/s/846713419066/scratchpad/understand/bench_lens/prs_all.tsv`). Values are suite geomeans, head / merge base, geometric mean of the per-block geomeans; measured by upstream on Apple M2.

| PR | title | measured effect |
|---|---|---|
| #65829 (draft) | Cache inference results across sessions in the objcache database | warm_run 0.274 |
| #65931 (draft) | make package loading faster (again) | precompile 0.982, load 0.977, warm_run 0.971, load_stdlibs 0.828 |
| #65449 (draft) | iddict/types/smallintset probing | load_stdlibs 0.631 |
| #65871 | gc: let threads free their own small malloc'd buffers | load 0.944, load_stdlibs 0.935 |
| #65571 (draft) | staticdata: store the backedges of a package image's code in the image | load 0.976 |
| #65203 (draft) | loading: load a package's image closure with one dlopen on macOS | load 0.988, load_stdlibs 0.938 |
| #65322 (draft) | Compiler: don't speculatively infer compilation signatures | warm_run 0.986, run_stdlibs 0.958 |
| #65222 | aotcompile: do not verify the IR of each image shard on load | precompile 0.993 |
| #65705 (draft) | jit: compile deferred callees through shared PLT stubs | precompile 0.992, run 0.986 |
| #65932 | codegen: lazily call dlopen for natively-linked ccall/cglobal | warm_run 0.987 |
| #65297 (draft) | deps: three LLVM compile-time fixes for aarch64 (do not merge) | run 0.988 |
| #64958 | jitlayers: compile each CodeInstance in an LLVM module of its own | run 1.019, warm_run 1.025 |
| #65026 (draft) | REPL: show only the banner before the REPL stdlib loads | startup_repl 3.471 |
| #65839 (draft) | JuliaLowering macroexpand prototype | load 1.102 |

Other open PRs that bear on measurement or on the earlier session's leads, without a notable measured effect yet: #64480 (draft) reuse object-cache code when building package images; #63531 release the Julia heap before compiling images; #63150 reproducible image builds by sorting four address-ordered lists (relevant to the symbol-suffix nondeterminism noted in memory); #65572 and #65532 native code for earlier images; #65437 (draft) no loop passes below `-O2`; #65819 (draft) profile-guided optimization keyed by the objcache module hash; #62034 no mixed optimization levels in one LLVM module; #66065 show package load time in `@time`; #64011 (draft) bytes allocated during inference in `@timed`; #65276 (draft) two SLP vectorizer compile-time fixes; #64668 `JULIA_COMPRESS_PKGIMAGES`; #65391 search the bundled depot first for stdlib caches under juliaup.

Two points for the main session:

- **#65222 is the same idea as the fork's PR 12** (skip IR verification of image shards). Upstream measured it at 0.7% of precompile on its suite.
- **Loading PRs show mostly in `load_stdlibs`**, not in plain `load` (#65449: 0.631; #65931: 0.828 against 0.977). A local suite without a stdlibs-first variant would have rated these as near-zero.

Not found: no 2026 public write-up of the perf site beyond the 1.13 highlights post, and no Julia-specific discussion of instruction counting under valgrind. The rustc-perf and CI-benchmarking literature (for example https://pythonspeed.com/articles/consistent-benchmarking-in-ci, https://kobzol.github.io/rust/rustc/2023/08/18/rustc-benchmark-suite.html) reports cachegrind instruction counts as low-noise in shared CI and blind to system-call time.

## 9. What this VM can and cannot measure

Checked directly on 2026-12-25:

| Capability | State |
|---|---|
| Hardware PMU | none: `/sys/bus/event_source/devices/` has only breakpoint, msr, power, software, tracepoint, uprobe |
| MSR events | only `tsc` and `smi`; no aperf, mperf or instruction counter |
| `perf` | unusable: `/usr/bin/perf` prints "perf not found for kernel 6.18.44-fc" |
| CPU | 4 vCPUs, "Intel Xeon Processor @ 2.10GHz", hypervisor flag, `constant_tsc nonstop_tsc`, SMT off |
| `/proc/<pid>/schedstat` | works: on-CPU ns, run-queue wait ns, timeslices |
| `/proc/pressure/cpu` | works: `some avg10=0.03 avg60=6.20 avg300=10.00 total=297614221` at check time |
| steal column of `/proc/stat` | works and is non-zero: 406 of 255,461 jiffies (0.16%) between two readings; other work used 59% of the CPU in the same interval |
| cgroup v1 `cpuacct` | mounted at `/sys/fs/cgroup/cpuacct`; not tested for writing |
| tools | `valgrind` 3.22.0, `hyperfine`, `strace`, `bpftrace`, `taskset`, `chrt`, `nice`, `ionice`; no `qemu-x86_64`, `ltrace`, `stress-ng` |
| kernel settings | `perf_event_paranoid=2`, ASLR on, THP `madvise`, `drop_caches` writable, 16 GB RAM, no swap |

Noise evidence from the main session's own files:

- Startup, 40 runs: min 39.5, median 48.1, max 64.3 ms (`/opt/jl/probe/hf.json`).
- Under the eBPF profiler the same `startup.e0` benchmark recorded 1.43 s and 1.62 s of wall time against 0.057 s without it (`/tmp/claude-0/s/846713419066/scratchpad/proftest.jsonl` and `smoke.jsonl`; I did not investigate the cause). Profiled runs are attribution runs, never timing runs.
- The parallel precompile of the `web` environment recorded 15,686 involuntary context switches in 59.9 s with a load average of 2.42 (`/opt/jl/results/nt_precompile.jsonl`).
- The steal time is small; the dominant disturbance is other jobs inside the VM (the source build and other agents). Mutual exclusion and contention gating matter more than anything aimed at the hypervisor.

Consequences:

1. **Wall time needs pairing and blocking.** With 14% standard deviation on a single startup run, an unpaired comparison of two medians of 40 runs has a standard error of roughly 4% (estimate: 1.25 x 14% / sqrt(40) = 2.8% per arm, times sqrt(2) for the ratio, assuming independent, roughly normal samples). ABBA pairing removes the slow drifts that dominate that figure.
2. **CPU time is the better primary metric for precompile.** It is insensitive to waiting for a core. `wait4` rusage is already recorded by `bench.py`; `schedstat` adds the run-queue wait.
3. **Deterministic counts are the only exact metrics available**: `precompile(` lines, recompile lines, invalidated MethodInstances, methods cached per image (`methods` column of the verbose precompile report), image and cache sizes, allocation counts, page faults, syscall counts.
4. **Exact instruction counts need emulation.** `valgrind --tool=cachegrind --cache-sim=no` is installed. It has not been tried on this Julia; see benchmark B10.
5. **Cold-cache runs must evict after taking the lock.** `bench.py:283-285` calls `drop_caches()` before acquiring the machine lock and before `wait_quiet`, which can wait up to 120 s; whatever runs in between refills the page cache (a sibling agent found the same).

## 10. The main session's suite against upstream practice

Read-only review of `/home/user/julia/contrib/jlprof/latency/` (`suite.py` 136 lines, `bench.py` 302, `report.py` 76, `profile.py` 240, `variants.json`).

What it has that upstream does not: 22 REPL interaction benchmarks on a pty (first eval, typeahead, error display, help, tab completion, Pkg mode, shell mode); `using` of each of 28 stdlibs; three explicit object-cache states per TTFX workload; JIT stress cases with `-O0/-O1/-O3`, `--compile=min` and thread counts; no-op precompile; cold page cache variants; per-run rusage, page faults, context switches; eBPF profiles tied to benchmarks.

Gaps against upstream practice:

| # | Gap | Where | Consequence |
|---|---|---|---|
| 1 | Variants run in the same order in every round | `bench.py:273-276` | drift becomes bias toward one variant |
| 2 | A/B is an unpaired bootstrap of the ratio of medians | `report.py:33-38`, `:57-58` | between-round variance is not removed; a 2% to 5% effect is below resolution |
| 3 | No thresholds, floors or all-blocks rule | `report.py` | "significant" is whatever the bootstrap interval excludes |
| 4 | No GC-off repeats | `bench.py` MARK records GC time but nothing subtracts it | one collection moving between load and first call reads as a change |
| 5 | No stdlibs-first variant | `suite.py` | the path most loading PRs improve is not exercised |
| 6 | Trace files are written (`--trace`, `bench.py:256`, `:288`) but nothing reads them | - | recompiles and compile counts are not tracked |
| 7 | No invalidation counts | - | - |
| 8 | Precompile uses `Pkg.precompile(; timing=true)` | `bench.py` | per-package seconds at 0.1 s granularity only; no include / img-gen split |
| 9 | No parked process per variant; no discarded first run; no block medians for startup | `suite.py`, `bench.py` | whichever variant ran last starts with its files mapped: about 1% fewer instructions (upstream figure) |
| 10 | Gating on the 1-minute load average only | `bench.py:34-39` | lags by a minute; steal and CPU pressure not recorded |
| 11 | `drop_caches()` before the lock | `bench.py:283-285` | cold runs may not be cold |
| 12 | None of the workloads are upstream tasks | `suite.py` | no comparison with `perf.julialang.org` or with an upstream PR report |
| 13 | Startup and load are not judged together | - | work moved from startup into the first `using` reads as a startup win |

Smaller observations: one sample in `/opt/jl/results/nt_precompile.jsonl` (`precompile.plots@par`, tag A) has `rc=1` with "cannot open system image file ... for writing" errors in `/opt/jl/pc/nt/logs/precompile.plots@par.log`; `report.py:15` already skips non-zero exit codes. Variants `mb` and `base` share one `pc` directory in `variants.json`; cache file names differ per binary, so this is safe for two variants, but the default cap of 10 cache files per package would start evicting with many variants in one directory.

## 11. Benchmark definitions, best first

Each entry gives the exact workload, what it isolates, the metric and repetitions, and why it matters. "New option" marks harness options that do not exist yet. None of these was run.

### B1. ABBA blocks and an all-blocks-agree verdict in the local harness

- **Change.** In `bench.py`, replace the fixed `for v in V` (line 276) with blocks: arms in order A B B A in even blocks and B A A B in odd blocks, and alternate the first arm from benchmark to benchmark. In `report.py`, compute per block the ratio of block statistics (minimum for load, first call and precompile; median for startup and REPL), and call a change real only when every block's ratio clears the threshold, the samples do not overlap, and the absolute difference clears the floor. Start from upstream's thresholds (section 4, item 5) and widen them from an A/A run.
- **Calibration run (do this first).** Add a second variant that is the same binary with its own cache directory, then run the suite on both:

  ```
  # variants.json (addition): "nt2": {"julia": "/opt/jl/nt/bin/julia", "pc": "/opt/jl/pc/nt2"}
  cd /home/user/julia/contrib/jlprof/latency
  python3 bench.py run /opt/jl/results/aa.jsonl --variants nt,nt2 --exclude '^precompile\.' --blocks 4   # --blocks: new option
  python3 report.py /opt/jl/results/aa.jsonl --ab nt,nt2 --verdict                                       # --verdict: new option
  ```

- **Isolates.** Measurement error itself. Fixed order turns drift (page cache, other jobs, frequency) into bias; ABBA cancels linear drift; pairing removes between-block variance; requiring all blocks stops one lucky block deciding.
- **Metric.** Per benchmark: worst-block deviation of the A/A ratio from 1 (this is the detection floor for that benchmark), and the count of false verdicts (target 0). Four blocks for the calibration, at least two for every later A/B, four for startup.
- **Why it matters.** Every later conclusion depends on it. Upstream's A/A median worst-block deviation is 1.25% on dedicated hardware with counters; here it is unknown and probably several times larger (estimate).

### B2. The upstream TTFX suite, run locally with upstream's driver

- **Workload.**

  ```
  D=/tmp/claude-0/s/846713419066/scratchpad/ttfx
  git clone --depth 1 https://github.com/tecosaur/Julia-TTFX-Snippets $D/snippets     # perf site used commit a322fa68
  git clone --depth 1 https://github.com/JuliaCI/julia-buildkite $D/bk
  export JULIA_CPU_THREADS=4
  /opt/jl/nt/bin/julia --startup-file=no $D/bk/utilities/ttfx/ttfx_bench.jl \
      --tasks $D/snippets/tasks --exclude $D/bk/utilities/ttfx/exclude.txt \
      --depot $D/depot --workdir $D/work --logdir $D/logs --tracedir $D/trace \
      --blocks 2 --repeats 3 --startup 30 --stdlibs --precompile-once \
      --results $D/results.json --meta $D/results-meta.json --startup-results $D/startup.json \
      base=/opt/jl/build/usr head=/opt/jl/wt/mb/usr
  /opt/jl/nt/bin/julia --startup-file=no $D/bk/utilities/ttfx/ttfx_compare.jl \
      --results $D/results.json --startup $D/startup.json --meta $D/results-meta.json \
      --head head --base base --report $D/report.md --json $D/compare.json
  ```

  An arm is `LABEL=/path/to/julia-tree`. Leave `--counters` off (macOS only). Take the machine lock (`flock /opt/jl/machine.lock`) around the whole run.
- **Tiers.** Light tier: the 33 tasks up to DataFrames in section 5.3 (move the other eight task directories aside, or list them in a second exclude file). Full tier: all 41.
- **Isolates.** Exactly what upstream judges: precompile, cold load, cold run, warm run, stdlibs-first load and run, startup, REPL prompt, each with the GC on and off, with upstream's verdict rule.
- **Metric.** Per task the minimum of 3 repeats per block, 2 ABBA blocks; precompile once per arm (twice if the first pair differs by more than 8%); suite geomean per block.
- **Cost.** Estimate: about 2 hours for two arms on the full tier and about 40 minutes on the light tier, scaled from local precompile wall times that are 2.2 to 2.4 times the M2 ones (CairoMakie environment 246.7 s here against 103.5 s; OrdinaryDiffEq 327.7 s against 150.8 s; different package sets, so rough). Needs network once to install the packages.
- **Risks.** The driver is exercised only on macOS in CI. The REPL measurement calls `openpty` from libc (`ttfx_bench.jl:744`), which should resolve on current glibc; if it does not, pass `--startup 0` and keep the local startup benchmarks.
- **Why it matters.** A patch aimed upstream will be judged by this job. Running it locally predicts the verdict, and the published numbers for `fde6b21ac` give a cross-machine sanity check of the local setup.

### B3. Compile census: deterministic counts from the trace files

- **Workload.** One untimed run per benchmark with tracing; the harness already supports it:

  ```
  python3 bench.py run /opt/jl/results/nt_trace.jsonl --variants nt --reps 1 --trace /opt/jl/trace \
      --filter '^(ttfx\..*@off|repl\.|startup\.(hello|E|script|i|e0)$|stdlib\.|load\.)'
  # per trace file /opt/jl/trace/<variant>/<benchmark>.trace
  grep -c 'precompile('  FILE      # methods compiled natively in the session
  grep -c '# recompile'  FILE      # of those, compiled again after an invalidation
  ```

  Add a small reducer (new script) that also groups lines by the module of the first type in the signature and lists the ten largest inclusive times. For invalidations, add one more untimed run per load and TTFX benchmark with both logs switched on before the first `using`: `ccall(:jl_debug_method_invalidation, Any, (Cint,), 1)` and `Base.ReinferUtils.debug_method_invalidation(true)`; upstream's `utilities/ttfx/ttfx_invalidations.jl` already reduces them to a count and the top five causes per phase.
- **Isolates.** How much native compilation a workload triggers, independent of how fast the machine is. For REPL and startup benchmarks it measures gaps in the system image's precompile workload (`contrib/generate_precompile.jl`); for package workloads, gaps in package precompilation and code rejected at load.
- **Metric.** Integer counts; one run is enough, two to confirm determinism. Never sum the per-line times (they are nested); use `cumulative_compile_time_ns` deltas, which the harness already records, for totals.
- **Reference values.** Upstream master: 0 for REPL startup (enforced by `stdlib/REPL/test/precompilation.jl:40`); 22 recompiles and 27751 invalidated MethodInstances over 41 tasks.
- **Why it matters.** It is a noise-free regression metric on a machine where timing is not. Each `precompile(` line in a REPL action is latency a user feels on every session and can be removed by adding to the precompile workload (estimate of size depends on the census; none has been taken).

### B4. Contention gating from PSI, steal and schedstat

- **Change.** Around every run, record:

  ```
  awk '/^some/{sub("total=","",$5); print $5}' /proc/pressure/cpu     # microseconds some task waited for a CPU, system-wide
  awk 'NR==1{print $9}' /proc/stat                                    # steal, jiffies
  ```

  plus the child's `ru_nivcsw` (already recorded). Store the deltas in the result row. Mark a row `contended` when the PSI delta exceeds a fraction of the run's wall time or the steal delta is non-zero for a sub-second run; choose the fraction from the A/A data of B1 (start at 2%). Keep contended rows in the file and exclude them in `report.py`; re-run until each block has its quota of clean rows.
- **Isolates.** Runs disturbed by other work on the VM, per run and in real time. The current gate is the 1-minute load average (`bench.py:34-39`), which reacts a minute late and says nothing about the run that just finished.
- **Metric.** Fraction of rows rejected; A/A spread before and after gating.
- **Why it matters.** At check time the 5-minute CPU pressure was 10% and other jobs used 59% of the CPU, while the benchmarks assume a quiet machine. Estimate: this removes the heavy tail (the 64 ms startups in a 48 ms median) at the cost of re-running a minority of samples.

### B5. Startup protocol from upstream: parked process, block medians, startup+load accounting

- **Workload.**

  ```
  # per arm, kept alive for the whole block
  julia --startup-file=no -e 'println(); read(stdin)' &
  # timed: 30 runs per arm per block, arms alternating run to run, first run of a block discarded
  julia --startup-file=no -e ''
  # REPL: on a pty with TERM=xterm; time from spawn to the first "julia> "
  julia --startup-file=no --history-file=no --color=no --banner=no
  # ready: same session with "1+1\n" written at spawn; time from spawn to the echoed result
  ```

- **Isolates.** Runtime initialisation and system image loading (`-e ''`); the visible prompt; and time to an interactive session, which on 1.14 and later is not the same thing because the prompt is drawn before the REPL stdlib loads (`base/client.jl:685-698`).
- **Metric.** Median per block, 4 blocks, ratio per block; user+system CPU and page faults per run beside wall time. Also report `startup + load` for the load benchmarks (the harness records `startup` as first mark minus spawn), so work moved between the two cancels.
- **Reference values.** Upstream M2: 22.4 ms and 22.3 ms on master. Local single runs by the main session: first prompt after 21 to 51 ms (20 runs across the REPL benchmarks); whole-session wall time, exit included, 0.206 s and 0.231 s for `repl.eval` and 0.191 s for `repl.eval.typeahead` (scratchpad `smoke.jsonl`, `smoke2.jsonl`, `repl_test.jsonl`).
- **What the local suite already has.** The workloads: `startup.e0` (40 runs), `repl.prompt`, and REPL benchmarks with typed-ahead input; `report.py:27-30` reports both `prompt` and `ready`. What is missing is the protocol: the parked process, the discarded first run, block medians, and the startup+load sum.
- **Why it matters.** Startup is paid by every script and every session. Upstream found single REPL startups differing by up to 13% while block medians differed by 0.1%. Upstream draft #65026 shows how fragile the prompt metric is on its own (3.47x by drawing the banner first), so keep judging `ready`; upstream's driver times only the first prompt. Estimate: the gap between prompt and ready is about 0.15 s here (from the single runs above, which include process exit), three times the startup itself; the protocol should remove about 1% of order bias and most of the 14% run-to-run standard deviation from the local startup metric.

### B6. Precompile breakdown per package from the verbose report

- **Workload.** For each environment, with an empty compiled directory per variant:

  ```
  JULIA_PKG_PRECOMPILE_AUTO=0 JULIA_NUM_PRECOMPILE_TASKS=1 JULIA_IMAGE_THREADS=1 \
  julia --startup-file=no --project=/opt/jl/envs/<env> \
      -e 'Base.Precompilation.precompilepkgs(; timing=true, verbose=true)' 2> report.txt
  ```

  and the same without the two thread variables for the parallel, user-facing number. Parse the rows under the header `   total │ include   (deps)   (comp) │ methods  img-gen     cache  ~pk-rss` (`base/precompilation.jl:449`).
- **Isolates.** Per package: time executing the package and its precompile workload (`include`), of which loading dependencies (`deps`) and compilation (`comp`); image generation (`img-gen` = total - include: native codegen, serialisation, linking); number of methods cached; cache size; peak memory. The serial configuration removes scheduling from the picture.
- **Metric.** CPU seconds of the whole process tree as the primary number (wall for the parallel run), sums of the four columns over the environment, and the `methods` and cache-size columns as deterministic checks. One run per arm per block, 2 ABBA blocks.
- **Why it matters.** Precompile is 776 s against 61 s for everything else in upstream's suite. This gives the include / codegen split per package without a profiler, on any build including release binaries, and the `methods` column shows at once whether two builds compiled the same amount of code (estimate: img-gen should be near the 52% to 54% LLVM share of the earlier profile; a large disagreement would be a finding).

### B7. GC-off repeats and a stdlibs-first variant for load and first call

- **Cheap first step, no extra runs.** The harness already records GC time per section (`bench.py` MARK; `report.py:25`). Report section wall time minus section GC time beside the wall time. Upstream judges its stdlibs-first suite exactly this way ("with its GC time taken out only", `ttfx_compare.jl:21`).
- **Workload, GC off.** In the phased script, `GC.enable(false)` before the first mark and one forced `GC.gc()` after the load mark, excluded from both phases (upstream: `TTFX_GC=off`, `ttfx_bench.jl:424-440`). Run it as extra repeats beside the normal ones.
- **Workload, stdlibs first.** Copy the environment, add every stdlib as a dependency, precompile the copy (this builds the extensions the stdlibs trigger), and import all stdlibs before the load mark. Then measure load and first call as usual.
- **Isolates.** GC off: compile and load work without collections that fall on one side or the other of a mark. Stdlibs first: loading next to a full method table and with extensions active, which is closer to a real session with the REPL, Pkg and Revise loaded.
- **Metric.** Minimum of 3 repeats per block, 2 blocks. Report load and first call both ways; count a change only when the GC-off numbers agree.
- **Why it matters.** Upstream PRs show the stdlibs-first load moving far more than plain load (#65449: 0.631; #65931: 0.828 against 0.977; #65219: 0.786 against 0.905). Some tasks load four times slower with stdlibs first (ReverseDiff: 0.293 s against 0.074 s). Estimate: several loading optimisations are invisible without this variant.

### B8. Loader overhead split for `using`

- **Workload.** One untimed attribution run per load benchmark:

  ```
  julia --startup-file=no --project=/opt/jl/envs/<env> -e '
      using InteractiveUtils
      t = time_ns(); @time_imports using <Packages>; println("TOTAL_MS ", (time_ns() - t) / 1e6)'
  ```

  Sum the per-package lines; subtract from the total.
- **Isolates.** Time outside `_include_from_serialized` (`base/loading.jl:1575-1647`): finding packages, checking cache freshness, reading headers, extension bookkeeping. Inside the lines: restoring the image, inserting backedges and re-inferring, `__init__`, with the compilation and recompilation percentages per package.
- **Metric.** Three numbers per environment: sum of lines, total minus sum, compile time inside load (from `cumulative_compile_time_ns`). Three runs, minimum; this is attribution, the timed number stays the plain load benchmark.
- **Why it matters.** Load is the largest part of a warm session in upstream's suite (7.6 s of 19.9 s). The split says whether to work on the image restore path or on the loader's Julia code (estimate: unknown split; the earlier profile put "loading dependencies" at 5% of precompile CPU, which is this same code run by every precompile worker).

### B9. Compiler and inference microbenchmarks from julia-ci-benchmarks

- **Workload.**

  ```
  git clone --depth 1 https://github.com/JuliaCI/julia-ci-benchmarks $D/jcb && cd $D/jcb
  julia bench.jl --category=compiler  --arm=base=<base julia> --arm=head=<head julia> --out=results-c
  julia bench.jl --category=inference --arm=base=<base julia> --arm=head=<head julia> --out=results-i
  julia compare.jl results-c; julia compare.jl results-i
  ```

  (Arm path form as in that repository's README.) The compiler category runs with the object cache off.
- **Isolates.** One compiler stage per benchmark: parsing, lowering, macro expansion, method and struct definition, inference, LLVM on a large function, first call.
- **Metric.** Wall time, 3 ABBA blocks, the suite's own verdict (6% time tolerance, every block); allocation counts as an exact secondary signal. No counters on this VM, so cycles and instructions are unavailable.
- **Reference values.** Section 5.5.
- **Why it matters.** Thirty-one small, package-free workloads that upstream already tracks per commit. They localise a compile-time change to a stage in minutes instead of a precompile corpus run (estimate: a 5% change in LLVM or inference throughput should show at 3 blocks; smaller ones will not on wall time).

### B10. Instruction counts without a PMU: cachegrind on startup and small loads

- **Workload.**

  ```
  valgrind --tool=cachegrind --cache-sim=no --smc-check=all-non-file --cachegrind-out-file=/dev/null \
      /opt/jl/nt/bin/julia --startup-file=no -t1 --gcthreads=1 -e ''
  ```

  and the same for `-e 'using Dates'` and one small TTFX workload. `--smc-check=all-non-file` is required for JIT code (`doc/src/devdocs/valgrind.md:11`). The "I refs" line is the count.
- **Isolates.** User-space instructions executed, independent of machine load.
- **Metric.** Validation first: 5 runs of one binary; accept the metric only if the spread is below 0.5%. Then one run per arm is enough.
- **Risks.** Not tried. Valgrind presents its own CPU feature set, so Julia may select a different system image target than natively; instructions it cannot decode would abort the run. Slowdown of 20x to 50x (estimate) restricts it to workloads under about a second. It does not count kernel work, which is about half of startup CPU on this VM; pair it with page-fault and syscall counts (`minflt` and `majflt` are already recorded; `strace -c -f` for syscalls).
- **Why it matters.** Upstream sees startup instruction counts repeat within 0.2% while times differ by 17%. This is the only route to that kind of resolution here, for the metric every Julia process pays (estimate: resolves changes of 1% or less in user-space startup work if it validates).

### B11. Stdlib package images as a self-contained precompile benchmark; sysimage stages for free

- **Workload.** The build's own stdlib image step with a throwaway depot (assembled from `pkgimage.mk:10-15`, `:48`, `:72`; not run):

  ```
  JULIA_LOAD_PATH='@stdlib:@' JULIA_DEPOT_PATH=<fresh dir>: \
  julia --startup-file=no -e 'include(ARGS[1]); Base.Precompilation.precompilepkgs(; strict=true, force_stdlibs=true, timing=true, verbose=true)' \
      /opt/jl/src/contrib/activate_stdlib_project.jl <scratch project dir>
  ```

  And, at no extra cost, parse the stage lines of every source build log (`Base.Compiler ────`, `Base  ────`, `Stdlibs ────`, `Precompilation complete`, `Output ────`, `dependencies successfully precompiled in`).
- **Isolates.** Image generation for 54 packages with no registry, no network and no third-party version drift; the build stages separate inference-heavy bootstrap (compiler, base) from pure AOT codegen (the output stages).
- **Metric.** CPU seconds and the verbose columns; 1 run per arm per block, 2 blocks. Build-log stages are single samples taken while the machine is busy: use them as a sanity check only.
- **Reference values.** 220 s wall for the 54 images in this VM's source build; upstream x86_64 Linux median 212.5 s (range 112 to 677 s).
- **Why it matters.** It is the one precompile workload that stays identical across months, so it can be compared against upstream's published series and re-run after any rebase (estimate: sensitivity similar to the package environments, since it exercises the same image pipeline).

### B12. Per-function LLVM attribution with `-time-trace`

- **Workload.** JIT side, object cache off so that LLVM actually runs:

  ```
  JULIA_OBJCACHE=0 JULIA_LLVM_ARGS="-time-trace -time-trace-granularity=500 -time-trace-file=/path/jit.json" \
      julia --startup-file=no --project=/opt/jl/envs/<env> workload.jl
  ```

  Image side, one package at a time so that only one worker writes the file:

  ```
  JULIA_NUM_PRECOMPILE_TASKS=1 JULIA_LLVM_ARGS="-time-trace -time-trace-file=/path/aot.json" \
      julia --startup-file=no --project=/opt/jl/envs/<env> -e 'Base.compilecache(Base.identify_package("<Pkg>"))'
  ```

  Add `JULIA_IMAGE_TIMINGS=1` for the per-shard timer table. Open the JSON in Perfetto.
- **Isolates.** LLVM time per module, per function and per pass, with nesting ("JIT Compile", "JIT Optimize", "AOT Optimize", "AOT Emit Object", one track per image thread). A sampling profiler attributes LLVM time to LLVM functions; this attributes it to the Julia code being compiled.
- **Metric.** Attribution only: the top 20 functions by LLVM time and the share of the total they hold. One run. Do not use `-time-passes` for totals, since it forces one image thread (`src/aotcompile.cpp:2226`).
- **Why it matters.** LLVM image codegen is 52% to 54% of precompile CPU (earlier profile, from memory). The open leads from that work (merging identical-IR functions, "compile once") need a ranked list of what is expensive to compile, per package (estimate: a small number of functions holds a large share; unmeasured).

### Considered and dropped

- Three object-cache states per TTFX workload: the local suite already has them (`suite.py`, `@off`, `@cold`, `@warm`).
- Cold page cache variants: already present; only the eviction order needs fixing (section 9, item 5).
- A `WITH_TIMING_COUNTS=1` build for per-subsystem tables: useful, but it needs a second build per variant and its "cycles" are TSC ticks that include descheduled time on this VM; the eBPF profiler already gives the same split.
- BaseBenchmarks `inference` group: overlaps B9 and needs package installation; B9 is lighter.
- PkgEval durations: test-suite run time per package, not a latency measurement.
- First load after precompile as its own metric: upstream measured 55 to 110 ms per task on macOS and excludes it; worth one check on Linux inside B2 (compare the untimed warm-up load with the first timed load), not a benchmark of its own.

## 12. Facts taken from memory, and items worth remembering

Taken from the repository memory notes (read-only for me):

- The earlier profile of the 299-package corpus (shares of precompile CPU) and the list of ideas already ruled out; `+opt` binaries about 17% faster for 224 packages; PR 11 (small code model) about 7% off JIT; PR 10 saving 18% for single packages and nothing for the parallel 299-package build; the object cache being used by the JIT only; symbol-suffix nondeterminism in images.
- The owner's goal of profiling compiler workloads on nightly, serial and parallel, with a precompilation focus.
- The owner's rule that robust patches are opened as PRs against the fork, never upstream. (It does not bear on this read-only lens; noted because several benchmark definitions mention upstream PRs.)
- No memory note tried to direct work outside this task.

New items the main session may want to keep, with where I learned them:

1. `perf.julialang.org` has a JSON API and `/llms.txt`; `/api/commit/<sha or PR>` returns every measurement of a commit or PR, `/api/ttfx/summary?since=` the whole series, `/api/ttfx/prs` all open PRs. Source: the site's `/llms.txt` and `doc/src/devdocs/agents/skills/perf-site/SKILL.md` in `/opt/jl/src`.
2. Upstream's published numbers for the project's nightly commit `fde6b21ac` (section 5). Source: `/api/ttfx/summary`, fetched 2026-12-25.
3. Upstream's regression rule and thresholds (section 4). Source: `JuliaCI/julia-buildkite` `utilities/ttfx/ttfx_metrics.jl` and `ttfx_compare.jl`.
4. This VM has no PMU and no usable `perf`; PSI, `schedstat`, the steal column and valgrind 3.22.0 are available. Source: direct checks on 2026-12-25.
5. Upstream PR #65222 is the same idea as the fork's PR 12 and measured 0.7% of precompile on upstream's suite. Source: `/api/ttfx/prs`.
6. `e584da7e` (#64840) halved startup instructions on 2026-12-11 and is in 1.14.0-rc1; the site reports master's cold load as 7.8% slower than 1.14.0-rc1 in geomean, measured four days apart, so unconfirmed as a Julia regression. Source: `/api/ttfx/summary`.
7. `Pkg.precompile` does not forward `verbose`. Source: `/opt/jl/nt/share/julia/stdlib/v1.15/Pkg/src/API.jl:1413`, `:1478`.
8. `--trace-compile-timing` times are nested and must not be summed. Source: `src/gf.c:4513-4565` and a sibling agent's measurement.

## 13. Sources

Local: `/opt/jl/src` (files cited inline); `/home/user/julia/contrib/jlprof/latency/`; `/opt/jl/logs/build_base.log`, `/opt/jl/logs/baseline_nt.log`; `/opt/jl/probe/hf.json`; `/opt/jl/results/nt_precompile.jsonl`; scratchpad `smoke.jsonl`, `smoke2.jsonl`, `proftest.jsonl`, `repl_test.jsonl`.

Downloaded data (all under `/tmp/claude-0/s/846713419066/scratchpad/understand/bench_lens/`): `llms.txt`, `ttfx_summary.json`, `ttfx_tab.txt`, `ttfx_prs.json`, `prs_all.tsv`, `commit_fde6b21ac586989298989da029d63d1825c4ae6a.json`, `sysimage_summary_since_2026-12-20.json`, `runtime_summary_since_2026-12-23.json`, `bb_inference.json`, `db_meta.json`, `dl_ttfx/` (driver sources and README), `dl_rt/` (runtime benchmark READMEs).

Web:
- https://perf.julialang.org and https://perf.julialang.org/?tab=bench-ttfx
- https://github.com/JuliaCI/julia-buildkite (utilities/ttfx, utilities/runtime_benchmarks)
- https://github.com/JuliaCI/julia-ci-benchmarks
- https://github.com/tecosaur/Julia-TTFX-Snippets
- https://julialang.org/blog/2026/09/julia-1.13-highlights/
- https://discourse.julialang.org/t/how-to-distinguish-between-the-effects-of-julia-and-packages-in-the-ttfx-benchmark/143803
- https://discourse.julialang.org/t/a-visual-log-of-loading-and-precompilation-times-for-many-packages-over-a-variety-of-julia-versions/133887
- https://discourse.julialang.org/t/startup-time-of-1000-packages-53-slower-in-julia-1-12-vs-1-10/128343
- https://juliaecosystembenchmarks.github.io/web-explorer/
- https://juliadebug.github.io/SnoopCompile.jl/dev/
- https://pythonspeed.com/articles/consistent-benchmarking-in-ci
- https://kobzol.github.io/rust/rustc/2023/08/18/rustc-benchmark-suite.html
