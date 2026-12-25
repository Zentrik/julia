# Handoff: Julia latency work (2026-12-25)

The session doing this work hit its usage limit on 2026-12-25 with about 20 experiments in flight. This file says what was
done, what each experiment got to, and how to carry on. Everything referenced is in this directory unless it says otherwise.

## The task

Make Julia faster to compile and to start: benchmark precompilation, time to first execution, package loading and time to the
first prompt; define the benchmarks, run them all, find optimizations, and keep a list of ideas ranked by size of win and
ease of landing upstream. Standing preferences of the user (where pull requests go, and so on) are in this repository's
Claude Code memory.

## What exists

| Thing | Where |
|---|---|
| Harness: 210 benchmarks, paired A/B runs, reports | `bench.py`, `suite.py`, `report.py`, `workloads/`, `profile.py`, `census.py` |
| Ranked list of 55 ideas | `IDEAS.md`; edit `ideas_data.py`, regenerate with `python3 ideas.py` |
| The same list as a page, with baseline tables | artifact "Julia latency ideas", https://claude.ai/artifact/87wuioy8noEFrytRCwY9e9 |
| Baseline and A/B results (raw rows) | `handoff/results/*.jsonl` |
| Pull request: register for `membarrier` early (`julia -e 0` -47%) | https://github.com/Zentrik/julia/pull/15 |
| Pull request: skip C frames in stack traces (first REPL error -19%) | https://github.com/Zentrik/julia/pull/19 |
| Experiment patches, against nightly `fde6b21ac` | `handoff/patches/` (`split/` has the separable parts) |
| Experiment scripts and small raw results | `handoff/experiments/<name>/` |
| The brief each experiment agent was given | `handoff/workflows/*.js` |
| Research notes on upstream pull requests and issues | `handoff/research/landscape_*.md` |

Other sessions of the same user worked on precompilation and opened pull requests 2-14 and 16-18 on the fork.

## Results so far

Measured on a shared 4-core virtual machine. None of these prototypes has had its tests run or been reviewed.

| Experiment | Result | State | Next step |
|---|---|---|---|
| `macrointerp`: run macro expanders in the interpreter, compile the hot ones | First expansion of 200 new macros 3.90 -> 0.26 s (-93%); of about 90 Base macros 2.03 -> 0.70 s (-66%, -9% warm cache); first script using `Test` -15%; a macro looping 10,000 times +11-13% | built, measured | Best candidate. Remove the `JULIA_MACRO_INTERP*` switches, add tests (backtraces from macros, world age), run `core`, open a pull request |
| `lazycodegen`: load libjulia-codegen and LLVM on first use | `julia -e 0` 19.4 -> 14.3 ms (-26%); `-E 1+1` and a script that compiles +4-5% | built, measured | Review the loader trampolines; run `cli`, `embedding`, signal and stack-walk tests; check non-x86 |
| `initcosts`: five small fixed costs of startup | every start -5 to -6% (`julia -e 0` 19.4 -> 18.3 ms) | built, measured; `report.md` unfinished | Split into small pull requests (`patches/split/`), count instructions for each |
| `imgfaults`: page faults when mapping images | system image: `julia -e 0` -15% with huge pages for its front and no slides read; package images: -3% for Makie and ODE | built, screened | Run `batchC.sh` (more rounds, modes 8-11), which never ran |
| `gcpages`: populate GC pool pages in batches | kernel microbenchmark: 3.1 us -> 0.8-1.1 us per 16 KB page | written | Build and time `jit.*` and `ttfx.*` |
| `printbuf`: compile printing once, for one IO type | output identical over 8.8 MB, sweep 132 -> 110 s; **but** printing a container to a file takes 1.1-5x as long per call | overlay only | Solve the per-call cost before anything else |
| `jitfixed`: fixed cost of compiling a small function | profile: 2.9 ms per function, 0.64 ms warm, of which hashing the cache key 18% | four patches written, not timed | Build each and time `jit.jit_many_small` |
| `optnone`: no LLVM optimization for uninferred code and big top-level thunks, interpret top-level `@eval` loops | a test set looping over 120 `@test` lines 1.34 -> 0.77 s (-42%); first script using `Test` -6%; other first calls within noise | built, measured; stress run cut off | Run `experiments/optnone/stress.sh`, drop the `JL_XP_*` switches, time the `@eval` loop case. Keep `ExpandAtomicModifyPass` required |
| `replgaps`: REPL precompile gaps, input lag after a prompt blink | traces collected | written | Build, time `repl.*` |
| `loadjl`: package loading in `base/loading.jl` | profile of `using CairoMakie`: image restore 60%, backedges 26%, `__init__` 7%; path and TOML handling about 2%, so expect little | written | Time `load.*`, probably drop most of it |
| `objlines`: object-cache key that survives line shifts | unpatched: a shifted line or a copied checkout misses 1 of 4 lookups | written | Build, repeat the four steps in `experiments/objlines/` |
| `forkfixes`: fork pull requests 3-8 and 12-14 together | all nine apply to `fde6b21ac` | ported | Build (full), time `precompile.*@par` against `base` |
| `codemodel`: fork pull request 11 on first calls | - | ported | Build, time `ttfx.*@off`, test code far from the system image |
| `tpde`: fork pull requests 1-2 on first calls | - | ported | Build with `USE_TPDE := 1`, compare `JULIA_TPDE=1` with 0 |
| upstream pull request 65829 (cache of inferred code) | merges into `fde6b21ac` without conflicts (`git merge pr-65829`) | not built | Full build, time `ttfx.*@warm` and `load.*` |
| `infer2`, `ranonly`, `dupspec`, `pcsched`, `smallfix` | - | patch or tool written; at most a smoke run | See the brief in `handoff/workflows/` |
| `bounds`, `bounds2` | - | never started | |

Also open:

* **Pull request 19 has had no independent review.** The three reviewers were cut off. Their scripts are in
  `handoff/experiments/review-stacktrace/`; a differential lookup over 188,384 addresses gave identical non-C frames.
* **Existing bug found on the way:** `get_function_name_and_base` (`src/debuginfo.cpp`) keeps one symbol map per object file but
  fills it with the symbols of one section, that of the first lookup. Later lookups in other sections get wrong or empty names.
* The ranked list was never audited against its sources; the two auditors were cut off.

## Baseline

Nightly `fde6b21ac`, in `handoff/results/`. `nt_clean.jsonl` has the repeated timings to compare against (startup 10 runs,
standard library 5, REPL and package load 3, first calls 1); `nt_precompile.jsonl` the precompile times; `census_nt.md` what
each benchmark compiled; `nt_trace.jsonl` the runs those traces come from.

`nt_timing.jsonl` is an earlier pass of single runs made while about twenty jobs shared the machine (`julia -e 0` reads
54 ms there and 19-22 ms on an idle machine). Do not compare against it.

## Setting up a new machine

The work ran on Ubuntu 24.04, 4 cores, 15 GB, as root, with everything under `/opt/jl`.

1. `git clone https://github.com/JuliaLang/julia.git /opt/jl/src`; check out `fde6b21ac` into `/opt/jl/build` with
   `handoff/tools/Make.user.source-build`; `make -j4`. Variant `nt` is the official nightly of that commit in `/opt/jl/nt`
   (a second source build does if the binary is gone).
2. Copy `handoff/envs/` to `/opt/jl/envs` and `Pkg.instantiate()` each with `JULIA_DEPOT_PATH=/opt/jl/depot`.
3. Copy `handoff/tools/{excl,abrun,mkvariant,agentpeek}` to `/opt/jl/bin`; make `/opt/jl/{vip,patches,logs,results,wt,ovl,pc}`.
4. A patched build is `mkvariant NAME [--full] PATCH...`: a copy-on-write overlay of `/opt/jl/build` (never build in that
   directory again). After a restart, `mkvariant NAME` mounts it again.
5. Run `python3 bench.py run OUT.jsonl --variants mb,NAME --filter REGEX --reps N`, then `python3 report.py OUT.jsonl --ab mb,NAME`.
   `variants.json` (or `$LAT_VARIANTS`) names each binary and its package-cache directory. `mb` is the base build plus
   `patches/split/membarrier-early.diff`, the right reference for C-only variants.

`handoff/tools/README_SHARED.md` has the fuller rules the experiment agents followed.

## Things that cost time

* Anything timed or heavy goes through `excl`, `abrun` or `bench.py`, which share `/opt/jl/machine.lock`.
* Timings on this VM differ by 7% or more between identical runs. Use paired runs, and instruction counts for small effects.
* Ad-hoc timing needs `JULIA_OBJCACHE=0` or a private `JULIA_OBJCACHE_PATH`; the default cache is shared by all nightlies.
* The `Test` standard library's own tests fail under `JULIA_TEST_FAILFAST=1`, on an unpatched build too.
* `ttfx.sci` failed until 2026-12-25 for lack of `using LinearAlgebra: I`.
* A container restart kills background jobs and drops the overlay mounts.

## Not in this repository

Profiles, traces, object caches and builds (too large), and the digest of the earlier profiling session, which quotes a
private conversation; that session's transcript (`session_01SRs8kvac3YxwnWJo6gerSD`, "Julia compiler profiling plan") has it.
