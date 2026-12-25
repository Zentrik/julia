export const meta = {
  name: 'prototype-latency-ideas-2',
  description: 'Build and measure the second batch of Julia latency ideas (object cache keys, image contents, inference, loading, precompile scheduling, GC pages, shared specializations, small fixes, profile bounds), then review each adversarially',
  phases: [
    { title: 'Prototype', detail: 'one agent per idea: patch, build a variant, measure against the base build' },
    { title: 'Review', detail: 'a second agent tries to refute each prototype: numbers, correctness, landability' },
  ],
}

const S = '/tmp/claude-0/s/846713419066/scratchpad'
const U = `${S}/understand`

const COMMON = `You are a senior Julia runtime/compiler engineer working on Julia's compile latency.
FIRST read ${S}/proto/README_SHARED.md completely, INCLUDING its last section "Second batch", and follow it exactly: it explains
the shared 4-core machine, the machine lock (/opt/jl/bin/excl; bench.py and abrun lock by themselves), how to build a patched
variant, how to put several experiments behind run-time switches in ONE build, how to measure, and what to deliver.
The research reports it mentions are in ${U}/ (landscape_*.md). Read the sections your task names before you write code.
Julia source for this work: commit fde6b21ac (nightly 1.15.0-DEV.1444); line numbers in the task refer to it and may be off by a
few lines: verify every pointer in the source before relying on it.
Work in a disciplined way: understand the code path, make the smallest change that tests the idea, build, measure with
interleaved paired runs, run the relevant tests, write the report. Report failures and null results plainly; never estimate
where you could measure, and mark every estimate as an estimate. The machine is heavily shared: waiting 10-30 minutes for the
lock is normal. Prepare everything first, then use the machine in few steps; read code or write the report while you wait.
Do not stop early because of the waiting: finish the measurements that your conclusions need.`

const TASKS = [
  { name: 'objlines', kind: 'C', title: 'Object-cache key that survives line shifts and a moved checkout',
    brief: `IDEA: nightly's persistent JIT object cache is keyed by a hash of the LLVM module, and the module carries absolute source
lines and file paths in its debug metadata. Adding one comment line at the top of a file, or checking the code out in another
folder, makes every function below miss the cache (upstream issue 65790, open, no pull request: DataFrames tests take 8 s with
all hits, 13 s after a comment line was added, 20 s from another folder, 26 s without the cache; the issue author's numbers).
READ FIRST: landscape_llvm.md sections 1.4, 1.6 and idea 2 ("Make cached objects survive line shifts and path changes");
landscape_ttfx.md section 5.5; src/objcache.cpp (how the key is computed, JULIA_OBJCACHE_LOG), the debug info emission in
src/codegen.cpp (emit_function near 9886-9918, update_lineinfo near 10412-10524, the compile unit near 11716, the inline-scope
switch near 11893) and lookup_pointer in src/debuginfo.cpp (the DWARF column carries the statement index; base/stacktraces.jl
rebuilds file and line from the CodeInstance's debug info when it has a CodeInstance and a statement index).
STEP 1, MEASURE WHAT DIFFERS (no patch): compile the same functions from a file, then from the same file with one comment line
inserted at the top, then from a copy in another directory; find EVERYTHING in the hashed module that changes (DILocation lines,
DISubprogram line/scopeLine, DIFile/DICompileUnit names and directories, names with counters, strings holding paths, anything
else). Show the evidence (bitcode or textual IR diff). Count hits and misses with a private JULIA_OBJCACHE_PATH and JULIA_OBJCACHE_LOG.
STEP 2, CHANGE (C++ only, one variant "objlines"): make the module that is hashed and compiled independent of line numbers and
paths in the default configuration, WITHOUT losing anything a user sees: backtraces, Profile, code_native/code_llvm with
debuginfo=:source, --code-coverage, --track-allocation, -g2, and external tools (gdb JIT interface, perf map, VTune/ITTAPI,
OProfile listeners) must keep real file and line. The reports suggest: at debug level 1 with no listener registered emit a
constant file and line 0 and keep only the statement index (in the column), and take file and line from the CodeInstance in
lookup_pointer / on the Julia side. Check which consumers read DWARF lines directly and keep the real line table for them
(the same kind of switch exists for inline scopes). If a consumer cannot be kept correct, say so and narrow the change.
Put the new behaviour behind an environment switch (default ON in the variant, JULIA_OBJLINES=0 restores today's output) so that
one build gives the A/B.
MEASURE (private JULIA_OBJCACHE_PATH per scenario; first-run wall time and compile time of the workload, hits/misses):
(1) a generated script with about 300 functions that are each called once: cold cache, warm cache, warm after one comment line
was inserted at the top, warm from a copy in another directory; switch on vs off.
(2) the real case: a package under development. Make a private depot/environment with a writable copy of one package that the
harness workloads exercise (for example PrettyTables or DataFrames from /opt/jl/depot/packages, added by path), precompile it, run
the matching workload (see /home/user/julia/contrib/jlprof/latency/workloads/tables.jl or data.jl) to fill the cache, insert one
comment line at the top of the package's largest source file, precompile again, run again: hits, misses and first-run time,
switch on vs off. Then the same from a second copy of the package in another directory.
(3) cost when nothing changed: ttfx.base_print@off, ttfx.base_structs@off, ttfx.data@warm, jit.jit_many_small (off and
@objwarm): no regression allowed.
GUARDS (must be identical with switch on and off): the text of backtraces (file:line of every frame, inlined frames,
macro-generated code, top-level code, errors inside package code and inside session-compiled code), Profile.print output
lines, code_native(...; debuginfo=:source) annotations, results under --code-coverage=user and --track-allocation=user, -g2.
TESTS: stacktraces backtrace errorshow exceptions core misc cmdlineargs Profile InteractiveUtils Test, in the variant.
Your names: variant and worktree "objlines", patch /opt/jl/patches/objlines.diff.` },

  { name: 'ranonly', kind: 'full', title: 'Native code in package images only for what the precompile workload ran: measure, then prototype policies',
    brief: `QUESTION: how much of the native code in a package image belongs to functions that never ran while the package was
precompiled, what does it cost to build, and what does leaving it out cost at first use?
READ FIRST: landscape_inference.md sections 1.5-1.7 and 5.1 (the exact code path and the call-ABI hazard), landscape_precompile.md
sections 1.3, 2.1, 2.2 and 5.8. Code: Compiler/src/precompile.jl (enqueue_specialization! near 308-338 queues a method instance when
its CodeInstance has invoke set, is constant, is flagged by precompile(), or has inferred code that cannot be inlined;
_collect_and_infer_code near 340-440; typeinf_ext_toplevel / compile! in Compiler/src/typeinfer.jl follow every :invoke edge),
src/staticdata.c (should_store_source near 807-835), src/codegen.cpp near 6563-6582 (a call to a callee without native code goes
through the boxed jl_invoke path for the life of the image).
KNOWN (toy workload, research agent): code that was only inferred cost as much LLVM time (1.12 s) as the code that ran (about
1.1 s). Image code generation is 52% of the CPU of a 299-package build. Nobody measured real packages.
STEP 1, MEASURE (one --full variant "ranonly" that only ADDS a dump behind an environment switch, read with ccall(:getenv...)):
for every CodeInstance that gets native code in a package image record: why it was queued (ran: invoke was set before image
compilation; constant; flagged by precompile(); inferred-only and not inlineable; reached only through :invoke edges from other
queued code), whether every call site that reaches it is in a block that ends in a throw (error path only), and its size
(statements of the inferred code, and if you can the LLVM instruction count from --output-unopt-bc or the image timing
facility JULIA_IMAGE_TIMINGS). Run it for packages with real precompile workloads from the environments data, plots, dev, ad,
units, tables (for example PrettyTables, DataFrames, CSV, Plots, Unitful, Revise, JET, ForwardDiff, StaticArrays, JSON3; build
each alone with its dependencies ready, using private cache directories). Report per package and in total: share of
CodeInstances and of code size per class.
STEP 2, PROTOTYPE POLICIES behind the same kind of switch in the same build (JULIA_IMAGE_POLICY=default|nothrowonly|ranonly):
"nothrowonly" leaves out callees reached only through throwing blocks; "ranonly" compiles only what ran, constants and
explicitly flagged code, and keeps the inferred IR of the rest in the image so that it compiles on first use without inference.
Make sure skipped code is still correct at run time (it must compile on first call) and that the IR is really stored.
MEASURE with private cache directories, 3 paired rounds per comparison: precompile.{units,dev,ad,data,plots}@par wall and CPU
seconds and the size of the .ji and .so files per policy; then, with the images each policy built, load.<env> and
ttfx.<env>@off and @warm for the same environments (the harness workloads differ from the packages' own precompile workloads,
which is the realistic case), and the steady-state time of the workload's second run. Also one run-time guard that exercises a
path the precompile workload did not take, called in a hot loop, to show the cost of the boxed call path for skipped callees.
State the trade-off plainly: seconds of build time saved against milliseconds of first-use compile time and run-time cost added.
TESTS: precompile, core, and the Compiler test sets that cover precompile/typeinfer, with the default policy (must be unchanged)
and with the best policy (report failures; they show what a real implementation must handle).
Your names: variant and worktree "ranonly", patch /opt/jl/patches/ranonly.diff, caches under /opt/jl/pc/ranonly/.` },

  { name: 'infer2', kind: 'full', title: 'Inference: speculative compilation signatures, and concrete evaluation without compiling the callee',
    brief: `TWO EXPERIMENTS in the compiler, in ONE --full variant "infer2" with one run-time switch each (see README: inside the
Compiler module read the environment with ccall(:getenv...) into a Ref filled on first use).
READ FIRST: landscape_inference.md sections 1.1-1.7, 2.4, 5.2 and 5.4 (also 5.7 and 5.8 for context); the scripts and logs in
${U}/inference_work/.
PART A, speculative compilation signatures. infer_compilation_signature(::NativeInterpreter) = true (Compiler/src/types.jl:665);
the second inference pass is in Compiler/src/abstractinterpretation.jl near 322-367. Upstream pull requests 65322 and 65321 (open)
propose to stop or narrow it; upstream measured that about 1 in 20 of those signatures is ever compiled in a session, and -1.3
to -4.3% on their run metrics. In a precompile worker each such signature that cannot be inlined is ALSO compiled into the
package image, and nobody measured that side. Switch: JULIA_INFER_COMPSIG=0 turns the speculative pass off.
Measure: precompile.{units,stats,dev,ad,data}@par wall, CPU seconds, number and size of image files (private cache directories,
3 paired rounds); ttfx.base_*@off (all), ttfx.{data,plots}@off and @warm with images built by the same setting; jit.infer_compiler
and jit.jit_many_small; and the run-time guard upstream worries about: a dynamic call site whose callee would have been reached
through the compilation signature (measure call time and allocations with and without).
PART B, concrete evaluation in the interpreter. Concrete evaluation (_concrete_eval_call, abstractinterpretation.jl near
1127-1156) calls the callee through Core._call_in_world_total (src/builtins.c near 1129-1150), i.e. normal dispatch, which
compiles the callee with LLVM first (jl_compile_method_very_internal, src/gf.c near 4413) and sets mi->precompile (gf.c near
4509), so a precompile worker compiles it a second time into the image. Research measurement on a toy: about 41% of a cold
inference entry was JIT compilation nested inside inference. The runtime already has an interpreter fallback (the
--compile=min branch, gf.c near 4487-4506) and the builtin marks its extent with ptls->in_pure_callback. Prototype: inside that
extent, when the callee has no native code yet, run it in the interpreter with a statement budget, WITHOUT publishing an
interpreted CodeInstance in the method cache and without setting mi->precompile; fall back to today's path when the budget is
exceeded or the interpreter cannot run the code. Switch: JULIA_CONCRETE_INTERP=1 enables it.
First measure how much there is to win, from the baseline profiles (/opt/jl/prof/, see ${U}/jlprof_guide.md): the share of
samples with both concrete evaluation and code generation on the stack for ttfx.*@off benchmarks, and which functions are
compiled there. Then measure the prototype: ttfx.base_*@off, ttfx.{data,plots,ad}@off, jit.infer_compiler (must not move),
precompile.{units,dev,ad}@par CPU and image size, and a guard: an expensive pure function that concrete evaluation runs on
constants (it must not become much slower: that is what the budget is for). Report how many concrete evaluations took the
interpreter, how many fell back and why.
TESTS: the Compiler test sets (inference, effects, inline, irpasses, and whatever runs them from test/runtests.jl in this tree),
core, precompile, with each switch on.
Deliver two patch files without the switches described in the report (/opt/jl/patches/infer2-compsig.diff,
/opt/jl/patches/infer2-concrete.diff) plus the combined switchable patch that you built. Caches under /opt/jl/pc/infer2/.` },

  { name: 'loadjl', kind: 'full', title: 'Package loading in base/loading.jl: collections, path lookups, cache-file I/O, prefetch',
    brief: `GOAL: make \`using\` of precompiled packages faster on the Julia side of the loader. Several independent changes in ONE
--full variant "loadjl", each behind its own run-time switch (get(ENV, ...) works in Base at run time; cache the value).
READ FIRST: landscape_loading.md completely (sections 1, 2 and 5: ideas B, F, G, H, I, K; "Considered and dropped"; and section 4
for upstream work in flight, especially pull request 65931 whose pieces are merging: do not duplicate what it already does, say
where you overlap). Work files: ${U}/loading_work/ (entry_point_time.jl, header_parse_time.jl, manifest_lookup_time.jl, strace_pkg.txt).
BASELINE FACTS (nightly, one profiled run each): load.mtk 2.62 s, load.makie 1.92 s, load.ode 1.72 s, load.sci 1.42 s, load.flux
1.34 s, load.sym 0.76 s, load.plots 0.72 s, load.data 0.32 s; cold page cache: makie 2.57 s, ode 2.22 s, plots 1.11 s.
CANDIDATES (take them in this order, stop a candidate when your first measurement shows it cannot reach 1% of a load):
G. fewer garbage collections during a top-level require (loading allocates long-lived data; measure GC time inside load with
   the sections of the harness: sections.load.gc in the result rows, and Base.gc_num deltas). Try pausing or widening the
   collection interval for the duration of the outermost require and one collection decision at its end. Guard: peak RSS.
H. memoize entry_point_and_project_file (and the other repeated path probes: 367 of 747 stat calls repeat in one \`using Pkg\`)
   in the LoadingCache.
B. cache-file I/O hygiene: the header of each .ji is read up to three times and the stored source text is walked; do it once.
F. prefetch for cold page caches: the loader knows the list of dependency images before it maps the first; issue
   posix_fadvise(WILLNEED)/readahead for all of them up front. Only the .cold benchmarks can show it.
K. keep the outer LoadingCache across a nested require(into, mod).
I. manifest index, only if upstream's version (in pull request 65931) is not about to land.
First get a per-phase split of one load so you know where the Julia-side time is: Base.@time_imports and the loader's own
timing hooks (see landscape_loading.md 2.x and landscape_benchmarks.md B8), for load.plots, load.makie and load.ode.
MEASURE: the variant needs its own caches. Prime plots, data, makie and ode in /opt/jl/pc/loadjl (bench.py prime, or let the
first run do it; about 12 minutes of machine time in total, do it once, under the lock). Then paired A/B of the variant against
itself, each switch on vs all off: load.{plots,data,makie,ode} (10 rounds), load.{plots,makie,ode}.cold (5 rounds),
stdlib.{Pkg,REPL,SparseArrays,Test}, startup.e0 (must not move), repl.using. Also all switches off against base on load.plots
and startup.e0.
TESTS: loading, precompile, and the Pkg-independent parts of cmdlineargs; explain any failure.
Deliver one patch file per candidate that helped (/opt/jl/patches/loadjl-<letter>.diff, without the switch) and the combined
switchable patch. Say for each candidate: measured gain, or measured to be nothing.` },

  { name: 'pcsched', kind: 'sched', title: 'Precompile wall time for one environment: give the critical chain the CPU',
    brief: `GOAL: shorten the wall time of \`Pkg.precompile()\` for one environment on 4 cores. Such builds are bound by the longest
chain of dependent packages (90-99% of the wall time) while 2.1-3.1 of 4 cores are busy; packages on the chain are slowed
1.6-2.7x by unrelated neighbours (the same Parsers build took 11.6 s in a small environment and 31.5 s in a large one).
READ FIRST: landscape_precompile.md sections 1 (driver, worker launch, life of a worker), 2.3 (the two regimes and the
evidence), 2.4, 5.4, 5.5, 5.9, 5.10, 6 (dropped: do not re-propose) and 7 (how to measure); base/precompilation.jl (the
scheduler runs in the driver process), src/aotcompile.cpp (image threads, the jobserver waits with uv_sleep(100)).
Phase A results of the baseline (per-package seconds for every environment) are in /opt/jl/results/nt_precompile.jsonl
(field "packages"); use them to find each environment's critical chain.
STEP 1, FREE PRE-TESTS on the stock base build (private cache directories, environments dev (32 s), data (55 s) and plots
(73 s); 3 paired rounds each): JULIA_NUM_PRECOMPILE_TASKS = default, 4, 3, 2; JULIA_IMAGE_THREADS = default, 1, 2 for all
workers. Record wall, CPU seconds and the seconds of each chain package.
STEP 2, PROTOTYPE "chain first": the scheduler knows the dependency graph; estimate each package's remaining chain (number of
transitive dependents, or build times from a previous run if a timing file exists) and (a) start packages in that order,
(b) run workers that are NOT on the critical chain at lower OS priority (start them through nice, or setpriority on the child)
and/or with fewer image threads, so the chain package gets a full core and its image threads. The scheduler lives in the
driver process, so you can prototype WITHOUT a build by redefining the relevant functions of Base.Precompilation in the driver
(julia -e 'Base.eval(Base.Precompilation, ...); using Pkg; Pkg.precompile()'): the few hundred milliseconds of compilation this adds
are small against 30-70 s builds, but measure and subtract them (run the same redefinition with unchanged bodies as the
control). If a real build is needed, one --full variant "pcsched".
STEP 3, WAITING: measure how much core time is idle while a worker waits for a jobserver token or the driver sleeps in its
backoff (sample /proc/stat during the builds, or use the sched data of jlprof); try shorter waits (C-only variant) or blocking
waits, on the same three environments.
MEASURE every step with paired rounds (same environment, both arms back to back, alternate the order; abrun does this) and at
least 3 rounds; report wall, CPU seconds and peak memory. One confirmation on a large environment (sci, 188 s, or flux, 171 s)
for the best configuration only.
TESTS (if you change Base or C): precompile, loading. For a driver-only prototype, show that the set of built images is the same.
Your names: work directory pcsched, variant (if any) "pcsched", patches /opt/jl/patches/pcsched-*.diff, caches /opt/jl/pc/pcsched/.` },

  { name: 'gcpages', kind: 'C', title: 'First touch of GC pool pages: commit in batches, huge pages',
    brief: `IDEA: compilation allocates a lot (about 19% of an inference entry is allocation, 5% GC) and every fresh 16 KiB GC pool
page is first touched one 4 KiB kernel page at a time: 4.0-4.5% of the samples of one inference entry in a fresh process were
kernel page-fault work on fresh GC pages (research agent). A precompile worker is a fresh process every time.
READ FIRST: landscape_inference.md sections 2.4 and 5.9; landscape_frontend_runtime.md sections 2.4, 3.7 and 6.10 (and its
"dropped" list); src/gc-pages.c, src/gc-stock.c (pool allocation, page maps), src/gc-common.c. Transparent huge pages are in
"madvise" mode on this machine (cat /sys/kernel/mm/transparent_hugepage/enabled), so an madvise(MADV_HUGEPAGE) takes effect.
Upstream: pull request 65039 (huge pages for large buffers only), issue 50600.
STEP 1, MEASURE FIRST (stock base build): minor faults, system time and wall time of jit.jit_many_small, jit.infer_compiler,
ttfx.base_print@off, ttfx.data@off and of one precompile worker (build one package alone, for example PrettyTables or
DataFrames, with dependencies ready and a private cache directory); with jlprof or bpftrace attribute page-fault time to GC
pool pages against everything else (malloc, LLVM, image mappings, stacks).
STEP 2, PROTOTYPE (C only, variant "gcpages", each behind an environment switch read once): (a) when the pool takes a fresh
page from a region, pre-fault the next N pages with one madvise(MADV_POPULATE_WRITE) call (Linux 5.14+, fall back silently),
N from data (try 8, 32, 128 pages); (b) madvise(MADV_HUGEPAGE) on the region that pool pages come from; (c) both.
MEASURE (paired, variant against itself with the switch off; at least 7 rounds, 30 for startup): the benchmarks of step 1,
plus startup.e0 and startup.hello (must not get slower: a process that allocates little must not pay), plus peak RSS of every
benchmark (the cost of pre-faulting and of huge pages is memory), plus precompile.{units,dev}@par wall and CPU with private
caches (4 workers at once: memory and compaction effects show here).
TESTS: gc, core (subset), threads, and test/gc if it exists in this tree; run with each switch on.
Your names: variant and worktree "gcpages", patch /opt/jl/patches/gcpages.diff.` },

  { name: 'dupspec', kind: 'full', title: 'Specializations that many packages compile again: who owns them, and put the Base-owned ones into the system image',
    brief: `QUESTION: in the earlier profiling session 160 s of 1,285 s of compile time (13%) in a 299-package build was a signature
that another package had compiled too. An external specialization is stored only in the images of packages that call it. How
much of that is a Base or standard-library method specialized on Base or standard-library types (so that it could be compiled
once, into the system image or a stdlib image), and what does adding it buy?
READ FIRST: landscape_inference.md sections 1.7 and 5.5; landscape_precompile.md section 2.4; ${S}/prev_session/digest_00.md
section 2.7 ("Wasted work, from --trace-compile of all 673 builds": a wrapper \`julia\` gave every precompile worker its own
--trace-compile file with timings) for the method; contrib/generate_precompile.jl and how the system image workload is built.
STEP 1, MEASURE (stock base build, private cache directories): precompile the environments stats, units, dev, ad, data, plots,
tables and web (about 6 minutes of machine time in total; run them one after another in ONE locked script) with a compile trace
with timings from every worker. For each traced signature decide: owner module of the method, owner modules of all types in the
signature; class it as (1) Base/stdlib method on Base/stdlib types, (2) Base/stdlib method on package types, (3) package
method. Count in how many workers each signature is compiled and sum its time. Report: total compile time; time of signatures
compiled in two or more workers, by class; the top 60 class-1 signatures with count and time; how many of them the system image
already has (they would then be recompiles for another reason: say which). The traces are contended timings: say so.
STEP 2, IF class 1 duplicated time is at least about 1.5% of the total: build ONE --full variant "dupspec" that adds those
signatures as precompile statements to the system image workload (the way Base adds its own: find the right file; statements
that fail to compile must be dropped), and measure: system image size and build time; startup.e0 (the image got bigger: must
not get slower by more than noise), precompile of the same eight environments (wall, CPU seconds, summed image size; 3 paired
rounds for dev, data and plots, one round for the rest), ttfx.base_*@off (session code benefits too), and the count of those
signatures still compiled by workers (should be zero).
If class 1 is small, do not build: report the breakdown and which packages own the rest (candidates for precompile statements
in a shared dependency such as Tables, StaticArrays, OrderedCollections, DataStructures).
TESTS (if you build): precompile, and a clean start of the REPL.
Your names: work directory dupspec, variant and worktree "dupspec", patch /opt/jl/patches/dupspec.diff, caches /opt/jl/pc/dupspec/.` },

  { name: 'smallfix', kind: 'full', title: 'Small robust fixes: line table copy in lowering, uninferred compiles in --trace-compile, macro helpers, Test backtraces',
    brief: `FOUR SMALL, INDEPENDENT CHANGES, each meant to become its own pull request: keep each minimal, with a test, in ONE --full
variant "smallfix" (apply /opt/jl/patches/symname-lazy2.diff and /opt/jl/patches/stacktrace-skipc.diff first: part D builds on them).
A. SourceByteTable: lowering copies the line table of the whole file for every statement it lowers. READ landscape_frontend_runtime.md
   sections 3.4 and 6.2 and the scripts ${U}/frontend_work/sbt_*.jl, lower_bench.jl (a research prototype measured -4.0 to -4.6%
   lowering time and -7.8% allocation on three Base files, and per-statement cost growing 3.2x in a 32,000-line file). Write the
   real fix (binary search or a shared table) in JuliaSyntax/JuliaLowering sources, with a test; measure with those scripts in the
   variant against base (interleaved in one process where the scripts support it), plus a 32,000-line generated file.
B. --trace-compile does not show compiles of uninferred code (macro expanders, top-level thunks, fallbacks), which hides a large
   cost from every tool that reads the trace (the first use of 19 common macros costs 557-722 ms cold). READ landscape_ttfx.md
   sections 2.3 and 5 (the idea "show uninferred compiles in --trace-compile") and src/gf.c (where precompile statements are
   printed: record_precompile_statement and its callers). Print such compiles as comment lines (so that a trace file replayed as
   precompile statements stays valid), with the time when --trace-compile-timing is on. Test in test/cmdlineargs.jl or where the
   existing trace-compile tests live.
C. Macro helper functions that every process compiles again: READ landscape_frontend_runtime.md section 6.9 (ccall_macro_parse
   23.6 ms, _gen_allocation_measurer 7.2 ms, about 48 ms in total at -O0 with a warm cache on base_macros_first_use.jl). Find
   which helper specializations are compiled at first use of @ccall, @time, @allocated, @test, @show, @assert, @kwdef, @enum,
   @views, @inbounds-family and docstrings (use --trace-compile-timing on ${U}/frontend_work/base_macros_first_use.jl with
   JULIA_OBJCACHE=0), and add them to the system image workload the way Base does it. Measure the script before and after and
   the system image size.
D. The Test standard library looks up every frame of a backtrace in full, several times, to decide what to print for a failed or
   errored test (stdlib/Test/src/Test.jl lines 49, 67, 75, 90, 100 call StackTraces.lookup(ip)); the lookup of a C frame loads
   the debug info of libjulia. With the stack-trace patches named above, StackTraces.lookup(ip, true) skips C frames cheaply.
   Use it where only Julia frames matter, and avoid looking up the same ip more than once. Measure: time from a failing @test
   and from an erroring @test to the end of its printed report, first occurrence in a process (script with 1 failure, 1 error;
   also 50 failures), base vs st vs smallfix; harness ttfx.base_test@off and stdlib.Test.
Also check quickly (measure only, no patch unless it is clearly safe): the cost of JuliaLowering's DEBUG assertions in release
builds (landscape_frontend_runtime.md 2.3 and 6.4).
TESTS: JuliaSyntax and JuliaLowering test sets, syntax, cmdlineargs, Test, stacktraces, backtrace, errorshow, and precompile.
Deliver /opt/jl/patches/smallfix-{sbt,tracecompile,macrohelpers,testbt}.diff, each applying on its own to fde6b21ac (testbt on
top of the two stack-trace patches), each with its measurements and tests in the report. Caches /opt/jl/pc/smallfix/.` },

  { name: 'bounds2', kind: 'measure', title: 'Upper bounds from the baseline profiles for the unprototyped ideas; REPL stack in the system image',
    brief: `MEASUREMENT ONLY. Many ideas on the list have sizes that are estimates. Replace as many as possible with measured upper
bounds, mostly WITHOUT machine time, from the profiles of the nightly baseline.
READ FIRST: ${U}/jlprof_guide.md (how the profiles are stored and queried: profile.py, breakdown.py, the DuckDB files) and
/home/user/julia/contrib/jlprof/latency/profile.py; the list of ideas with their estimated sizes is
/home/user/julia/contrib/jlprof/latency/IDEAS.md (generated from ideas_data.py). Profiles: /opt/jl/prof/nt/<benchmark>#<rep>/
(raw), /opt/jl/prof/nt.duckdb and /opt/jl/prof/reports_nt/ once the baseline has ingested them (it is still running: use what
exists; if the database is not there yet, ingest a COPY of the benchmarks you need into your own database under the lock,
never write into /opt/jl/prof). Compile traces will appear in /opt/jl/trace/nt/.
PART 1, for each of these ideas give the measured share of wall time (and of CPU samples) in the benchmarks where it applies,
with the stack patterns you used, so that it is an honest upper bound of what the idea could save:
 - edge verification and backedge insertion when images load (repl.prompt, stdlib.REPL, stdlib.Pkg, load.{plots,makie,ode,mtk});
 - garbage collection during loads (load.*), and during first calls (ttfx.*@off);
 - dlopen and relocation of JLL libraries, and of pkgimage .so files, in load.*;
 - image restore in C (relocation, uniquing, method activation) against Julia-side loader code (path lookups, header reads,
   stale checks) in load.*: this split decides between work on staticdata.c and work on loading.jl;
 - kernel page-fault time by mapping (image file mappings, GC heap, malloc, stacks) in load.*, ttfx.*@off and startup.e0;
 - code generation nested inside concrete evaluation in ttfx.*@off;
 - compiling macro expanders and uninferred top-level thunks (jl_compile_method... with unspecialized/uninferred source) in
   ttfx.base_*@off and stdlib.Test;
 - printing through show/print for different IO types (compile time under show/print frames) in ttfx.*@off and repl.*;
 - LLVM optimization against instruction selection/emission against linking/registration in the JIT, per benchmark group;
 - type inference share, and within it constant propagation and inlining, in ttfx.*@off and @warm;
 - method lookup/dispatch cache misses (jl_gf_invoke_lookup, ml_matches) in ttfx.* second-run sections.
 Give one table: idea, benchmarks, share (median over the benchmarks and the largest), absolute seconds, confidence.
PART 2, REPL stack in the system image (a real measurement; needs ONE --full variant "bounds2", build it only after part 1 is
written down): in stdlib/stdlib.mk move REPL and what it needs before the first prompt (StyledStrings, JuliaSyntaxHighlighting,
Markdown, InteractiveUtils and their dependencies; check which are loaded at the "ready" prompt with Base.loaded_modules) from
INDEPENDENT_STDLIBS to STDLIBS_WITHIN_SYSIMG, build, and measure against base with the harness: repl.prompt (prompt and
ready), repl.eval, repl.help, repl.error, startup.e0, startup.hello, stdlib.REPL; system image size; private dirty memory of
an idle REPL. This is the upper bound for "put the REPL stack into the system image" (estimated at about 100 ms).
TESTS: none beyond a clean REPL session in the variant.
Your names: work directory bounds2, variant and worktree "bounds2", caches /opt/jl/pc/bounds2/.` },
]

const PROTO_SCHEMA = {
  type: 'object',
  properties: {
    name: { type: 'string' },
    status: { type: 'string', enum: ['works', 'partial', 'negative', 'failed'] },
    one_line: { type: 'string', description: 'what was changed and the headline result, one sentence' },
    patches: { type: 'array', items: { type: 'object', properties: { path: { type: 'string' }, what: { type: 'string' }, files_touched: { type: 'array', items: { type: 'string' } }, lines_changed: { type: 'integer' } }, required: ['path', 'what'] } },
    variant_dir: { type: 'string' },
    measurements: { type: 'array', items: { type: 'object', properties: {
      benchmark: { type: 'string' }, metric: { type: 'string' }, base: { type: 'number' }, variant: { type: 'number' }, unit: { type: 'string' },
      change_pct: { type: 'number' }, n: { type: 'integer' }, kind: { type: 'string', enum: ['measured', 'estimate'] }, note: { type: 'string' } },
      required: ['benchmark', 'metric', 'kind'] } },
    guards: { type: 'array', items: { type: 'object', properties: { what: { type: 'string' }, result: { type: 'string' } }, required: ['what', 'result'] } },
    tests: { type: 'array', items: { type: 'object', properties: { set: { type: 'string' }, result: { type: 'string' } }, required: ['set', 'result'] } },
    unfinished: { type: 'array', items: { type: 'string' } },
    risks: { type: 'array', items: { type: 'string' } },
    landability: { type: 'object', properties: { score_1_to_5: { type: 'integer' }, reasoning: { type: 'string' }, upstream_overlap: { type: 'string' } }, required: ['score_1_to_5', 'reasoning'] },
    new_ideas: { type: 'array', items: { type: 'string' }, description: 'other opportunities noticed on the way, with evidence' },
    report_path: { type: 'string' },
  },
  required: ['name', 'status', 'one_line', 'measurements', 'report_path'],
}

const REVIEW_SCHEMA = {
  type: 'object',
  properties: {
    name: { type: 'string' },
    verdict: { type: 'string', enum: ['confirmed', 'confirmed_smaller', 'not_reproduced', 'incorrect_patch', 'unverified'] },
    headline_recheck: { type: 'object', properties: { benchmark: { type: 'string' }, base: { type: 'number' }, variant: { type: 'number' }, unit: { type: 'string' }, n: { type: 'integer' }, agrees_with_author: { type: 'boolean' } } },
    issues: { type: 'array', items: { type: 'object', properties: { severity: { type: 'string', enum: ['blocker', 'major', 'minor'] }, where: { type: 'string' }, problem: { type: 'string' }, fixed_by_reviewer: { type: 'boolean' } }, required: ['severity', 'problem'] } },
    extra_tests: { type: 'array', items: { type: 'object', properties: { set: { type: 'string' }, result: { type: 'string' } }, required: ['set', 'result'] } },
    recommended_action: { type: 'string', enum: ['open_pr_now', 'open_pr_after_fixes', 'list_as_idea_with_numbers', 'drop'] },
    landability_1_to_5: { type: 'integer' },
    notes: { type: 'string' },
    review_path: { type: 'string' },
  },
  required: ['name', 'verdict', 'issues', 'recommended_action', 'notes'],
}

const results = await pipeline(
  TASKS,
  t => agent(`${COMMON}

YOUR TASK (${t.name}): ${t.title}

${t.brief}

Work directory: ${S}/proto/${t.name}/ (exists). Write ${S}/proto/${t.name}/report.md and return the structured summary.`,
    { label: `proto:${t.name}`, phase: 'Prototype', schema: PROTO_SCHEMA }),
  (r, t) => {
    if (!r) return { name: t.name, proto: null, review: null }
    const paper = t.kind === 'measure'
    return agent(`${COMMON}

YOU ARE THE REVIEWER of the prototype "${t.name}" (${t.title}). Another agent did the work; your job is to try to REFUTE it.
Its report: ${S}/proto/${t.name}/report.md. Its structured summary:
${JSON.stringify(r, null, 1)}

The original task given to the author was:
${t.brief}

Review in this order and keep machine time small (about 15 minutes of locked time at most):
1. Numbers: compare every claimed number with the raw result files in the work directory. ${paper ? 'This task is measurement only: check the method (which stacks were counted, double counting, whether a share is of wall time or of samples, enough repetitions, what was really compared) and spot-check TWO numbers by recomputing them from the raw data.' : 'Re-run the headline comparison yourself (paired, interleaved, enough repetitions) and ONE guard the author did not run.'}
2. ${paper ? 'Conclusions: does each bound really bound the idea it is attached to? Name confounders (profiler overhead, a single run, sampling of blocked time, cache state).' : 'Correctness: read the diff line by line. Look for behaviour changes, races, missed cases (--compile=min/all, precompile workers, image generation, other platforms and architectures, sanitizer builds), leaks, and style that maintainers would reject. Run one or two test sets the author skipped that could plausibly fail.'}
3. Landability: would Julia maintainers merge this? Is there upstream work in flight that the author missed (see the "in flight" sections of the landscape reports)? What is the smallest version that could land?
You may fix SMALL defects yourself in the author's worktree and variant (then regenerate the patch file and say exactly what you changed). Do not redesign.
Write your review to ${S}/proto/${t.name}/review.md and return the structured verdict. Default to "unverified" when you could not check something.`,
      { label: `review:${t.name}`, phase: 'Review', schema: REVIEW_SCHEMA })
      .then(v => ({ name: t.name, proto: r, review: v }), e => ({ name: t.name, proto: r, review: null, review_error: String(e && e.message || e) }))
  }
)
return results
