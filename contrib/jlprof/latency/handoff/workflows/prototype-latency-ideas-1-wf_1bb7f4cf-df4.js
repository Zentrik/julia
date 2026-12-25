export const meta = {
  name: 'prototype-latency-ideas-1',
  description: 'Build and measure the first batch of Julia latency ideas as patched variants, then review each one adversarially',
  phases: [
    { title: 'Prototype', detail: 'one agent per idea: patch, build a variant, measure against the base build' },
    { title: 'Review', detail: 'a second agent tries to refute each prototype: numbers, correctness, landability' },
  ],
}

const S = '/tmp/claude-0/s/846713419066/scratchpad'
const U = `${S}/understand`

const COMMON = `You are a senior Julia runtime/compiler engineer working on Julia's compile latency.
FIRST read ${S}/proto/README_SHARED.md completely and follow it exactly: it explains the shared 4-core machine, the machine lock
(/opt/jl/bin/excl; bench.py and abrun lock by themselves), how to build a patched variant, how to measure, and what to deliver.
The research reports it mentions are in ${U}/ (landscape_*.md). Read the sections your task names before you write code.
Julia source for this work: commit fde6b21ac (nightly 1.15.0-DEV.1444); line numbers in the task refer to it.
Work in a disciplined way: understand the code path, make the smallest change that tests the idea, build, measure with
interleaved runs, run the relevant tests, write the report. Report failures and null results plainly; never estimate where you
could measure, and mark every estimate as an estimate. Waiting for the machine lock is normal: read code meanwhile.`

const TASKS = [
  { name: 'macrointerp', kind: 'C', title: 'Run macro expanders in the interpreter',
    brief: `IDEA: run macro expanders in the interpreter instead of compiling them with LLVM in every process.
READ FIRST: landscape_frontend_runtime.md sections 3.3 and 6.1; landscape_ttfx.md sections 2.3(a) and 5.3. Scripts that measured it:
${U}/frontend_work/base_macros_first_use.jl, macro_first_use.jl, macro_compiled.jl and ${U}/ttfx_work/macro_time.jl, macro_ci.jl.
KNOWN (measured by the research agents on stock nightly): no macro method in the system image has native code; the first expansion of
19 common macros costs 557-722 ms at -O2 with the object cache off, 46-52 ms with a warm cache, 25 ms under --compile=min; in steady
state a compiled expander is not faster than an interpreted one.
CHANGE (C only, src/gf.c): in jl_compile_method_very_internal (near line 4530; the fallback is near 4569-4621) make calls of macro
methods (jl_method_is_macro) use jl_fptr_interpret_call when the source does not need the compiler (see the compile=min branch near
4453-4507 and jl_code_requires_compiler), instead of compiling the unspecialized method with LLVM. Decide with evidence whether a
hotness rule is needed (compile after N calls, or at once when the body has loops) and implement the simplest rule that survives your
guard cases. Do not change: macros that already have native or inferred code, modules with @compiler_options, --compile=all/min.
MEASURE: (1) the research scripts above, base vs variant, with JULIA_OBJCACHE=0 and with private cold and warm object caches;
(2) harness: ttfx.base_test@off, ttfx.base_meta@off, ttfx.base_structs@off, jit.test_ranges, jit.test_sorting (Base test files, macro
heavy), stdlib.Test, at least 5 reps; (3) package precompile with PRIVATE pc directories (precompile.units@par and precompile.dev@par,
3 rounds per side): workers expand the macros of the package they build; (4) guards: a macro whose expander loops over a large
expression (about 10,000 nodes), and one macro expanded 100,000 times through macroexpand in a loop, to see what a hot expander costs
interpreted; startup.e0 must not change.
TESTS: syntax, core, misc, docs, staged, and the Test stdlib; explain any failure.
Your names: variant and worktree "macrointerp" (worktree /opt/jl/wt/src-macrointerp already exists), patch /opt/jl/patches/macrointerp.diff.` },

  { name: 'optnone', kind: 'C', title: 'No LLVM optimization for uninferred code and big top-level thunks; interpret top-level @eval loops',
    brief: `IDEA A: compile code emitted from uninferred source, and very large top-level thunks, without LLVM optimization (function
attributes optnone + noinline), because such code is all dynamic calls on boxed values and usually runs once.
IDEA B: stop compiling top-level \`for ... @eval ... end\` loops (a regression of the new lowering against flisp).
READ FIRST: landscape_ttfx.md sections 2.3 and 5.2; landscape_llvm.md section 1.7 and ideas 4 and 8; landscape_frontend_runtime.md
sections 3.5 and 6.3. Scripts: ${U}/ttfx_work/thunk.jl, macro_time.jl, hotloop*.jl; ${U}/frontend_work/toploop.jl, toploop2.jl.
KNOWN (measured, stock nightly): a @testset holding a 2-iteration loop around 120 @test lines takes 2654 ms at -O2, 690 ms at -O0 and
25 ms under --compile=min; its thunk has 29,524 LLVM instructions and the optimizer alone takes 954 ms. A top-level @eval loop costs
2.1-2.5 ms more than the same definitions written without a loop, because the thunk is inferred and compiled; flisp interpreted it.
CHANGE A (C++ only, src/codegen.cpp): in emit_function (attributes are set near 9862; the invoke wrappers already get
OptimizeNone+NoInline near 9168) add optnone+noinline when the source is uninferred (the test codegen already uses near 9648), and
for a top-level thunk above a statement-count threshold that you choose from data. Verify that every pass Julia needs still runs on
optnone functions (landscape_llvm.md says ExpandAtomicModifyPass is optional: check and handle it) and that such functions use
FastISel in the back end. For big thunks, also measure the alternative of interpreting them (src/toplevel.c decides between
interpreter and compiler through has_loops/has_defs and friends) on thunk.jl before you choose; but a hot numeric top-level loop
must stay fast (hotloop4.jl: 3.7 ns/iteration compiled at -O2, 17.6 ns at -O0, about 1300 ns interpreted).
CHANGE B (prefer C only: expr_attributes in src/toplevel.c near 416-441; otherwise the @eval expansion in
JuliaLowering/src/syntax_macros.jl:283-318, which needs a --full build): make a top-level loop whose body evaluates definitions
through @eval run in the interpreter again. Do not key on Expr(:latestworld): a numeric loop with \`global s += i\` carries it too
and must stay compiled.
Deliver A and B as two patch files (/opt/jl/patches/optnone-uninferred.diff, /opt/jl/patches/optnone-evalloop.diff); build both
into one variant if both are C/C++ only.
MEASURE: thunk.jl, macro_time.jl, toploop.jl, toploop2.jl, hotloop4.jl (guard), base vs variant with JULIA_OBJCACHE=0; harness
ttfx.base_test@off, ttfx.base_meta@off, ttfx.base_script@off (a top-level script with globals: target and guard),
ttfx.base_structs@off, jit.test_ranges, jit.test_sorting, jit.test_numbers, jit.jit_many_small (guard), at least 5 reps.
Report compile time and run time separately where you can.
TESTS: core, syntax, llvmcall, ccall, atomics, threads and the Test stdlib.
Your names: variant and worktree "optnone" (worktree /opt/jl/wt/src-optnone exists).` },

  { name: 'jitfixed', kind: 'C', title: 'Fixed cost of JIT-compiling one small function',
    brief: `QUESTION: why does JIT-compiling one trivial function cost 1.5-2.4 ms, and what removes most of it?
READ FIRST: landscape_ttfx.md sections 1, 2.1, 2.2 and 5.10; landscape_llvm.md sections 1.4, 2 and ideas 10-11.
Scripts: ${U}/ttfx_work/fixed.jl, fixed2.jl, batch.jl. Harness benchmarks: jit.jit_many_small (also -O0/-O1/@objwarm), ttfx.base_*.
KNOWN (measured): 300 distinct trivial methods f_i(x::Int)=x+i, each called once through dynamic dispatch, cost 2.36 ms per function
at -O2 with the object cache off (optimizer 0.66 ms, optimize+emit 2.3 ms), 1.53 ms at -O0, 0.47-0.65 ms with a warm object cache
and 0.019 ms interpreted. Inside one module each extra CodeInstance adds 1.47 ms at -O2 of which the optimizer is 0.15 ms: emission
dominates. Each CodeInstance is two LLVM functions (the specsig body and its jlcall invoke wrapper).
TASK: (1) Profile with jlprof (guide: ${U}/jlprof_guide.md) a process that compiles many small functions, cache off and cache warm,
and attribute the per-function time to concrete steps: IR generation, the IR pass pipeline, construction of pass managers and
target machinery, each group of machine passes, MC emission, debug info and unwind tables, handling of the object buffer (copies,
re-parsing, compression of debug objects kept for backtraces), JITLink (graph building, memory manager, mmap/mprotect system calls,
eh-frame registration, debugger/profiler listeners), ORC bookkeeping and locks, object-cache key hashing. Use stacks and syscall
counts; give a table that sums to the total.
(2) Take the largest avoidable fixed costs and prototype fixes in src/ (jitlayers.cpp, codegen.cpp, debuginfo.cpp, ...).
Candidates named in the reports, to be checked against the profile rather than assumed: build the object emission pipeline once
and reuse it (check whether fde6b21ac already has this from upstream PR 64983), emit the invoke wrapper only when something needs
it, avoid the object copy and re-parse (jitlayers.cpp near 840-850), avoid compressing and storing a debug object per module
(debuginfo.cpp near 409-426), batch the page-protection changes and finalization of many small objects.
(3) MEASURE base vs variant: per-function cost with fixed.jl and batch.jl, jit.jit_many_small (all its variants),
ttfx.base_print@off, ttfx.base_structs@off, ttfx.base_script@off, ttfx.plots@off and ttfx.data@off (package caches for base
exist), at least 5 reps; guards: second-call sections and the run sections of jit.* must not change, peak memory (rss).
TESTS: core, backtrace, stacktraces, llvmcall, ccall; test/llvmpasses only if you touch a pass.
Your names: variant and worktree "jitfixed" (worktree /opt/jl/wt/src-jitfixed exists), patches /opt/jl/patches/jitfixed-<what>.diff
(one file per independent change).` },

  { name: 'imgfaults', kind: 'C', title: 'Page faults when mapping and relocating package images and the system image',
    brief: `IDEA: stop paying one copy-on-write page fault per pointer-containing page when a package image is mapped and relocated,
and fault in the part of the system image that startup writes in one call.
READ FIRST: landscape_loading.md sections 1.2, 2.1, 2.3, 2.4 and idea A (E and F for context); landscape_startup.md sections 1.3,
2.4 and idea 6. Tools: ${U}/loading_work/cowbench.c, jistat.c; ${U}/startup_work/ji_parse.py, smaps_probe.jl, smaps_probe2.jl.
KNOWN: a package image heap is mapped MAP_PRIVATE from its .ji file and then relocated in place, so every pointer page is written:
one fault to map the file page and one copy. Upstream PR 63871 read package heaps into anonymous huge pages instead; the new image
format (upstream PR 64840, 2026-12-11) removed that path. Estimate from micro-timings on this VM: 2.0 us per page, 78 ms for the
"ode" environment and 92 ms for "makie".
CHANGE (C only, src/staticdata.c: jl_image_read_ji / jl_image_mmap_at near 3925-3981, pkgimage_range_alloc near 137-177): prototype
and compare at least two of: (a) read() the pointer-containing part of a package image heap into anonymous memory (with and
without MADV_HUGEPAGE; transparent huge pages are in "madvise" mode on this VM) and keep the pointer-free part mapped;
(b) keep the mapping and pre-fault it with madvise(MADV_POPULATE_WRITE) (Linux 5.14+) in one call before relocation;
(c) for the system image: populate in one call the range that startup writes (the native CodeInstances at the front of the heap),
and do not read the "slides" bitmap when the image lands at its preferred base. Keep a fallback for kernels without these calls.
Report the memory effect (private dirty against shared file pages matters when several julia processes run, e.g. precompile workers).
Build the variant WITH /opt/jl/patches/membarrier-early.diff and compare against the variant "mb" (/opt/jl/wt/mb, pc /opt/jl/pc/base).
MEASURE: load.plots, load.data (caches exist) and two large ones, load.ode and load.makie: these need the caches of the base build
first (\`LAT_VARIANTS=... python3 bench.py prime --variants mb --filter '^load\\.(ode|makie)$'\`, about 5 and 4 minutes of locked
time; start it early in the background); stdlib.Pkg, stdlib.REPL, repl.prompt; startup.e0 with 40 reps; minor faults (the result
rows have minflt) and system time; cold page cache: load.plots.cold, load.data.cold.
TESTS: loading, cmdlineargs, precompile (long; run it last), and a session that loads Plots and saves a plot to a file.
Your names: variant and worktree "imgfaults" (worktree /opt/jl/wt/src-imgfaults exists), patches /opt/jl/patches/imgfaults-<what>.diff.` },

  { name: 'replgaps', kind: 'full', title: 'REPL precompile gaps and the input lag after a prompt blink',
    brief: `IDEA: close the precompile gaps of the interactive REPL so that the first prompt, first evaluation, first matrix display,
first error and first help query compile (almost) nothing; and remove a 0.2 s input lag after a prompt "blink".
READ FIRST: landscape_startup.md sections 1.6, 3.1, 3.5 and idea 2 (4 and 12 for context). Benchmarks: the repl.* family in
/home/user/julia/contrib/jlprof/latency/suite.py (prompt, eval, matrix, error, methoderror, undefvar, help, tab, pkg, shell, print,
time, define_call, using, history, eval.afterbeep, ...). What each REPL benchmark compiles on the nightly: /opt/jl/trace/nt/repl.*.trace
if the baseline has produced them; otherwise \`bench.py run OUT --variants base --filter '^repl\\.' --reps 1 --trace DIR\`.
KNOWN (measured): four methods are JIT-compiled before the first prompt (3.4-18 ms); the first ?sin compiles about 75 ms, the first
Float64 matrix display about 130 ms, the first DomainError (sqrt(-1)) about 190 ms. The REPL precompile workload is a scripted
session on a fake terminal (stdlib/REPL/src/precompile.jl:73-98); system image precompile statements are in
contrib/generate_precompile.jl:23-108. Each addition makes the REPL image bigger and loading costs about 3.2 ms per MB of .ji, so
check repl.prompt after each group of additions.
ALSO KNOWN: after a "beep" (backspace or ^U on an empty line, a failed completion) the prompt blinks for 0.2 s and the next key waits
up to 0.25 s for the blink to end (measured: repl.eval.afterbeep 0.372 s against repl.eval 0.155 s). Code: stdlib/REPL/src/LineEdit.jl,
functions beep and cancel_beep (blink 0.2 s; cancel_beep polls with sleep(.05)); refresh_multi_line calls cancel_beep.
CHANGE 1 (/opt/jl/patches/replgaps-precompile.diff): extend the REPL workload and/or generate_precompile.jl so that the steps of the
repl.* benchmarks compile nothing or much less. Verify with --trace-compile-timing on the variant, and list what still compiles and why.
CHANGE 2 (/opt/jl/patches/replgaps-beep.diff): make the blink wait interruptible, so that a key pressed during the blink is handled
at once (for example a Timer or Condition that cancel_beep wakes, instead of sleep plus polling). Keep the visible blink.
Both go into ONE --full variant "replgaps" with its own cache directory ("pc": "/opt/jl/pc/replgaps"); worktree /opt/jl/wt/src-replgaps exists.
A full build takes 12-15 minutes of locked time: think before each rebuild, and batch your changes.
MEASURE: all repl.* benchmarks base vs variant (5+ reps), sizes of the REPL image files (usr/share/julia/compiled/v1.15/REPL/),
stdlib.REPL, startup.e0 (guard).
TESTS: the REPL and InteractiveUtils stdlib tests.` },

  { name: 'printbuf', kind: 'full', title: 'Compile printing once instead of once per IO type',
    brief: `IDEA: make printing compile once instead of once per IO type: inside the expensive show methods render through ONE
buffer-backed IO type (as showerror(::IO, ::MethodError) does since upstream PR 64604, base/errorshow.jl:260-272), and put native
code for that family into the system image.
READ FIRST: landscape_ttfx.md sections 2.1, 2.4, 2.5 and 5.4. Scripts: ${U}/ttfx_work/io_spec.jl, t1.jl, classify*.jl.
Harness: ttfx.base_print (workloads/base_print.jl), repl.matrix, repl.print, repl.eval.
KNOWN (measured): the same three print calls cost 351-359 ms of compile time to an IOStream (file), 524 ms to an IOBuffer, 423 ms to
IOContext{IOBuffer} and 1032 ms to a pipe (PipeEndpoint), object cache off. Scripts, CI jobs and agents usually have a file or a pipe
as stdout. The harness's ttfx.base_print first call takes 3.17 s with the object cache off and 1.0 s warm.
FIRST measure where the per-IO-type compile time goes for workloads/base_print.jl on the base build (--trace-compile-timing with
stdout as a file, as a pipe and with an IOBuffer), so that you change the few functions that matter.
CHANGE (Julia: base/arrayshow.jl, base/show.jl, maybe base/strings/io.jl; plus contrib/generate_precompile.jl): route the entry
points that dominate (text/plain show of arrays: base/arrayshow.jl:373, show_vector:542, _print_matrix:176; type printing
_show_type base/show.jl:1119, make_typealias:726; print/println of several values; @show; Dict, Set, Tuple, NamedTuple display)
through a single concrete IO type (for example IOContext{IOBuffer} carrying the caller's context properties, then one write) unless
the io is already buffer-backed, and make sure native code for that family with common element types is in the system image.
Requirements: IOContext properties (:limit, :compact, :color, :displaysize, :typeinfo, :module, ...) must reach the inner printing
unchanged; output must be byte-identical; very large output must not be held in memory whole (cut over to direct printing or write
in chunks above a size); errors thrown while printing must not lose the output already produced if that is observable today.
A --full variant "printbuf" with its own cache directory ("pc": "/opt/jl/pc/printbuf"); worktree /opt/jl/wt/src-printbuf exists;
patch /opt/jl/patches/printbuf.diff. A full build takes 12-15 minutes of locked time: batch your changes.
MEASURE: ttfx.base_print@off and @warm, ttfx.base_script@off, ttfx.base_structs@off, repl.matrix, repl.print, repl.eval,
repl.error; io_spec.jl per sink; guards: run time of printing a large Float64 matrix to a file and of a tight loop of
println(io, x) for small x (throughput must not regress), system image size (usr/lib/julia/sys.so and sys.so.ji), startup.e0.
TESTS: show, strings/io, errorshow, ranges, dict, and the REPL stdlib.` },

  { name: 'initcosts', kind: 'C', title: 'Small fixed costs of every process start',
    brief: `IDEA: remove small fixed costs from every process start.
READ FIRST: landscape_startup.md sections 1 and 2 (all of both), ideas 6, 7, 9, 11 and "Considered and dropped". Work files in
${U}/startup_work/ (perf scripts, phases_e0.py, strace_e0.txt, relocs.py, ji_parse.py).
KNOWN: with the membarrier fix, \`julia --startup-file=no -e 0\` takes about 21-22 ms here (median). Candidates named by the research,
each estimated at 0.2-0.8 ms: CPU feature detection (tp::compute_features_on_current_core: does it run more than once?), std::sort
of the clone table on every start (src/processor.cpp:198-203), jl_init_serializer and jl_init_common_symbols (src/init.c:608-620),
jl_init_box_caches and other permanent allocations, repeated file probing in the loader (cli/loader_lib.c: /etc/ld.so.cache opened
7 times, libstdc++ probed 4 times after 6 failed candidates, three readlink walks of the same path), export_jl_sysimg_globals
(src/staticdata.c:4417), the first 32 KB of the .ji read three times, the 2 MB metadata read of which 77% is a slides bitmap that
is unused at the preferred base, edition_for_active_project (base/loading.jl:1092; Julia side, needs a full build: leave it unless
all else is done), and 117,109 ELF relocations in sys.so because fvar_ptrs/clone_ptrs are absolute pointers
(src/processor.h:60-164; changes the image writer, larger: assess it, prototype only if time allows).
Another agent ("imgfaults") handles page-fault batching and the slides bitmap in src/staticdata.c: leave those two to it.
TASK: profile first (jlprof over 200+ starts of the variant "mb", and system call timing with strace -f -T) and rank the fixed costs by
measured time; then fix as many as are clean, C/C++ only, one logical change per patch file (/opt/jl/patches/initcosts-<what>.diff),
all built into one variant "initcosts" on top of /opt/jl/patches/membarrier-early.diff; worktree /opt/jl/wt/src-initcosts exists.
MEASURE against "mb" (/opt/jl/wt/mb/usr/bin/julia, pc /opt/jl/pc/base): startup.e0, startup.hello, startup.version, startup.E,
startup.script with 40+ reps, plus 200 interleaved starts through abrun (-n 200) for the total; user and system CPU separately,
minor faults; attribute the gain to the individual patches as far as you can.
TESTS: cmdlineargs, loading, threads, and \`/opt/jl/bin/excl make -C /opt/jl/wt/initcosts/test embedding\`.` },

  { name: 'lazycodegen', kind: 'C', title: 'Load libjulia-codegen and libLLVM on first use',
    brief: `IDEA: do not load and initialize libjulia-codegen and libLLVM (132 MB) in processes that never compile; load them on first use.
READ FIRST: landscape_startup.md sections 1.1, 1.2, 2.2-2.4 and idea 3. Code: cli/loader_lib.c (dep_libs near line 24, the eager
dlopen near 413-418, the dlsym of every exported function into trampoline slots near 444-463), cli/trampolines/,
src/jl_exported_funcs.inc (JL_CODEGEN_EXPORTED_FUNCS), src/codegen-stubs.c (the *_fallback versions used when
JULIA_LOAD_CODEGEN_LIB=0, from upstream PR 62555), src/init.c (jl_init_codegen in _finish_jl_init_ near 604, jl_teardown_codegen in
jl_atexit_hook), src/staticdata.c near 2558 (jl_register_fptrs at image load), src/debuginfo.cpp and src/stackwalk.c (lookups that
may run in signal handlers).
KNOWN (measured with the existing switch): with the membarrier fix, -e 0 takes 30.9 ms mean with the libraries and 20.8 ms with
JULIA_LOAD_CODEGEN_LIB=0 (40 runs each, on a loaded machine); 691 of 3,902 startup page faults are on these two libraries.
TASK: design and prototype lazy loading on x86-64 Linux. One workable shape: the loader fills the trampoline slots with (a) the
fallback for cheap queries that must not trigger a load and (b) one common resolver for functions that need real codegen; the
resolver loads the library, runs the deferred jl_init_codegen, replays the queued jl_register_fptrs records, patches all slots and
re-dispatches the original call (a trampoline can pass its slot address in a scratch register). Deal with: thread safety of the
first load; calls from signal handlers and from code that holds runtime locks (never dlopen there: classify those entry points as
fallbacks, or load before entering); what jl_init_codegen needs to be initialized before it runs; teardown at exit when the
library was never loaded; everything at startup that triggers the load by accident - list every trigger you observe for
\`-e 0\`, \`-e 'println(1)'\`, a REPL prompt and \`using Dates\` (the REPL banner calls objcache_notice, base/client.jl near 669);
processes that write images (load eagerly there); macOS and Windows trampolines (design only).
This is a large change: time-box it. If a complete prototype is out of reach, deliver the furthest working subset (for example lazy
loading only when a new environment variable is set), the list of blockers with file:line, and measurements of what works.
Build on top of /opt/jl/patches/membarrier-early.diff and compare against the variant "mb" (/opt/jl/wt/mb, pc /opt/jl/pc/base).
Variant and worktree "lazycodegen" (worktree /opt/jl/wt/src-lazycodegen exists), patch /opt/jl/patches/lazycodegen.diff.
MEASURE: startup.e0, startup.hello, startup.E, startup.script, stdlib.Dates, stdlib.Pkg, repl.prompt (40+ reps for the startup
ones), peak RSS; guards: jit.jit_many_small and ttfx.base_structs@off must not get slower (the load only moves); the first backtrace.
TESTS: cmdlineargs, backtrace, stacktraces, threads, \`/opt/jl/bin/excl make -C /opt/jl/wt/lazycodegen/test embedding\`, and one
precompile of a small environment with private pc directories.` },

  { name: 'bounds', kind: 'measure', title: 'Upper bounds from compiler options on stock nightly (no code change)',
    brief: `TASK: measure upper bounds that decide whether several ideas are worth a patch. No code changes: use the official nightly
/opt/jl/nt/bin/julia with variant flags, and PRIVATE cache directories under /opt/jl/pc/bounds/ (never /opt/jl/pc/nt or /opt/jl/pc/base).
Remove /opt/jl/pc/bounds when you are done (after your report is written).
READ FIRST: landscape_llvm.md section 7 and ideas 3, 4, 6, 7, 8; landscape_ttfx.md sections 2.1-2.3, 5.2, 5.6;
landscape_precompile.md sections 2, 5.6 and 7.
MEASURE, in this order (the machine is the constraint: about 45 minutes of locked time in total):
 1. Session JIT level: ttfx.base_print, base_structs, base_script, base_test, base_numeric, base_error (all @off),
    jit.jit_many_small and jit.jit_huge_fn, for variants with flags -O0, -O1, default (-O2), -O3, and --compile=min where the
    workload finishes in reasonable time; 3 reps. Report first-call and second-call sections separately: the second call and the
    run sections of jit.* show what the lower level costs at run time. Stdlib caches are rebuilt for another -O level (the cache
    flags must match): the harness does that into the private pc directory on first use; say how long it took.
 2. Package images at a lower level: precompile.plots@par, precompile.data@par, precompile.dev@par with flags default, -O1 and
    -O0 (three variants, private pc directories, 1 round each, a second round if time allows), then ttfx.plots@off, ttfx.data@off,
    load.plots, load.data on those caches (3 reps). Per-package build times are in the field "packages" of the result rows.
    This bounds "honour @optlevel in package images" and "lower level for cold code": report CPU-s and wall of the build, and
    what the first call and the second call of the workload cost with images built at the lower level.
 3. Debug info bound: precompile.plots@par and precompile.data@par with -g0, and ttfx.base_print@off with -g0.
 4. Loop strength reduction knob: check that \`JULIA_LLVM_ARGS=-lsr-complexity-limit=1024 /opt/jl/nt/bin/julia -e 0\` is accepted;
    then precompile of the environment that contains an LSR-heavy package (the earlier session saw LSR dominate LHLFactorization;
    grep /opt/jl/envs/*/Manifest.toml for it, else use precompile.data@par) with limits 65535 (default), 4096 and 1024 through a
    variant "env" entry.
Work directory ${S}/proto/bounds; write your variants file there. Deliver report.md with one table per item (median, n, and
whether single run), and say which ideas each bound supports or kills. No patch.` },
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
1. Numbers: compare every claimed number with the raw result files in the work directory. ${paper ? 'This task is measurement only: check the method (interleaving, private caches, enough repetitions, what was really compared) and spot-check ONE number by re-running it.' : 'Re-run the headline comparison yourself (interleaved, enough repetitions) and ONE guard the author did not run.'}
2. ${paper ? 'Conclusions: does each bound really support or kill the idea it is used for? Name confounders (for example other flags changing with -O, cache state, stdlib caches rebuilt).' : 'Correctness: read the diff line by line. Look for behaviour changes, races, missed cases (--compile=min/all, precompile workers, image generation, other platforms and architectures, sanitizer builds), leaks, and style that maintainers would reject. Run one or two test sets the author skipped that could plausibly fail.'}
3. Landability: would Julia maintainers merge this? Is there upstream work in flight that the author missed (see the "in flight" sections of the landscape reports)? What is the smallest version that could land?
You may fix SMALL defects yourself in the author's worktree and variant (then regenerate the patch file and say exactly what you changed). Do not redesign.
Write your review to ${S}/proto/${t.name}/review.md and return the structured verdict. Default to "unverified" when you could not check something.`,
      { label: `review:${t.name}`, phase: 'Review', schema: REVIEW_SCHEMA })
      .then(v => ({ name: t.name, proto: r, review: v }), e => ({ name: t.name, proto: r, review: null, review_error: String(e && e.message || e) }))
  }
)
return results