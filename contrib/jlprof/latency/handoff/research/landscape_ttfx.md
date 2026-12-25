# Landscape: time to first execution and JIT latency in a session

Lens: what still compiles on first call in a running session, what that costs, what upstream
changed since 2025-06, what is in flight, and what could be done.

Source tree read: `/opt/jl/src` (JuliaLang/julia master, HEAD `fde6b21ac`, 1.15.0-DEV.1444, LLVM 23).
Binary used for the small measurements: `/opt/jl/nt/bin/julia` (same commit).
All file:line references are to that tree.

## 0. Provenance and limits of the numbers in this report

- **Measured by me (this session)**: sections marked "measured here". Machine: the 4-core shared Linux
  VM, while a Julia source build and the baseline precompile were running (load average 2-3).
  Every figure is a **single run** unless a range is given (a range means 2-3 runs). Timings on this
  machine can be 1.5-2x inflated by the background load; ratios between configurations are more
  trustworthy than absolute values. Scripts and raw outputs are in
  `/tmp/claude-0/s/846713419066/scratchpad/understand/ttfx_work/`.
  All runs used `JULIA_OBJCACHE=0` or a private `JULIA_OBJCACHE_PATH` inside that directory, so the
  shared object caches in `/root/.julia` and `/opt/jl/depot` were not written by them (one exception:
  the very first `println(VERSION)` one-liner ran with default settings).
- **No profiler**: `perf` is unusable here (no linux-tools for kernel 6.18.44-fc, no hardware PMU). The
  inference / IR generation / link split of the "rest" bucket below was not measured by me; where I give
  one it is quoted from someone else and attributed.
- **From memory notes** (read-only; `project_precompile_speed_findings.md`,
  `project_compiler_profiling_goals.md`, `feedback_patches_as_fork_prs.md`): the earlier session's
  precompile split (LLVM image codegen 52-54%, inference 14-15%, JIT for the workload 11-12%), the list of
  things ruled out, fork PR 11 numbers (JIT CPU -7%, calls 17-32% faster), "the object cache pays for its
  hashing", "70-88% of JIT code in precompile belongs to functions called at most 10 times, but only
  15-28% could run in today's interpreter (no loops, no C calls)", and the user's rule that patches go to
  the fork as PRs. Nothing in memory tried to direct work outside the task.
- **From fork PR bodies** (`gh api repos/zentrik/julia/pulls`): PR 1 (TPDE) and PR 11 (small code model)
  numbers, measured by the earlier session.
- **From upstream PRs/issues** (web, URLs given): numbers are the authors' own, not verified.
- Package workloads were **not** measured: the baseline (`/opt/jl/run_baseline.sh`) was still in its
  precompile step, `/opt/jl/trace` and `/opt/jl/prof` were empty, and I was not allowed to precompile.
  Everything measured here is Base/stdlib only.

## 1. How a first call is compiled on current nightly

### 1.1 The path

1. Dispatch miss for a signature with no native code:
   `jl_compile_method_very_internal` (`src/gf.c:4413-4625`).
   - fast path if any CodeInstance has `invoke` (`jl_method_compiled`, gf.c:4419);
   - `--compile=off/min` or module setting: use unspecialized code or
     `jl_fptr_interpret_call` when `!jl_code_requires_compiler` (gf.c:4453-4507);
   - **inference is skipped for top-level thunks and macros** (gf.c:4530-4534:
     `should_skip_inference = !jl_is_method(mi->def.method) || jl_method_is_macro(mi->def.method)`);
   - otherwise `jl_type_infer(mi, world, SOURCE_MODE_ABI)` (gf.c:4534, body 461-567), then
     `jl_compile_codeinst` (gf.c:4557) and `record_precompile_statement` (gf.c:4565; this is what
     `--trace-compile` prints, and it is only reached on this inferred path);
   - fallback (gf.c:4569-4621): `jl_generate_fptr_for_unspecialized` compiles the **uninferred** method
     source through the normal LLVM pipeline (`src/jitlayers.cpp:593-650`); the interpreter is only the
     last resort if codegen fails (jitlayers.cpp:641-642).
2. Inference entry in Julia: `typeinf_ext_toplevel(interp, mi, source_mode)`
   (`Compiler/src/typeinfer.jl:2635-2640`) = `typeinf_ext` (2025-2085) + `add_codeinsts_to_jit!`
   (2521-2604).
   - `add_codeinsts_to_jit!` walks `:invoke` callees (`collectinvokes!`, 2398-2490). Callees whose
     call site is not "likely to run" (`stmts_likely_to_run`, 2313-2372) are **deferred**: left out of
     the batch and reached through a self-patching trampoline. Deferral is on in normal sessions and
     in package-image generation (`defer = iszero(jl_generating_output()) || JLOptions().incremental != 0`,
     2534).
   - A callee that has no retained source is re-inferred (`typeinf_ext(...)`, 2552);
     `keep_deferred_sources!` (2613-2633) keeps compressed source for deferred callees.
3. LLVM IR for the batch: `jl_emit_codeinsts_to_jit_impl` (`src/jitlayers.cpp:519-577`): a fresh
   `LLVMContext` and `Module` per batch (527-530), `jl_emit_codeinst` per CodeInstance
   (`emit_function`, `src/codegen.cpp:9513`), always-inline bodies, deferred trampolines
   (477-517), then `JuliaOJIT::addOutput` (2301-2313). Every specsig function also gets an `optnone`
   invoke wrapper (`gen_invoke_wrapper`, codegen.cpp:9160-9234, called at 9806).
4. Materialization on first lookup: `JLMaterializationUnit::materialize` (jitlayers.cpp:1127-1194):
   - `selectOptLevel` (694-719): one level per module = min of `jl_options.opt_level` and each function's
     `julia-optimization-level` attribute (set from the module's `@optlevel`, codegen.cpp:9862-9866),
     clamped by `--min-optlevel`; **forced to 0 while generating output** (precompile workers run their
     workload at -O0). The level, CPU and features are module flags and so part of the cache key.
   - `JIT.OCache.get(module, Compile)` (1154): the persistent object cache. Key = SHA1 of the
     bitcode-writer hash of the unoptimized module plus LLVM version, codegen source hash, GC ABI and TLS
     offset (`hashModule`, `src/objcache.cpp:371-392`). On a miss: `optimizeModule` (2930-2941, the
     pipeline of `src/pipeline.cpp:684-704`) and `compileModule` (2943-2957; FastISel on x86 below -O2,
     GlobalISel on AArch64 at -O0/-O1, `fixupTM` 2031-2049; the emission pass manager is built once per
     target machine, 1702-1726).
   - `jitlink::createLinkGraphFromObject` (1165), `publishCIs` (1188, 2399-2448), `linkOutput`
     (1191, 2705-2821: renames CI symbols, binds call targets and globals by name), JITLink emit with the
     EH-frame, debug-info and memory-usage plugins. The debug-info plugin copies and re-parses every
     object (834-850, the code comment calls the re-parse wasteful) and
     `JITDebugInfoRegistry::registerJITObject` (`src/debuginfo.cpp:291-478`) zstd-compresses it at
     level 3 and computes symbol sizes.
5. x86-64 still uses `CodeModel::Large` + static relocation (jitlayers.cpp:1485-1492); AArch64 uses small
   (1494). The x86-64 deferred stub is `movabsq $got, %r11; jmpq *(%r11)` for that reason (1232-1233).
6. Materialization tasks run cooperatively on the thread that waits for the symbol
   (`src/julia-task-dispatcher.h:368-431`); there is no compile thread pool and one module per batch, so a
   batch is compiled on one core.

### 1.2 When the interpreter is used

- Top-level thunks (`jl_eval_thunk`, `src/toplevel.c:734-791`): compiled iff
  `has_ccall || ((forced_compile || (!has_defs && fast && has_loops)) && compile enabled)` (758-763);
  inferred only if `!has_defs` (772-774); otherwise interpreted (783).
  `has_defs` is set for `module`/`export`/`public`/nested `thunk`/`toplevel`/`error` expressions
  (`jl_is_toplevel_only_expr`, 488-498), for `copyast` (a quote, 394-398) and for calls to `_typebody`,
  `declare_const` and `define_method` (436).
- Methods: only under `--compile=min/no`, a module `@compiler_options compile=min`, or as fallback.
- The interpreter got per-statement dispatch caches in 2026-11 (`src/interpreter.c:1016-1049`,
  `interp_sites`), see section 3.
- There is no tiering: nothing is first interpreted or compiled at a low level and promoted later.
  `doc/src/devdocs/jit.md` says the invoke/specptr rules "allow the JIT to potentially reoptimize
  functions at higher optimization levels in the future".

### 1.3 What gets native code in an image (so does not compile in the session)

`enqueue_specialization!` (`Compiler/src/precompile.jl:309-340`): an instance gets native code if it was
marked `precompile`, uses the const ABI, already has `invoke`, or its inferred source is not inlineable.
Inferred-but-inlineable code that was never called dynamically is stored without native code.
External CodeInstances are kept only with a backedge to the worklist (`src/staticdata_utils.c:231-494`).
At load, `insert_backedges`/`scan_new_code!`/`verify_method` (`Compiler/src/reinfer.jl:123-161, 235-`)
validate edges; invalid code is not re-inferred at load but recompiled on first call (shown as
`# recompile` by `--trace-compile`).

### 1.4 Options

`-O`/`--min-optlevel`, `--compile={yes,no,all,min}` (`src/jloptions.c:814-822`), per-module
`Base.Experimental.@compiler_options` / `@optlevel` (`base/experimental.jl:158-212`,
`src/module.c:825-873`), `@force_compile` (experimental.jl:268), `--trace-compile`,
`--trace-compile-timing`, `--trace-dispatch`, `JULIA_OBJCACHE{,_PATH,_LOG,_CAPACITY}`
(objcache default capacity 512 MiB, `src/objcache.cpp:51`).

## 2. Where the time goes

### 2.1 Measured here: a Base-only script (`ttfx_work/t1.jl`)

`rand(1000)`, `sum(abs2, x)`, a `Dict`, `sort!`, one `println`, one `show(stdout, MIME"text/plain"(), ...)`,
stdout redirected to a file (so `stdout` is an `IOStream`).

| configuration | wall of the script body | compile time | LLVM optimize | LLVM emit | rest |
|---|---|---|---|---|---|
| -O2, cache off | 676 ms | 671 ms | 257 ms | 236 ms | 178 ms |
| -O1, cache off | 403 ms | 399 ms | 63 ms | 185 ms | 151 ms |
| -O0, cache off | 280 ms | 274 ms | 28 ms | 94 ms | 152 ms |

How measured: `Base.cumulative_compile_time_ns`, `jl_dump_llvm_opt` (optimizer time per module) and
`jl_dump_compiles` (optimize + emit per module) installed around `include("t1.jl")`
(`ttfx_work/t1_dump2.jl`). "rest" = compile time minus optimize minus emit = inference, LLVM IR
generation, key hashing, linking. One run per level. The dump hooks bypass the object cache
(jitlayers.cpp:1151).

Same script, private object cache, `--trace-compile-timing` sums (31 traced signatures):
cold 679.5 ms (33 misses, 210,040 bytes written, 472.9 ms of LLVM time summed, 10.5 ms of key
hashing + lookup), warm 155.7 and 173.3 ms (33 hits, 9.1 ms hashing + lookup), cache disabled 629.6 ms.
Whole-process wall: 0.73 s cold, 0.19-0.22 s warm, 0.68 s disabled.

Reading:
- Cold cache: LLVM optimize + emit is about 73% of first-call compile time at -O2 (38% optimize, 35%
  emit). -O0 removes 59% of it, -O1 41%.
- Warm cache: about 25% of the cold cost remains, and it is the "rest" bucket: the warm 156-173 ms equals
  the 150-180 ms "rest" above. Key hashing is about 6% of the warm cost.
- The JIT compiled 41 CodeInstances in 34 modules (28 modules hold a single CodeInstance), so for this
  script there is almost nothing to batch or to parallelize within a batch.
- 37 of those 41 CodeInstances had **no CodeInstance at all** in the sysimage; only 4 (14 of 424 ms of
  LLVM time) were "inferred but no native code" (`ttfx_work/classify.jl`, run with `--compile=min` in a
  fresh process so that the lookup itself compiles nothing).

### 2.2 Measured here: fixed cost of one compile (`ttfx_work/fixed.jl`, `fixed2.jl`, `batch.jl`)

300 distinct trivial methods `f_i(x::Int) = x + i`, each called once through dynamic dispatch:

| configuration | per function |
|---|---|
| -O2, cache off | 2.36 ms (optimize 0.66 ms median, optimize + emit 2.3 ms median) |
| -O1, cache off | 2.13 ms |
| -O0, cache off | 1.53 ms (optimize 0.21 ms, optimize + emit 0.97 ms) |
| -O2, warm object cache | 0.47-0.65 ms (key hashing + lookup: 0.113 ms median, 0.133 ms mean; object 3,496 bytes) |
| `--compile=min` (interpreted) | 0.019 ms |

A caller with k statically called `@noinline` trivial callees (one batch, one module; k up to 64, minimum
of 4 repetitions): optimize + emit grows by about 0.88 ms (-O0) and 1.47 ms (-O2) per extra CodeInstance,
of which the optimizer is only 0.06 ms (-O0) and 0.15 ms (-O2) and emission 0.83 ms and 1.32 ms; a module
with one CodeInstance costs 1.1 ms (-O0) / 1.9 ms (-O2) to emit.
So for small functions the cost is dominated by per-function overhead of LLVM's machine-code pipeline
(each CodeInstance is two LLVM functions: the specsig body and its invoke wrapper), not by optimization.
`-g0`/`-g1`/`-g2` made no consistent difference.

### 2.3 Measured here: uninferred code goes through the full -O2 pipeline

(a) **Macro expanders.** No macro expander I checked has native code in the sysimage or the Test image
(`@test`, `@testset`, `@__DIR__`, `@inbounds`, `@assert`, `@view`, `@views`, `@kwdef`, `@enum`, `@time`,
`@show`: 0 native CodeInstances, unspecialized instance without code; `ttfx_work/macro_ci.jl`). Each
process compiles every macro it expands, **without inference** (gf.c:4532) but at the session level.
`--trace-compile` does not show these compiles (gf.c:4564-4566 is only reached for inferred code).

First expansion of 19 common macros in a fresh process (`ttfx_work/macro_time.jl`):

| configuration | wall | compile time | steady state per expansion (200 more rounds) |
|---|---|---|---|
| -O2, cache off | 576-606 ms | 557-588 ms | 92-94 µs |
| -O2, cold private cache | 747 ms | 722 ms | 87 µs |
| -O2, warm private cache | 69-82 ms | 46-52 ms | 107-115 µs |
| -O0, cache off | 213-281 ms | 195-258 ms | 91-123 µs |
| `--compile=min` | 25.5 ms | 7.2 ms | 100 µs |

LLVM optimize + emit of the 20 expander bodies alone: 552 ms at -O2, 163 ms at -O0 (`jl_dump_compiles`).
Largest: `@enum` 195 ms, `@test` 85 ms, `@kwdef` 80 ms. Compiled expanders are not faster than
interpreted ones in steady state (92 vs 100 µs).
(`--compile=min` also interprets ordinary methods that lack native code, so 25.5 ms is the cost of
"interpret everything", not exactly of "interpret only the expanders".)

(b) **Top-level thunks with a loop.** A `@testset` holding `for k in 1:2` around 120 `@test` lines
(`ttfx_work/thunk.jl`), fresh process, cache off:

| configuration | time for the block |
|---|---|
| -O2 | 2654 ms |
| -O1 | 1891 ms |
| -O0 | 690 ms |
| `--compile=min` | 25 ms |

The thunk's module (3 functions, the first is `top-level scope`) has 29,524 LLVM instructions; the
optimizer alone took 954 ms on it. With 400 iterations instead of 2 the totals are 3332 ms (-O2), 1024 ms
(-O0), 346 ms (`--compile=min`), so the extra 398 iterations cost 0.84 ms each at -O0, 0.81 ms each
interpreted and 1.7 ms each in the -O2 run (differences of two single noisy runs): the compiled thunk is
not faster per iteration than the interpreter, because the work is in the called methods. Compiling this
thunk does not pay off at any iteration count measured.

Counter-example for the other direction (`ttfx_work/hotloop4.jl`): a `let` block with a 2x10^7-iteration
`s += sqrt(i) * 1.5` loop on typed locals runs at 3.7 ns/iteration compiled at -O2 and 17.6 ns at -O0.
Under `--compile=min` the same loop costs about 1300 ns/iteration (`ttfx_work/hotloop2.jl`, 200,000
iterations); that mode also interprets `sqrt(::Int)` and the other callees without native code, so it is
an upper bound for "interpret only the thunk".

Side observation (run time, outside this lens): the same loop written as `r = let ... end` (assigning a
new global) runs at 171 ns/iteration on nightly, 46x slower than without the assignment. Lowering puts
`Core.declare_global(Main, :r, true)` and `Expr(:latestworld)` ahead of the loop
(`ttfx_work/lower_chk2.jl`). I did not determine whether the block then runs in the interpreter or as
compiled code whose calls are all dynamic; 171 ns/iteration fits either. So today a 29k-instruction
run-once test loop is optimized at -O2 while a hot numeric loop assigned to a new global runs at
dynamic-dispatch speed.

### 2.4 Measured here: printing is compiled per IO type

`ttfx_work/io_spec.jl`: `show(io, MIME"text/plain"(), [0.5, 0.25, 0.125])`, one `println` of four
values, `print(io, typeof(x))`, in a fresh process:

| sink | compile time, cache off | warm private cache |
|---|---|---|
| `IOStream` (file) | 351-359 ms | 145-177 ms |
| `IOBuffer` | 524-528 ms | not measured |
| `IOContext{IOBuffer}` | 423 ms | not measured |
| `PipeEndpoint` (pipe) | 1032 ms (931 ms on a cold private cache) | 368 ms |
| `IOStream`, -O0 / -O1 | 245 ms / 300 ms | |
| `IOStream`, `--compile=min` | 38 ms wall, 9.7 ms compile | |

In `t1.jl`, 15 of the 31 traced signatures (375.5 of 629.6 ms) are printing methods specialized on
`IOStream` (`show(::IOStream, ::MIME"text/plain", ::Vector{Float64})` 101 ms,
`print(::IOStream, ::Vector{String})` 61 ms, `make_typealias(::Type, ::IOStream)` 52 ms,
`_show_type(::IOStream, ::Type)` 39 ms, ...). With stdout as a pipe the same script spent 1.45 s of user
time, with `_print_matrix(::IOContext{PipeEndpoint}, ...)` 349 ms and
`show(::PipeEndpoint, ::MIME"text/plain", ::Vector{Float64})` 195 ms.
The sysimage has native code for type printing on `IOBuffer` (`_show_type`, `make_typealias`,
`print(::IOBuffer, ::Vector{String})`) but not for `show(io, ::MIME"text/plain", ::Vector{Float64})` with
`io` an `IOBuffer`, `IOContext{IOBuffer}` or `IOContext{TTY}` (the three I checked; `ttfx_work/sigs.txt`,
`classify2.jl`), and loading REPL does not add it.
Scripts, CI jobs and agent-driven runs normally have a pipe or file as stdout.

### 2.5 Measured here: census of the sysimage (`ttfx_work/census.jl`)

28,454 methods, 85,712 MethodInstances, 81,331 CodeInstances: 35,345 with native code (11,828 of them
constant-return), **45,986 inferred only** (41,076 keep source). By module: Base 34,083, Core 3,155,
Base.Broadcast 1,441, Compiler 1,429. A first dynamic call of one of these skips inference but pays IR
generation and LLVM (or a cache lookup). In `t1.jl` this class was 3% of LLVM time (section 2.1).

### 2.6 Other people's measurements

- Warm object cache, DataFrames `test/data.jl` in a second process, nightly 1.15.0-DEV.1290: 8 s
  (25 s first process); main-thread profile of the 8 s: **inference and Julia optimizer 70%, GC 10%,
  linking 10%, LLVM IR generation 8%, running tests 2%**; 1,620 cache hits, no misses
  (https://github.com/JuliaLang/julia/issues/65791).
- The same file after adding one comment line to a source file: 13 s (228 misses); identical checkout in
  another folder: 20 s (519 misses); no cache: 26 s. Only debug info causes the misses
  (https://github.com/JuliaLang/julia/issues/65790).
- A large application needs about 650 MB of cache; with the 512 MiB default most entries are evicted and
  the second process again needs the full 2,000 s of compilation (issue 65791).
- TTFX CI scripts are about 95% compilation; caching the code they compile gives -81/-82% warm-run
  geomean (https://github.com/JuliaLang/julia/pull/65489, https://github.com/JuliaLang/julia/pull/65672).
- `--compile=min` is 2x faster than default for a tiny script and 30x slower for a log-parsing script
  (0.044 vs 0.090 s; 3.464 vs 0.111 s; PR 65489).
- Fork PR 1 (TPDE), Base-only smoke test, cache off, best of 7, LLVM vs TPDE: 1.66/1.30 s at -O0,
  2.58/1.42 s at -O1, 3.33/2.48 s at -O2; profile at -O0 with LLVM: inference 48%, back-end 30%, IR passes
  8%, IR generation 6%, linking 3% (sysimage built with `JULIA_PRECOMPILE=0`, which inflates inference).
- Fork PR 11 (small code model): FastISel fallbacks 1546 -> 455 on a small script; JIT CPU -7% in the
  299-package build; call to session-compiled function 1.480 -> 1.013 µs per 1000 iterations.
- Per-CodeInstance modules cost +2.5% instructions with the cache off and +6.4% warm, "mostly hashing each
  module's bitcode", and +39% JIT memory (https://github.com/JuliaLang/julia/pull/64958).
- An "inferred as inlined callee, no native code" case costs Metal.jl about 220 ms per session on
  1.12/1.13 (https://github.com/JuliaLang/julia/issues/58465).
- Orchestrator smoke data (single reps): `repl.eval` 0.14-0.155 s, `repl.error` 0.31-0.44 s,
  `ttfx.base_hello@off` 0.020 s.

## 3. What upstream changed since 2025-06 (local `git log`)

JIT architecture
- `ec97bd9c` (#60576, 2026-01-12) JITLink on every platform.
- `e46125f5` (#60031, 2026-02-24) local names linking: IR depends only on the source IR; linking edits the
  JITLink graph. Precondition for caching objects by bitcode hash.
- `248531f9` (#61165), `a8216e09` (#61211) follow-ups (races, fewer `tojlinvoke` trampolines).
- `c24fc18d` (#61255, 2026-04-28) emit several CodeInstances atomically; `jl_typeinf_lock` removed.
- `6aa38364` (#61527, 2026-07-07) the persistent object cache (LMDB). Follow-ups: `7d5731d6` (#62679)
  generic key/value API, `1c98883b` (#62619) bypass under `jl_dump_llvm_opt`, `8f6d7065` (#63188)
  stable names for ccall/cfunction/llvmcall/opaque closures (hit rate), `08011970` (#63651)
  `prune_objcache`, `1a28e460` (#64812) cache off while building stdlibs, `749010e4` (#65872) checksum
  mismatch recompiles, several robustness fixes.
- `13b73ed0` (#59486) no second parse of the object after compile.
- `78b1728c` (#64983, 2026-11-17) build the emission pass pipeline once per target machine ("building one
  costs about as much as compiling a small module"); PR 64958 reports -12% cold TTFX geomean for it on
  aarch64 macOS.
- `4e0e2d30`, `db12bc91`, `db654998` (2026-11-17/20, no PR number in the subject) lazy compilation of
  callees that might not run, self-patching GOT trampolines (an IR trampoline cost 9.5 ns vs 3.7 ns for the
  asm jump in the commit's microbenchmark), kept source for deferred callees.
- `12860f4e` (#60915, 2026-11-24) code-model-aware JIT memory manager: code and data within relocation
  range. Issue 64971 names this as the prerequisite for leaving the large code model.
- `5dee674d` (#61758) GlobalISel on AArch64 at -O0/-O1.
- `b30da1ec` (#64825, 2026-11-13) JIT code carries only line tables in release builds; backtraces rebuild
  inlined frames from the CodeInstance and the statement index stored in the DWARF column.
- `92140790` (#63476) shared DISubprograms (-20% `.debug_info` in the sysimage), `3529a680` (#64990) zstd
  level 3 instead of 5 for retained JIT objects.

Optimization pipeline
- `b34c6ae5`, `1240b155` (2026-10-12) trimmed passes: LLVM pass time -12% and a further -11% at -O2 on the
  sysimage corpus; `91064260` unroll before IRCE; `d640e14c` (#65388) InstSimplify instead of InstCombine
  after loop passes at -O0 (a 56 s compile becomes 0.17 s); `8808706c` (#60777) LLVM time-trace support.
- `66d09114` (#61957, 2026-06-26) package images respect the requested level (they were forced to -O3).

Interpreter
- `cf0c2259`, `48286bdd` (#64858), `a0b24a78` (#64954), `ebeae3db` (#65167), 2026-11: per-statement
  dispatch caches, inline globals, cheaper phi handling: interpreted workloads 1.4-2.7x faster.

Inference, precompile policy, loading
- `76a2a8fd` (#61997) specialization decided after inference; `8349aeda` (#59436), `1878a15b` (#59361)
  precompile policy in Julia; `f90c7149` (#61920) keep inferred IR across the image irgen boundary;
  `f00b76d9` (#63073) bootstrapping more than 2x faster; `2dfeb791` (#63795) the precompile worker's Base
  code is in the sysimage again.
- `85abe47a` (#63668), `8326cc13` (#64014), `d8b56410` (#64943, -1-3% load time), `7c914524` (#65011,
  2-10% of load instructions), `e584da7e` (#64840, new image format, startup) for loading.
- `0d22f19d` (#61714), `df8b6ac5` (#63736), `9f398be9` (#64004, REPL response for a fresh definition
  117 -> 11.3 ms on a VisionFive 2), `63464245` (#64604, MethodError printed through an `IOBuffer` "so that
  the printer is compiled for one concrete IO type"), `eda80bcd` (#61851) for invalidation and latency of
  Base/REPL code.
- `81093121` (#63243) documents the TTFX CI jobs (Buildkite "TTFX" group running
  tecosaur/Julia-TTFX-Snippets; data behind https://perf.julialang.org/ttfx).

## 4. In flight or proposed upstream (not on master as of `fde6b21ac`)

| item | state | what | reported effect |
|---|---|---|---|
| [#65829](https://github.com/JuliaLang/julia/pull/65829) | draft, DO NOT MERGE | inferred code saved per session into the objcache database, grouped by package, loaded with the packages; records point at the cached object so linking needs no IR | TTFX job, 41 tasks, geomean: warm run -73%, warm load+run -36%, cold unchanged, startup +0.4 ms |
| [#66035](https://github.com/JuliaLang/julia/issues/66035) | tracking issue | plan to land that piecewise: #66021 waiting objcache write, #66064 large values, #66053 no `jitlock` during unspecialized compile, #65720 pause infrastructure, #66054 too-many-methods edges, #66065 load time in `@time`, "link cached native code without regenerating its LLVM IR" | whole process, warm, median of 6: Base script 99 -> 58 ms, Flux 1759 -> 1221, HiddenMarkovModels 788 -> 287, Ferrite 2008 -> 678 |
| [#65489](https://github.com/JuliaLang/julia/pull/65489), [#65672](https://github.com/JuliaLang/julia/pull/65672) | closed in favour of #65829 | per-script package image built at exit | warm run -81/-82% geomean |
| [#64958](https://github.com/JuliaLang/julia/pull/64958) | open | one LLVM module per CodeInstance, so a cache hit does not depend on what was compiled together | +2.5% instructions cold, +6.4% warm, JIT memory +39% |
| [#64959](https://github.com/JuliaLang/julia/pull/64959), [#64960](https://github.com/JuliaLang/julia/pull/64960) | drafts | "tiered execution": interpret a method until it has run 20,000 statements, then compile the same code as today; hot loops get a compiled continuation (opaque closure); background compile thread | no numbers |
| [#61888](https://github.com/JuliaLang/julia/pull/61888) | draft | earlier interpreter-first tiering with OSR; the -O0 middle tier was dropped | no usable numbers; "reducing the opt level of package precompilation doesn't get us back to 1.10-1.11" |
| [#65532](https://github.com/JuliaLang/julia/pull/65532) | open | attach native code built by a later image to CodeInstances of earlier images (fixes #58465) | none given; 297 sysimage CodeInstances not covered |
| [#64480](https://github.com/JuliaLang/julia/pull/64480) | draft | object cache for package-image codegen | rebuild CPU -43..-55%; an inference-result lookup per function made rebuilds 4x slower (1 ms lookup vs 30 µs inference) |
| [#65790](https://github.com/JuliaLang/julia/issues/65790) | open issue | cache misses when a line moves or the checkout path changes | 8 s -> 13 s / 20 s |
| [#64971](https://github.com/JuliaLang/julia/issues/64971) | open issue | large/static JIT code is slower than sysimage code; proposes small/PIC | fresh/sysimage time ratio 1.14 -> 1.04 |
| [#65819](https://github.com/JuliaLang/julia/pull/65819) | draft | PGO for JIT code keyed by the cache hash | 1.5x on one interpreter benchmark; notes that 10,545 modules had only 9,026 distinct hashes |
| [#64732](https://github.com/JuliaLang/julia/pull/64732), [#62658](https://github.com/JuliaLang/julia/pull/62658), [#64998](https://github.com/JuliaLang/julia/pull/64998), [#64635](https://github.com/JuliaLang/julia/pull/64635) | open | outline cold error paths; fewer recorded edges (-26% invalidations); small precompile wins; subtype memo | TTFX scores 0.995, 1.007, 0.989, 0.982 (from [#64213](https://github.com/JuliaLang/julia/pull/64213)) |

Positions of core developers, as far as visible:
- On #65829 (Dec 2026) Jameson Nash wrote that it is "a slop-implementation of where we've been headed
  with caching"; on issue 65735 he wrote "We're working on adding some AOT caches". So a cross-session
  code cache is the upstream direction, but the prototype will not be merged as is.
- Tiering is contested. Valentin Churavy: "After my experience with Java I am personally not a fan of
  tiered compilation", wants compile-on-demand and evidence for loop continuations; Stefan Karpinski:
  "counters decide when something gets compiled, never what gets compiled", and an -O0 middle tier "brings
  back the Java problem"; another commenter wants it opt-in.
- On the small code model, the author of the JIT memory manager wrote "I've long suspected we take a
  performance hit from using the large code model on x86".
- Community: TPDE discussed on Discourse only
  (https://discourse.julialang.org/t/tpde-a-fast-adaptable-compiler-back-end-framework/129576); Joovy, a
  third-party interpret/low-tier-first layer
  (https://discourse.julialang.org/t/joovy-faster-compilation/137945); the 2026-10 newsletter claims 1.14
  will have load, precompile and hot-cache script times 30-50% below 1.10
  (https://discourse.julialang.org/t/-/141631).

I found no upstream PR or issue for: interpreting macro expanders, a lower level for uninferred code or
big top-level thunks, compressing object-cache entries, or printing through a buffer in general (only the
MethodError case, #64604). "Not found" is from two web searches and the local history, not an exhaustive
search of the tracker.

## 5. Candidate ideas

Ordered by my judgement of size times chance of landing. Every "estimate" is an estimate, not a
measurement; the basis is stated.

### 5.1 Cross-session cache of inferred code (upstream #65829 / #66035)

- Change: adopt the upstream direction rather than build a competing one; benchmark the prototype branch
  on our suite, and pick up independent pieces from the tracking issue (for example "link cached native
  code without regenerating its LLVM IR", which touches `JLMaterializationUnit::materialize` and
  `jl_emit_codeinsts_to_jit_impl`).
- Mechanism: with a warm object cache the remaining first-call cost is inference (70% in issue 65791's
  profile) plus IR generation, hashing and linking; saved inferred code removes the first, a record that
  points at the cached object removes the next two.
- Benchmark: `ttfx.*@warm` and whole-process wall of scripts in a second process; `@time` compile share.
- Size: upstream reports -73% warm-run geomean. For the Base-only script here, warm compile is 156-173 ms
  of a 190-220 ms process, so an estimate of 40-60% of warm process time for small scripts.
- Difficulty: large. Landing: upstream wants it but not this prototype; pieces are being reviewed.

### 5.2 `optnone` for code emitted from uninferred source, and for large top-level thunks

- Change: in `emit_function` (`src/codegen.cpp` near 9862) add `OptimizeNone` + `NoInline` when the source
  is uninferred (`jl_is_long(src->ssavaluetypes)`, the test codegen already uses at 9648), and for a
  top-level thunk above a statement-count threshold. Invoke wrappers already use these attributes
  (codegen.cpp:9168) and the pass manager already installs the optnone instrumentation
  (`src/pipeline.cpp:930, 1038`).
- Mechanism: uninferred code is all dynamic calls on boxed values, so -O2 buys nothing. `optnone` makes
  the optimizer skip the function and, in LLVM's instruction selector, drops that function to the -O0 path
  while the rest of the module keeps its level (unlike `selectOptLevel`, which is per module). Not built
  or measured: the numbers below come from whole-process `-O0` runs, which are the closest available
  stand-in.
- Evidence: macro bodies 552 ms -> 163 ms of LLVM time going from -O2 to -O0, same steady-state speed;
  the test-loop thunk 2654 ms -> 690 ms; thunks with definitions or a `ccall` are compiled uninferred
  (toplevel.c:770-774).
- Risk: a hot numeric loop written at top level would be 4.7x slower at -O0 (3.7 -> 17.6 ns/iteration
  measured); hence only uninferred code and large thunks. The threshold needs data.
- Benchmark: `ttfx_work/thunk.jl`, `ttfx_work/macro_time.jl`; a package test file with the
  `jl_dump_llvm_opt` hook, summing modules whose first function is `top-level scope`.
- Size: estimate -50% to -75% of compile time for such code on a cold cache; zero for workloads without
  it (the `ttfx.*` snippets probably have little; test suites and scripts have a lot).
- Difficulty: trivial for uninferred code, small with the thunk rule. Landing: plausible; it is a
  heuristic change, and people who prefer tiering may want that instead for thunks.

### 5.3 Run macro expanders in the interpreter

- Change: in `jl_compile_method_very_internal` (`src/gf.c:4532`), for `jl_method_is_macro(def)` whose
  source does not need the compiler (`jl_code_requires_compiler`), install `jl_fptr_interpret_call` as the
  `--compile=min` branch does (gf.c:4453-4507); optionally compile after N calls using a counter next to
  `interp_sites`.
- Mechanism: expanders run a few times per process, are uninferred anyway, and are never stored in images,
  so every process pays LLVM for them.
- Evidence: 19 macros: 557-722 ms cold, 46-52 ms with a warm cache, 25.5 ms interpreted; steady state
  92 vs 100 µs per expansion.
- Benchmark: `ttfx_work/macro_time.jl` cold and warm; a `using Test` script; JIT share of a precompile
  worker (workers JIT the macros of the package they build at -O0).
- Size: estimate 0.3-0.7 s per fresh process on a cold cache for macro-heavy scripts and tests, 20-50 ms
  warm; estimate below 1% of a package build (30 macros x 2.5 ms warm per image, my arithmetic).
- Difficulty: small. Landing: plausible (same argument as the existing comment at gf.c:4530); a heavy macro
  that loops a lot in its own body is the case to check.

### 5.4 Print through `IOContext{IOBuffer}` and precompile that family

- Change: as `showerror(::IO, ::MethodError)` now does (`base/errorshow.jl:260-272`), render in
  `show(io::IO, ::MIME"text/plain", X::AbstractArray)` (`base/arrayshow.jl:373`), `show_vector` (542),
  `_print_matrix` (176) and type printing (`_show_type`, `base/show.jl:1119`; `make_typealias`, 726) into a
  buffer when `io` is not already buffer-backed, then write once; add the `IOContext{IOBuffer}` signatures
  for common element types to `contrib/generate_precompile.jl`.
- Mechanism: one compiled family for every sink instead of one per `IOStream`, `PipeEndpoint`, `TTY`,
  `IOContext{...}`; the pipe variants are 2.7x more expensive than the file ones.
- Benchmark: `ttfx_work/io_spec.jl` per sink; `repl.eval`; a script with stdout piped.
- Size: estimate 0.2-0.9 s per cold process that prints an array or a type to a file or pipe (375 of
  630 ms in `t1.jl`; 351-1032 ms in the toy), about 40% of that with a warm cache.
- Risk: output of unbounded size is buffered in memory; needs a size cut-over or chunking.
- Difficulty: small to medium. Landing: good; direct precedent in #64604 and the 2026 latency series.

### 5.5 Object-cache key that does not depend on line numbers and paths (#65790)

- Change: when no debugger or profiler listens (`debug_info_inline_scopes == 0`), emit method code with a
  fixed file and line 0 in the `DISubprogram` and `DILocation`s (codegen.cpp:9896-9918, 10456-10503) and
  keep only the statement index in the column. `frame_location` (`base/stacktraces.jl:312-331`) already
  prefers CodeInstance debuginfo + statement index (`frame->pc = info.Column`, debuginfo.cpp:617-625).
- Mechanism: the module bitcode, and so the key, no longer changes when a line is added above a function
  or the checkout moves.
- Benchmark: issue 65790's reproducer; a `@warm-after-edit` variant of `ttfx.*` on a dev'ed package.
- Size: 13 s -> about 8 s and 20 s -> about 8 s in the issue's DataFrames case (the issue author's numbers;
  the "about 8 s" is the all-hits time, so an estimate of the upper bound). Nothing for unchanged depots.
- Difficulty: medium (consumers of `frame.line` without a CodeInstance, top-level code, external
  profilers). Landing: good; labelled `caching`/`performance` by a core developer.

### 5.6 Interpret-first tiering (upstream #64959/#64960, #61888)

- Change: evaluate the upstream draft on our suite; do not build another.
- Mechanism: code that runs once or a few times is never compiled.
- Evidence here: trivial function 19 µs interpreted vs 2361 µs compiled cold vs 470-650 µs warm; printing
  toy 38 ms vs 356 ms cold vs 145-177 ms warm; test loop 25 ms vs 2654 ms. Counter-evidence: the typed
  loop is 4.7x slower at -O0 and two orders of magnitude slower under `--compile=min`, which is what loop
  continuations are for.
- Size: unknown; no upstream numbers. Difficulty: large. Landing: uncertain, design contested.
- Related, already explored on the fork: a cheaper back-end for cold compiles (PR 1, TPDE). My split bounds
  it: at -O2 emission is 35% of cold first-call compile in `t1.jl`, so replacing only the back-end saves at
  most that; -O0 + a fast back-end would save about 70% but changes run-time speed, which upstream rejected
  as a tier.

### 5.7 Small code model for the x86-64 JIT (fork PR 11)

- Change: `createTargetMachine` (`src/jitlayers.cpp:1485-1492`), and the x86-64 deferred stub can become a
  RIP-relative jump (1232-1233).
- New since the earlier session: the memory-manager prerequisite landed (`12860f4e`, #60915) and upstream
  issue 64971 asks for exactly this.
- Size: earlier session measured JIT CPU -7% in the package build and 17-32% faster calls; for session TTFX
  an estimate of -2-3% of cold first-call compile (SelectionDAG share of emission).
- Difficulty: small. Landing: good.

### 5.8 Compress object-cache values

- Change: zstd (already linked, used in debuginfo.cpp:409-421) in the writer thread
  (`src/objcache.cpp:783-881`) and on a hit (`ObjCache::get`, 468-544).
- Mechanism: 4-5x more entries in the same 512 MiB (zlib level 1 over four small private caches: 4.1x,
  4.8x, 4.8x, 14.7x; whole-file ratios, so an estimate), which avoids the eviction thrash reported in issue
  65791; small objects would also fit inside leaf pages instead of 4 kB overflow pages.
- Cost: loses the zero-copy read, which #64958 gives up anyway; estimate a few µs per hit against 113 µs of
  hashing and lookup.
- Benchmark: a workload above the capacity with `JULIA_OBJCACHE_LOG`, hit rate in a second process.
- Difficulty: small. Landing: good if the hit path does not slow down.

### 5.9 Make uninferred compiles visible in `--trace-compile`

- Change: call `record_precompile_statement` (or a comment line) for the fallback path
  (gf.c:4569-4621) and for compiled thunks.
- Why: macro and thunk compiles were 5-90% of compile time in the cases above and appear in no trace, so
  neither the TTFX CI nor PrecompileTools users can see them.
- Size: none by itself. Difficulty: trivial. Landing: good.

### 5.10 Lower-priority or needing data first

- **Invoke wrappers on demand**: every specsig CodeInstance gets a wrapper function
  (`gen_invoke_wrapper`, codegen.cpp:9806) that costs a full trip through the machine-code pipeline;
  callees reached only through direct calls never use it. Estimate 2-5% of cold LLVM time, unverified; needs
  a profile of `ttfx_work/batch.jl`.
- **Parallel materialization on idle cores** (after #64958 splits batches): the dispatcher is cooperative
  (`src/julia-task-dispatcher.h:368-431`). No evidence yet that batches are large in real workloads
  (1.2 CodeInstances per module in `t1.jl`); the earlier session ruled out JIT helper threads for the
  package build, where cores are busy. Measure batch sizes first (`jl_dump_compiles`, group by equal time).
- **Native code for inferred-only code** (#65532 upstream): 45,986 inferred-only CodeInstances in the
  sysimage, but 3% of LLVM time in the Base-only script; matters per package (Metal.jl 220 ms).
- **Per-object link overhead**: object copy + re-parse (jitlayers.cpp:840-850), compression and symbol
  sizes (debuginfo.cpp:409-426). Not measured; part of the 0.35-0.5 ms per module that remains on a warm
  cache after hashing.

### 5.11 Considered and dropped

- Cheaper cache key than bitcode + SHA1: 9-10 ms per 33 modules, about 6% of warm compile time; upstream
  already identified it and the "link without IR" plan removes it.
- Lower `-g` level to speed up emission: no consistent effect measured.
- Compile deferred callees in the background: they are by construction unlikely to run.

## 6. How to measure (recipes)

- Per-signature first-call cost: `--trace-compile=FILE --trace-compile-timing`; sum the `#= ms =#` fields;
  `# recompile` marks invalidation-driven recompiles. Blind to macros, thunks and the unspecialized
  fallback (section 5.9).
- Cache behaviour: `JULIA_OBJCACHE=0`; or `JULIA_OBJCACHE_PATH=<empty dir>` run twice (cold, warm) with
  `JULIA_OBJCACHE_LOG=FILE` (lines `lookup,<hash>,<lookup ms>,hit|miss,<bytes or compile ms>,<weight>`).
- Optimize vs emit: install `ccall(:jl_dump_llvm_opt, ...)` and `ccall(:jl_dump_compiles, ...)` streams
  (`ttfx_work/t1_dump2.jl`); optimizer time is `time_ns` per YAML entry, optimize + emit is the first column
  of the TSV (one line per CodeInstance, the same value for all CodeInstances of a module). The hooks bypass
  the cache.
- What the images already hold for a traced signature: `ttfx_work/classify.jl <trace file>` run with
  `--compile=min` in a fresh process that has loaded the same packages (prints native / inferred+source /
  no-CI with counts and summed ms).
- Compile share of a block: `Base.cumulative_compile_timing(true)` and
  `Base.cumulative_compile_time_ns()` (first element total, second recompile).
- Suggested additions to the latency suite: `jit.trivial300` (`fixed.jl`), `jit.macros19`
  (`macro_time.jl`), `jit.toplevel_testloop` (`thunk.jl`), `ttfx.print_{file,pipe}` (`io_spec.jl`), each
  `@off`, `@cold`, `@warm`.

## 7. Worth remembering (with source)

- No macro expander has native code in the nightly sysimage or the Test image; each process compiles the
  macros it uses, uninferred, at the session level, and `--trace-compile` does not show it (measured here).
- A top-level block with a loop is compiled at the session level if it has no definitions
  (toplevel.c:758-763); a run-once test loop cost 2.65 s that way against 25 ms interpreted. A hot loop
  whose result is assigned to a new global runs 46x slower than the same loop without the assignment
  (measured here; cause not pinned down beyond the `latestworld` that lowering emits before the loop).
- Printing an array or a type compiles a per-IO-type family of methods; a pipe is the most expensive sink
  (measured here).
- Upstream is building a cross-session cache of inferred code (#65829, #66035) and has draft tiered
  execution (#64959/#64960); both overlap any work on warm TTFX (web, Dec 2026).
- `perf` does not work on this VM (attempted here).
