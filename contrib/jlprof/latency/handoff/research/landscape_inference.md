# Type inference and the Julia-level optimizer: landscape for compile latency

Lens: `Compiler/src` (abstract interpretation, optimizer, caches), method lookup (`src/gf.c`,
`src/typemap.c`), subtyping (`src/subtype.c`), world ages and invalidation, how inference results are
stored in and reloaded from package images, bootstrap, instrumentation.

Upstream state studied: `/opt/jl/src` at `fde6b21a` (nightly 1.15.0-DEV.1444, 2026-12-24), read-only.
Nothing was built. Small measurements used the official nightly binary `/opt/jl/nt/bin/julia`.

## 0. Provenance tags

- [code] read in `/opt/jl/src` at the cited file:line.
- [commit] commit message in the local clone (hash, PR number).
- [web] public page, URL given.
- [prior] earlier session transcript (`/tmp/claude-0/s/846713419066/scratchpad/prev_session/pages/`).
- [mem] memory notes of the repository zentrik/julia (`project_precompile_speed_findings.md`,
  `project_compiler_profiling_goals.md`, `feedback_patches_as_fork_prs.md`).
- [base] the orchestrator's baseline log `/opt/jl/logs/baseline_nt.log` (one repetition per benchmark, run
  under its profiler; read at 02:05 UTC, still incomplete).
- [me] measured by me in this session with a toy workload, scripts and raw outputs in
  `/tmp/claude-0/s/846713419066/scratchpad/understand/inference_work/exp/`. Machine: 4 shared cores, busy
  with a source build and the baseline run; later runs were serialized behind `/opt/jl/machine.lock`.
  One or two repetitions each. Treat every [me] number as indicative, not as a benchmark result.
- "estimate" marks anything that was not measured.

The toy workload is `work()` in `exp/defs.jl`: one user struct, sorting by a key, a `Dict`, string
splitting and joining, `sum`/`mapreduce` over a matrix, NamedTuple merging and keyword calls, printing into
an `IOBuffer`. It uses only Base. `julia --trace-compile` lists 56 top-level compile entries for it.

## 1. How it works on nightly

### 1.1 Entry and interpreter lifetime

- The runtime asks for code through `jl_compile_method_very_internal` (`src/gf.c:4413-4625`). Macros and
  top-level thunks are not inferred (`should_skip_inference`, `src/gf.c:4532`). Inference enters through
  `jl_type_infer` (`src/gf.c:461-567`, timing zone `INFERENCE` at 479).
- The Julia side is `typeinf_ext_toplevel(mi, world, source_mode)` (`Compiler/src/typeinfer.jl:2643-2646`).
  It builds a **new `NativeInterpreter` for every entry** (`Compiler/src/types.jl:557-573`): a new
  `CachedMethodTable` (`Compiler/src/methodtable.jl:116-128`, caches only non-concrete signatures), a new
  `InferenceCache` (`types.jl:262-297`), and a new `codegen` dictionary of uncompressed sources.
- There is no global inference lock any more (c24fc18d, #61255); concurrent entries are arbitrated per
  MethodInstance by `engine_reserve` (`src/engine.c`). Any cache shared between entries would have to be
  thread-safe.
- `typeinf_ext` (`typeinfer.jl:2025-2085`) first looks for a cached CodeInstance; on a hit that needs source
  it decompresses the stored IR into `codegen` (`ci_has_source`/`ci_get_source`, `typeinfer.jl:1826-1866`).

### 1.2 The inference loop

- Each frame is an `InferenceState` (`Compiler/src/inferencestate.jl:361-459`, `733-741`). Creating one calls
  `retrieve_code_info` (`Compiler/src/utilities.jl:112-157`), which **decompresses the method's lowered
  source every time** (`jl_uncompress_ir`, `src/ircode.c:1103-1199`, under `m->writelock`). There is no cache
  of decompressed method source.
- `typeinf` (`Compiler/src/abstractinterpretation.jl:5243-5333`) drives a work loop over frames;
  `typeinf_local` (`4813-5065`) interprets one frame.
- A generic call goes through `abstract_call_gf_by_type` (`abstractinterpretation.jl:118-375`):
  `find_method_matches` (`377-437`) -> `findall` -> `_methods_by_ftype` -> `jl_matching_methods` ->
  `ml_matches` (`src/gf.c:6121-6261`, zone `METHOD_MATCH` at 6129; visitor `5587-5649`; typemap intersection
  `src/typemap.c:750-800`; `jl_type_intersection_env_s`, `src/subtype.c:6789-6899`).
  Limits: `max_methods = 3`, `max_union_splitting = 4`, `max_tuple_splat = 32` (`types.jl:354-434`).
  `bail_out_call` stops once the result is `Any` and effects are not foldable
  (`inferencestate.jl:1472-1475`).
- Each match goes to `abstract_call_method` (`abstractinterpretation.jl:671-806`, recursion limiting) and
  `typeinf_edge` (`typeinfer.jl:1545-1647`). A cached CodeInstance without the source that inlining needs is
  re-inferred locally (`missing_source_edge`, `typeinfer.jl:1554-1565`; `lookup_cached_edge`, `1401-1429`).
- **Speculative second pass**: after the matches are inferred, `infercalls2`
  (`abstractinterpretation.jl:322-367`) also infers the *compilation signature* of each match when it differs
  from the call-site signature (condition at line 340), so that dynamic dispatch finds inferred code. It is
  on for the native interpreter (`infer_compilation_signature`, `types.jl:665`).

### 1.3 Constants

`abstract_call_method_with_const_args` (`abstractinterpretation.jl:943-1006`) chooses among:

- concrete evaluation, i.e. running the callee at compile time (`_concrete_eval_eligible` `1049-1093`,
  `_concrete_eval_call` `1127-1156` through `Core._call_in_world_total`). The callee runs through normal
  dispatch, so a callee without native code is **compiled by the JIT first**;
- semi-concrete evaluation on cached inlineable IR (`semi_concrete_eval_call`, `1393-1436`);
- constant propagation (`maybe_get_const_prop_profitable` `1174-1206`, heuristics `1208-1391`,
  `const_prop_call` `1477-1565`): a fresh `InferenceState` in local cache mode, inferred by a nested
  `typeinf` call and optimized like any other frame. Results go only into the per-interpreter
  `InferenceCache`; lookup is `constprop_cache_lookup` (`Compiler/src/inferenceresult.jl:216-260`), a linear
  scan over the entries of the same MethodInstance. Const-prop results are never cached globally or stored
  in images.

### 1.4 Optimizer

`optimize` (`Compiler/src/optimize.jl:1127`) -> `run_passes_ipo_safe` (`1151-1175`): CONVERT, SLOT2REG,
COMPACT_1, INLINING, COMPACT_2, SROA, GLOBALS, ADCE, COMPACT_3. Inlining copies and re-inflates the callee
source at every site (`retrieve_ir_for_inlining`, `Compiler/src/ssair/inlining.jl:962-1001`).

### 1.5 Finishing and caching

- `finish_nocycle` (`typeinfer.jl:316-349`), `finishinfer!` (`832-925`), `finish!` (`105-208`),
  `promotecache!` (`210-281`), `store_backedges` (`1032-1074`).
- Source retention: `transform_result_for_cache` (`657-675`), `discard_optimized_result` (`677-682`),
  `keep_source_for_output` (`688-689`), `maybe_compress_codeinfo` (`691-708`, `jl_compress_ir` in
  `src/ircode.c:1007-1101`). In a normal session the optimized source of code that cannot be inlined is
  dropped after use.
- While an image is being generated every globally cached CodeInstance is recorded in `newly_inferred`
  (`Compiler/src/cicache.jl:44-52`).

### 1.6 Hand-off to the JIT

`add_codeinsts_to_jit!` (`typeinfer.jl:2521-2604`) walks the `:invoke` graph from the requested
CodeInstance. Since db654998 (#65139) it compiles only callees that are **likely to run**
(`stmts_likely_to_run`, `typeinfer.jl:2313-2372`: blocks every path to a return passes through; throwing
blocks and branches that may not be taken are not likely). The rest are left to a trampoline and keep their
compressed source (`keep_deferred_sources!`, `2613-2633`; `jl_drop_deferred_source`, `src/gf.c:2293-2302`).
The deferral is on in sessions and while a package image is generated (`typeinfer.jl:2534`), not for the
system image.

### 1.7 What an image contains

- `precompile(...)` during output only flags the MethodInstance (`src/gf.c:4867-4880`). The same flag is set
  on every MethodInstance the runtime asks the JIT to compile (`mi->precompile = 1`, `src/gf.c:4509`).
- At output, `enqueue_specialization!` (`Compiler/src/precompile.jl:309-340`) queues a MethodInstance if it
  is flagged, or if a native-owner CodeInstance has a constant result, has `invoke != C_NULL`, or has
  inferred code that **cannot be inlined** (`inferred === nothing` or inlining cost at its maximum). Signatures
  that are not compileable are normalized (`process_method_instance_for_compilation`, `precompile.jl:734-744`).
- `compile!` (`typeinfer.jl:2648-2736`) then follows every `:invoke`: `collectinvokes!` is called **without**
  `likely_to_run` (`2711-2712`), and code without source is inferred again (`2697`).
- So native code is generated for everything that was inferred and cannot be inlined, whether or not the
  workload ran it. The commit that extended the JIT deferral to image generation says so explicitly:
  "what goes into the image is decided by what was inferred, not by what the JIT compiled" (f573da14).
- Which external CodeInstances are kept: `queue_used` (`src/staticdata_utils.c:447-494`), those with a
  backedge into the package. Which sources are kept: `should_store_source` (`src/staticdata.c:807-835`) and
  `jl_image_drops_source` (`840-848`); a dropped source is replaced by one byte of inlining cost
  (`staticdata.c:1082-1088`). Worlds: package images are compiled for the latest world only
  (`precompile.jl:702-706`).

### 1.8 Loading an image

`insert_backedges` -> `scan_new_code!` -> `verify_method` (Tarjan over the edge graph,
`Compiler/src/reinfer.jl:235-512`) -> `verify_call` (`781-937`: dominating-method and
`METHOD_SIG_LATEST_ONLY` fast paths, interference-set scan capped at `VERIFY_INTERF_CAP = 8`, memoized
`_methods_by_ftype`). Binding edges are scanned lazily since 7c914524 (#65011).

### 1.9 Bootstrap

`bootstrap!` (`Compiler/src/bootstrap.jl:66-128`) infers the compiler entry points and all tfuncs;
`set_typeinf_world!`/`compile_invalidated!` (`20-51`, #63635) let the compiler run in the final world of the
system image build. Bootstrap JIT-compiles eagerly in `promotecache!` (#63073, 2.4x faster bootstrap).

### 1.10 Instrumentation that exists

- `--trace-compile` and `--trace-compile-timing` (inference time per entry since 888c2c32, #59220).
- Per-CodeInstance `time_infer_total`, `time_infer_self`, `time_compile`. **`time_compile` cannot be
  summed**: it is charged per compiled batch to every member; the sum over 67 CodeInstances was 3976 ms in a
  process whose whole compile time was 1469 ms [me].
- `jl_typeinf_timing_begin/end` (`src/gf.c:6278-6300`); `Compiler.Timings` are stubs
  (`typeinfer.jl:11-82`).
- Tracy/ITTAPI zones `CC: ...` for every optimizer pass (`Compiler/src/timing.jl`, `optimize.jl:1163-1175`).
- `make WITH_TIMING_COUNTS=1` (`Make.inc:984-987`) prints a "JULIA TIMINGS" table at exit with self and
  total cycles per zone, including `INFERENCE`, `METHOD_MATCH`, `AST_COMPRESS`, `AST_UNCOMPRESS`,
  `STAGED_FUNCTION`, `TYPE_CACHE_LOOKUP` and the `CC:` zones (`src/timing.h:167-193`, `src/timing.c:71-115`).
  This is the cheapest exact breakdown of inference; it needs a dedicated build.
- Upstream: TTFX CI job and `perf.julialang.org` (`/api/ttfx/prs`, `/api/ttfx/summary`,
  `/api/runtime/summary` with `inference/infer_many_constprop_entries`, `infer_many_method_matches`,
  `infer_many_opaque_closures`); documented at https://perf.julialang.org/llms.txt and in
  `/opt/jl/src/doc/src/devdocs/agents/skills/perf-site/SKILL.md`.
- In this repository's suite: `jit.infer_compiler` (re-infers the compiler with itself, no LLVM,
  `/home/user/julia/contrib/jlprof/workloads/infer_compiler.jl`) and `ttfx.*@off|cold|warm`.

## 2. Where the time goes

### 2.1 Known before this session

- Corpus of 299 packages, 673 images, 4 cores, 2,443 CPU-s: image code generation in LLVM 52-54%,
  **inference plus Julia optimizer 14-16%**, JIT for the precompile workload 11-12%, loading dependencies 5%,
  writing images 4%, lowering and macros 3-4% [prior][mem]. No function above 1% except the malloc family.
- From the compile trace of the same corpus (1,285 s of compile time): the same signature compiled again in
  another package 160 s (13%); recompiles after invalidation 33 s (3%); the same method for another argument
  count or tuple length 22 s (1.7%); `verify_method` 34-44.5 s, of which 14.5 s in
  `jl_method_instance_add_backedge` [prior].
- Scheduling simulator: inference twice as fast saves 7.5% of wall time at 4 cores [prior].
- The profile databases of that session are not on this machine, so it left no breakdown inside inference.

### 2.2 Upstream measurements (commit messages and TTFX CI)

- Dynamic dispatch inside the compiler was 1.9% of TTFX run samples, now 0.7% (1a67b07b, #64244) [commit].
- Single-pass micro-optimizations are worth 1-2% of instructions each (#65256 -1.8%, #65251 -1.6%,
  #65257 -1.0%, #64580 -1.6..-1.7%) [commit].
- Pathological cases dominate when they occur: Hecke precompile >10 min -> 57 s (069f9c7c, #64116); JET self
  check 744 s -> 122 s (7d9a718e, #64115); a 146 s EscapeAnalysis case (9bf13a09, #65304) [commit].
- Speculative compilation signatures: "only about 1 in 20 of the signatures the pass inferred was ever
  compiled" in a generic first-call workload (PR #65322) [web].
- `verify_method` at load: 81% of 1.07 M edges were already validated and 95% of 396k binding edges could be
  skipped (d8b56410, #64943) [commit].

### 2.3 This repository's baseline: object cache off against warm [base]

Nightly has a persistent cache of JIT object code (#61527, `src/objcache.cpp`, `JULIA_OBJCACHE=0` turns it
off). With it warm, LLVM optimization and emission are skipped, so what is left of first-call compile time
is inference, IR generation and linking. Over the 18 `ttfx.*` workloads present in the log at the time of
reading, the compile time inside the first call sums to **29.00 s with the cache off and 9.85 s warm (34%)**.
Examples: `ad` 5.21 -> 1.53 s, `base_numeric` 3.19 -> 1.30 s, `data` 4.40 -> 1.76 s, `base_print`
3.25 -> 0.99 s. So inference and the Julia optimizer are at most about a third of cold first-call compile
time and almost all of it once the object cache is warm.

Toy workload [me]: whole first call 1469 ms compile time with the cache off, 392-398 ms warm. Inferring it
alone takes 314-424 ms with the cache warm (five runs) and 534-546 ms with it off; the difference is JIT
compilation nested inside inference (section 2.4). So inference proper is about a quarter of the cold cost
and about 85-90% of the warm cost.

### 2.4 Sampled profile of one inference entry [me]

Method: `Profile.@profile` around one `typeinf_ext` of `work()` in a fresh process (C frames included,
0.25 ms interval, only samples of the thread running inference, classified by the function names on each
stack). Scripts `exp8b.jl` and `exp8c.jl`, outputs `exp89.out` and `exp8c.out`. Two runs, 1016 and 1108
samples. The profiler doubled the run time (835-860 ms against 339-424 ms unprofiled), so shares are
approximate. Object cache warm. Shares are inclusive and nested rows overlap.

| share of samples | where |
|---|---|
| 55.6% | `typeinf_local` on the stack (abstract interpretation, with everything it triggers) |
| 31.4% | inside `const_prop_call` (const-prop frames, their callees and their optimization) |
| 10.7% | optimizer running inside `const_prop_call` |
| 14.4% | concrete evaluation (running the callee) |
| 8.5%, 8.8% | JIT compilation nested inside concrete evaluation |
| 3.7% | type inference nested inside concrete evaluation |
| 4.0% | semi-concrete evaluation |
| 4.1% (C functions only) to 10.3% (with the Julia wrapper `_methods_by_ftype`) | method lookup |
| 3.1% / 1.3% / 1.2% | method lookup with typemap / intersection / subtype on the stack |
| 6.6% | `InferenceState` construction and `retrieve_code_info` |
| 8.7% | `typeinf_edge` / `lookup_cached_edge` |
| 39.3% | optimizer (`optimize` / `run_passes_ipo_safe`) |
| 15.5%, 17.0% | INLINING (`assemble_inline_todo!` 8.3%, `batch_inline!` 7.2%, `retrieve_ir_for_inlining` 3.8%) |
| 8.8% | `compact!` from any caller |
| 7.5% | CONVERT + SLOT2REG |
| 4.9% / 4.6% / 1.3% | ADCE / SROA / GLOBALS |
| 3.3% | post-optimization analysis, inlining cost, `ir_to_codeinf!` |
| 4.8-4.9% | `jl_uncompress_ir` (3.6% under `retrieve_code_info`, 0.0% under inlining) |
| 3.1% | `jl_compress_ir` |
| 18.7% | allocation paths outside collection |
| 5.2% | garbage collection |
| 4.0-4.5% | `gc_add_page` / `set_page_metadata` (first write to a fresh GC page, `src/gc-stock.h:502-505`) |
| 4.6% / 2.7% / 4.1% | C subtype / C intersection / typemap anywhere |
| 0.9% | waiting for a mutex |

Top self-time functions are all small: `set_page_metadata` 4.0%, `getindex` 3.5%, `jl_gc_small_alloc_inner`
3.2%, `gc_page_data` 2.2%, `checkbounds` 1.8%, `jl_egal_` 1.6%, `gc_sweep_page_cells` 1.6%, then everything
at about 1%. As in the corpus profile, there is no hot function; the cost is spread over the pipeline.

Readings:

1. The Julia optimizer is about 40% of an inference entry and inlining is its largest pass.
2. Const-prop frames are about 30% of the time, but they pay for themselves: with
   `ipo_constant_propagation = false` the same entry was **46-53% slower** (496.8 and 650.2 ms against 339.4
   and 424.1 ms, 167 MiB against 119 MiB, `exp6.jl`). Cutting const-prop wholesale would backfire.
3. About 9% of the entry is the JIT compiling functions only so that concrete evaluation can run them once,
   even with the object cache warm. With the cache off it is a third of the samples (next paragraph).
4. Memory management is about a quarter of the entry (allocation paths 18.7%, collection 5.2%), and 4-4.5% is
   the first write to fresh GC pages, most likely page-fault time (a single store has no other way to cost
   that much). GC time reported by the runtime was 32-54 ms of 328-650 ms.
5. Method lookup, subtyping and intersection together are below about 10% on this workload.
6. IR compression and decompression are about 8%; the decompression is mostly of method source for new
   frames, not of inlinee source.

The same profile with `JULIA_OBJCACHE=0` (`exp10.out`, 1648 samples, 1505 ms profiled): **33.0% of the
samples are JIT compilation nested inside concrete evaluation**; INLINING 14.9%, optimizer inside
const-prop 7.1%, method lookup 3.3%, `jl_uncompress_ir` 2.6%, fresh GC pages 3.5%. Unprofiled, the same
inference entry takes 546.1 and 533.9 ms with the cache off against 313.7 ms warm in the same batch
(`exp10b.out`; other warm runs 339-424 ms): about 220-230 ms of LLVM work happens inside what
`--trace-compile-timing` and zone-based profiles report as inference.

### 2.5 Other small measurements [me]

- One inference of `work()`: 358.2 ms, 118.8 MiB, **1535 frames** (415 const-prop, 1120 others), 1399
  inlinee sources fetched (`exp4.jl`). Decompressing 1266 of them again took 5.4 ms (338,832 bytes, 25,360
  statements); copying all 1399 `CodeInfo`s took 5.1 ms.
- Per entry: of the 55 top-level entries, `work()` itself is 203.3 of 210.0 ms (96.8%); only 2 entries take
  more than 1 ms (`exp3.jl`). Inference work is concentrated in a few big entries.
- Fresh interpreter per entry against one shared interpreter over those 55 entries: 455.8 and 358.0 ms
  against 328.4 and 354.6 ms, allocation 121.0-121.1 against 120.6 MiB (`exp2.jl`). Within noise.
- Const-prop results of that entry (`exp10b.jl`): 415 over 187 distinct methods; 374 are optimized and
  inlineable (7,811 IR statements), 8 optimized and not inlineable (884 statements), 33 without source. The
  optimizer work on const-prop frames is used in nine cases out of ten.
- Length of `Method.roots` in the stock system image: 28,451 methods, median 5, p90 25, p99 75, p99.9 322,
  maximum 1537. The linear scan in `literal_val_id` (`src/ircode.c:133-157`) is short.
- **Code that ran against code that was only inferred** (`exp9.jl`, `exp9b.out`). `work()` called through a
  non-constant global in a fresh process, object cache off:
  - the JIT compiled 67 CodeInstances; total compile time 1468.9 ms, of which inference is about 340-420 ms,
    so about 1.05-1.13 s is LLVM and linking;
  - 62 more CodeInstances with compileable signatures were inferred, cannot be inlined, and were never
    compiled (15 of them without stored source). An image build would compile all of them;
  - compiling those 62 with `precompile` (66 CodeInstances with what they pull in) took **1124.5 ms**.
  So on this workload the code the workload never ran costs as much LLVM time as the code it ran: about half
  of what an image build would spend. With the object cache on, the same two sets cost 392 ms and 69 ms.

## 3. Upstream changes since 2025-06 (local clone)

Inference algorithm and caches
- 311f373e (#62359, 2026-08-05) local inference proofs separated from CodeInstances.
- 7d9a718e (#64115, 2026-11-02) cycle proofs; harness 48.5 -> 23.3 s, JET self check 744 -> 122 s.
- 069f9c7c (#64116, 2026-12-04) reuse limited call results; Hecke precompile >10 min -> 57 s; frames
  52,605 -> 48,840.
- 5065af18 (#63934, 2026-10-19) no backedges for limited results.
- 6dfd20ee (2026-11-27) reuse cached const-prop results with a Vararg tail; a5086093 (#60795, 2026-02-07)
  dictionary index for the local cache, about 10% in large compilations.
- b5637aef (#65774, 2026-12-22) quadratic scans for missing-method edges removed.
- c24fc18d (#61255) global inference lock removed.
- 76a2a8fd (#61997, 2026-06-11) specialization logic moved after inference (bootstrap a little slower).

Compiler throughput
- 1a67b07b (#64244, 2026-10-26) dynamic dispatch in the compiler 1.9% -> 0.7% of TTFX run samples; run
  phase -1..-2%.
- 58aa53a7 (#65256) -1.8% instructions; 66d4d2c5 (#65251) -1.6%; 36a3250a (#65257) -1.0%; 8efc20a9 (#64580)
  GLOBALS pass -1.6..-1.7%.
- 9bf13a09 (#65304) EscapeAnalysis alias sets (a 146 s case).
- f00b76d9 (#63073, 2026-09-09) bootstrap 2.4x faster; f62eb254 (#63635) compiler runs in the final world.

JIT hand-off and image output
- db654998 (#65139, 2026-11-20) compile only callees likely to run, trampolines for the rest; 4e0e2d30 keep
  compressed source of deferred callees; f573da14 defer also while generating a package image; b5d2c732
  (#65442) 4.8% of Base statements no longer count as likely; 89f2f2f5 (#65597).
- 62b4d248 (#64210) keep source of compileable methods during output; c1eb34c1 (#65296) emit each
  CodeInstance once; ecd377e0 (#65269) same code selection with and without native code; f90c7149 (#61920),
  21a70e45 (#61479): image output no longer re-infers what the workload inferred.
- 1c32defc (#65398, 2026-12-15) image output pipeline moved to Julia (`Compiler/src/precompile.jl`).
- 6aa38364 (#61527, 2026-07-07) persistent object cache for JIT code, on by default.
- 48286bdd (#64858) interpreter per-statement caches, interpreted workloads 1.4-2.7x faster.

Loading and validation
- d8b56410 (#64943, 2026-11-17) faster `verify_method`: -2..-6% instructions, -1..-3% load time on
  OrdinaryDiffEq, CairoMakie, ModelingToolkit, Attractors.
- af8da45c (#63655) trust image edges whose methods come from dependencies.
- a15a32db (#63303, 2026-09-29) unique backedges: `using Plots` 2.62 M allocations/149 MB -> 1.16 M/81 MB.
- 7c914524 (#65011, 2026-12-05) binding replacements tracked per image, binding backedge scans deferred.
- 8326cc13 (#64014) replay the worker's method activation at load.

Subtyping and method tables
- 85abe47a (#63668, 2026-10-13), 9eb0dcb3 (#63306), 793ef076 (#63932), d37fc82c (#64596): repairs after the
  2026 type-system refactor that had made loading slow (issue #62174).
- 59a7bb31 (#58948) interference graph for method lookup.

Instrumentation
- 888c2c32 (#59220) inference time in `--trace-compile-timing`; 59e1c73e (#61998) Tracy zones.

## 4. In flight or proposed upstream

- **Inference results cached across sessions**: PR #65829 (draft, "DO NOT MERGE"), tracking issue
  https://github.com/JuliaLang/julia/issues/66035 with parts #66021, #66064, #66053, #65720, #66054, #64958,
  #66065. Inferred code is serialized into the object-cache database, validated by a full edge check, and
  linked to cached native code without regenerating LLVM IR. TTFX CI (41 tasks): warm run -73%, warm
  load+run -36%, cold unchanged, startup +0.4 ms. Whole-process medians: Base-only script 99 -> 58 ms, Flux
  1759 -> 1221 ms, Ferrite 2008 -> 678 ms. A core developer described the implementation as a rough version
  of the intended direction.
- **Speculative compilation signatures**: #65322 (draft, "Don't speculatively infer compilation
  signatures"): run_stdlibs -4.1..-4.3%, warm_run -1.3..-1.4%, run -0.2%; a nested QuadGK case 30.7 s/31 GiB
  -> 0.67 s. Known drawback: a caller of a non-inlined callee with a widened signature keeps a boxed call
  (4x slower in one example). #65321 ("Defer inference of widened Vararg{Any} signatures"): run_stdlibs
  -2.4..-2.8%. #64962 (draft, "fix more compilesig bugs & perf issues").
- **Cold error paths**: #64732 ("outline cold error paths of small functions"): run -4.9..-5.1%, run_stdlibs
  -9.4%, warm_run -1.8..-2.0%, but load_stdlibs +9.5% and Manifolds precompile +8.3..8.7%.
- **Const-prop cache**: #64707 (key entries by constant arguments; `infer_many_constprop_entries` -63%
  instructions, TTFX unchanged), #65860 (bucket lookups; 53 s -> 37-39 s for a forced-const-prop analysis, no
  measurable change in ordinary inference).
- **Edges and invalidation**: #66054 (record too-many-matches calls as edges checked at image load; image
  +0.5%), #62658 (stop recording edges for uninformative calls; a Static.jl recompilation 23.8 s -> 1.21 s;
  merge status unclear from the page), #62071 (keep caller constraints in method lookup; mixed benchmarks).
- **Loading**: #65571 (store backedges of image code in the image; load -2.4%), #65931 (draft; startup_load
  -6.5..-7.1%), #63530 (type variable representation; load -2.7..-4.3%, run -1.5..-1.9%, one precompile
  +9-10%), #65871 (load -5.4..-5.7%).
- **Others**: #61226 (method dispatch for builtin tfuncs; "possible regressions", open since 2026-03), #66059
  (dispatch fast cache; run -1.0%), #65449 (probing in iddict/smallintset; warm_run -1.0..-1.6%), #65485
  (method lookup without union of covers; neutral), #61888 (experimental tiered compilation), #64480 (reuse
  object-cache code when building package images), #65705 (shared stubs for deferred callees), #48878 (2023,
  bail out when the return type is already `Any`; superseded by `bail_out_call`).
- Lists: https://github.com/JuliaLang/julia/pulls?q=is%3Apr+is%3Aopen+label%3Acompiler%3Ainference ,
  https://github.com/JuliaLang/julia/pulls?q=is%3Apr+is%3Aopen+label%3Alatency ,
  https://perf.julialang.org/api/ttfx/prs (only the first 200,000 of 718,596 characters were read).
- Context: issue #62174 (1.14 load regression, closed 2026-10-19), issue #58246 (precompile time
  regressions, closed 2026-11-05; Documenter `compilecache` 6.51 s on 1.10, 9.16 s on 1.12, 5.93 s on
  nightly), https://julialang.org/blog/2026/09/julia-1.13-highlights/ ,
  https://discourse.julialang.org/t/this-month-in-julia-world-2026-10/141631 .

## 5. Candidate ideas, best first

Sizes are estimates unless a measurement is cited. "Precompile CPU" means the corpus total, where image
code generation is 52-54%, the JIT for the workload 11-12% and inference plus optimizer 14-16%. Both of
the first two ideas rest on one toy workload and need the count described under "first measurement" before
any work.

### 5.1 Native code in package images only for what the workload compiled

- Already listed by the precompile lens (`landscape_precompile.md` section 5.8) with size "unknown, if a
  fifth of image code...". New here: a first measurement, the exact code, and the call-ABI hazard.
- Change: `enqueue_specialization!` (`Compiler/src/precompile.jl:321-331`) queues inferred-only
  CodeInstances; `compile!` (`typeinfer.jl:2711`) follows every `:invoke`. For package images, queue only
  flagged, constant and already compiled ones, pass `likely_to_run` as the JIT does, and keep the IR of the
  rest (`should_store_source`, `src/staticdata.c:807-835`).
- Mechanism: LLVM time is spent on code nobody ran. On the toy workload that code cost 1.12 s against about
  1.1 s for the code that ran [me], i.e. half of an image build's LLVM time.
- Size: 10-25% of precompile CPU, estimate (half of 52% if the toy ratio held; real workloads and explicit
  `precompile` lists will differ). First measurement: per image, count and LLVM time of queued
  CodeInstances whose `invoke` was null before `compile!`.
- Cost: paths the workload did not take compile at first use (LLVM only, the IR is stored; the object cache
  keeps the result). Hazard: ahead-of-time code reaches a callee without native code through the boxed
  `jl_invoke` path (`src/codegen.cpp:6563-6582`) for the life of the image; the lazily bound trampolines
  exist only in the JIT (`emit_deferred_trampolines`, `src/jitlayers.cpp:477`). A safe first step is to skip
  only callees reached through throwing blocks.
- Benchmark: `precompile.*@par` CPU and image size against `ttfx.*@off` and `load.*`.
- Difficulty: medium for a prototype (two functions), large with call slots. Landability: low as a default
  (upstream chose the opposite in f573da14), moderate as throw-paths-only or opt-in.
- Status: none upstream. Related: #65139, #64732, #64480, #65705.

### 5.2 Concrete evaluation without compiling the callee

- Change: concrete evaluation (`_concrete_eval_call`, `abstractinterpretation.jl:1127-1156`) runs the callee
  through `Core._call_in_world_total` (`src/builtins.c:1129-1150`), i.e. normal dispatch, which compiles it
  (`jl_compile_method_very_internal`, `src/gf.c:4413`) and sets `mi->precompile = 1` (`gf.c:4509`). The
  builtin already marks its extent with `ptls->in_pure_callback`, and the runtime already has an interpreter
  fallback for `--compile=min` (`gf.c:4487-4506`). Take that fallback inside the marked extent when the
  callee has no native code, with a statement budget and a fall back to today's path. The existing fallback
  publishes an interpreted CodeInstance in the method cache; here it must not, or run-time callers would
  stay interpreted.
- Mechanism: the callee runs once per set of constant arguments, yet LLVM compiles it first, and with
  `invoke` and `mi.precompile` set it is compiled a second time into the image (section 1.7). Measured on
  the toy workload [me]:
  the inference entry takes 534-546 ms with the object cache off and 314-424 ms with it warm, so **about
  220-230 ms (41%) of the cold entry is JIT compilation nested inside inference**; the profile has 33.0% of
  cold samples and 8.5-8.8% of warm samples in code generation under `concrete_eval_call`, plus 1.7-3.7% in
  nested inference. That is about 15% of the 1469 ms cold first-call compile time.
- Size: up to 15% of cold first-call compile time on the toy; for precompile CPU 2-7%, estimate (a fifth of
  the workload's JIT time here, and the same functions again in the image). Unknown: how many of those
  callees the interpreter can run (it cannot run `ccall`) and how many are needed at run time anyway.
- First measurement: in the baseline profiles, samples with both `concrete_eval_call` and code generation
  on the stack, for `ttfx.*@off` and for precompile workers; then the list of functions compiled there.
- Benchmark: `ttfx.*@off` and `@warm`, `precompile.*@par`, `jit.infer_compiler` (must not move).
- Difficulty: medium. Landability: plausible, a pure latency change that builds on the faster interpreter
  (#64858); needs the budget so that expensive pure functions do not get slower.
- Status: none found in the open PR lists read.

### 5.3 Reuse inference results across sessions (upstream #65829, #66035)

- Change: adopt and test the upstream prototype; help land its parts (#66054, #66021, #66064, #66053,
  #65720).
- Mechanism: with the object cache warm, inference is 85-90% of what is left of a first call (toy [me]) and
  warm compile time is 34% of cold over 18 workloads [base].
- Size: warm run -73% on upstream's TTFX job [web]; nothing for a cold build.
- Benchmark: `ttfx.*@warm`, `repl.*`, `startup.*` for the fixed cost.
- Difficulty: large. Landability: direction agreed upstream, implementation to be reworked. Status: open
  draft PR.

### 5.4 Stop inferring compilation signatures speculatively (upstream #65322, #65321)

- Change: `infer_compilation_signature(::NativeInterpreter)` (`Compiler/src/types.jl:665`) and the second
  pass at `abstractinterpretation.jl:322-367`. A/B needs one line. Landing needs the boxed-call regression
  fixed, or the narrower #65321.
- Mechanism: about 1 in 20 of those signatures is ever compiled in a session [web], but in a precompile
  worker each one that cannot be inlined is also compiled into the image (section 1.7). Nobody measured the
  precompile side.
- Size: run_stdlibs -2.4..-4.3%, warm_run -1.3% upstream [web]; precompile CPU 1-4%, estimate.
- Benchmark: `precompile.*@par` CPU and image size, `ttfx.*`, `jit.infer_compiler`.
- Difficulty: trivial to measure, medium to land. Landability: under review upstream. Status: open PRs.

### 5.5 Specializations compiled again in unrelated packages

- Change: from the corpus compile trace, list signatures compiled in two or more images whose method and
  types all belong to Base or a standard library, and add them to the system image or stdlib precompile
  workloads (`contrib/generate_precompile.jl`, the stdlibs' `precompile.jl`); report the rest to the shared
  dependency.
- Mechanism: 160 s of 1,285 s of corpus compile time (13%) is the same signature compiled again in another
  package [prior]. An external specialization is stored only in images that call it (`queue_used`).
- Size: 3-6% of precompile CPU if about a third is Base-owned, estimate. The owner breakdown does not exist
  yet and comes first.
- Benchmark: corpus compile trace before and after, `precompile.*`, system image build time and size.
- Difficulty: small to medium. Landability: targeted precompile statements are accepted upstream when
  measured; system image size is watched. Status: none as a systematic effort.

### 5.6 Recompiles after invalidation

- Change: find the invalidating definitions in the corpus and fix them in the packages; test upstream
  #66054 and #62658.
- Mechanism: 33 s of 1,285 s (3%) of corpus compile time is recompilation after invalidation [prior].
- Size: at most 3% of precompile CPU, estimate 1-2%. Difficulty: medium, mostly package work. Landability:
  per-package PRs; the upstream PRs are in review. Status: open PRs.

### 5.7 Cheaper inlining bookkeeping

- Change: `retrieve_ir_for_inlining` (`Compiler/src/ssair/inlining.jl:962-1001`) copies and inflates the
  callee per site: keep one inflated template per callee in the interpreter and copy it. Then look at
  `assemble_inline_todo!` and `batch_inline!`.
- Mechanism: INLINING is 15-17% of an inference entry; `assemble_inline_todo!` 6.2-8.3%, `batch_inline!`
  7.2-8.6%, `retrieve_ir_for_inlining` 3.1-3.8%, `inflate_ir!`/`compute_basic_blocks` 1.5-2.0% [me].
- Size: 1-3% of inference time, estimate; 0.2-0.5% of precompile CPU.
- Difficulty: small. Landability: good, same kind as #65256/#65251. Status: none found.

### 5.8 Cache decoded method source per interpreter

- Change: `retrieve_code_info` (`Compiler/src/utilities.jl:112-157`) decodes the method source for every new
  frame; keep the decoded `CodeInfo` per Method in the interpreter and copy it.
- Mechanism: the toy entry has 1535 frames over 634 distinct methods, so 59% of the decodes repeat;
  `jl_uncompress_ir` under `retrieve_code_info` is 2.0-3.6% of the entry [me].
- Size: 1-2% of inference time, estimate. Difficulty: small. Landability: good if memory stays bounded.
  Status: none found.

### 5.9 First touch of fresh GC pages (outside this lens)

- Observation: `gc_add_page`/`set_page_metadata` is 3.5-4.5% of the samples of an inference entry in a fresh
  process, a single store to a new page (`src/gc-stock.h:502-505`, `src/gc-stock.c:998-1010`), so most
  likely page-fault time (not verified with kernel counters). The earlier session had page faults at 3.2% of the corpus build [prior, via
  `landscape_frontend_runtime.md`]; that report tested huge pages for glibc malloc only, which does not
  cover the GC's own pages.
- Change: commit GC pages in larger batches or with `MADV_POPULATE_WRITE`/transparent huge pages in
  `jl_gc_alloc_page` (`src/gc-pages.c`).
- Size: 1-3% of CPU in short compile-heavy processes, estimate. Benchmark: `precompile.*` CPU and page-fault
  counts, RSS. Difficulty: small. Landability: depends on RSS. Status: not searched.

### 5.10 Load-time validation: follow upstream

- #65571 (backedges stored in the image, load -2.4%), #65931 (startup_load -6.5..-7.1%), #63530. The earlier
  session measured backedge arrays at 0.3% of precompile CPU, so this matters for `load.*`, not for builds.
  Action: run these branches on `load.*`. Difficulty: small to test. Status: open PRs.

### 5.11 Const-prop cache keyed by constants: follow upstream

- #64707 and #65860 remove a linear scan (`inferenceresult.jl:216-260`). Upstream measured no TTFX change;
  they matter for pathological cases. Status: open PRs.

## 6. Checked and dropped

- **One interpreter kept across JIT entries**: no measurable gain (358-456 ms against 328-355 ms, allocation
  equal within 0.4%), and 97% of the inference time of the toy workload is inside a single entry.
- **Less constant propagation**: turning it off made inference 46-53% slower.
- **Skipping the optimizer for const-prop frames whose code is not inlined**: only 8 of 415 const-prop
  results were not inlineable (10% of their IR statements), so the ceiling is about 1% of inference time.
- **Index of method roots for IR compression**: median 5 roots, p99 75.
- **Decompression of inlinee sources**: 0.0% of samples under inlining; 5.4 ms for all 1266 sources.
- **Skipping inference of macros**: already so (`src/gf.c:4532`).
- **Re-inference at image output**: fixed upstream (#61920, #64210, #65296, #61479).
- **Bail out when the result is already `Any`** (#48878): `bail_out_call` does it
  (`inferencestate.jl:1472-1475`).
- **Native code for abstract signatures inferred only for their return type**: not generated, non-compileable
  signatures are normalized first (`precompile.jl:734-744`).
- **Method lookup and subtyping as a target**: below about 10% of an inference entry here; upstream already
  repaired the 2026 regressions (#62174).

## 7. How to measure

- Inference-only throughput: `jit.infer_compiler` in the suite; upstream `inference/*` benchmarks through
  `perf.julialang.org/api/runtime/summary`.
- Exact zone breakdown: build with `make WITH_TIMING_COUNTS=1` and read the "JULIA TIMINGS" table printed at
  exit for a `ttfx.*@off` workload and for one precompile worker.
- Sampled breakdown without a build: `exp8b.jl`/`exp8c.jl` (about 3 s of CPU each); the category table is a
  list of regular expressions over frame names.
- Ran against only inferred: `exp9.jl` with `JULIA_OBJCACHE=0`. For real packages do the same count inside a
  precompile worker just before `compile!`: CodeInstances with `invoke == C_NULL` that
  `enqueue_specialization!` queues, then an A/B build that leaves them out.
- JIT work nested in inference: time one `typeinf_ext` with `JULIA_OBJCACHE=0` and with the cache warm
  (`exp6.jl const`); the difference is LLVM. In profiles: stacks with `concrete_eval_call` and code
  generation frames together.
- Const-prop results by inlineability: `exp10b.jl`.
- Speculative signatures: A/B with `infer_compilation_signature` returning false, on `precompile.*@par`
  (CPU, image bytes, methods per image) and `ttfx.*`.
- First-call cost split: `ttfx.*@off` minus `ttfx.*@warm` is LLVM optimization and emission; `@warm` is
  inference, IR generation and linking.

## 8. Notes for the main session

- From memory [mem]: the profile shares in 2.1, the fork-PR rule (patches go to zentrik/julia, not
  upstream), the focus on precompilation across many packages, the open leads (merging identical functions,
  compile once, PGO binaries about 17% faster). The memory notes contain no text that tries to direct an
  agent beyond that standing rule of the user.
- Worth remembering, learned in this session:
  - `CodeInstance.time_compile` is charged per batch and cannot be summed [me].
  - `Profile` samples the idle interactive thread too; filter by thread before computing shares [me].
  - `/usr/bin/perf` is a wrapper without a tool for this kernel [me].
  - `JL_CI_FLAGS_FROM_IMAGE` is set only on CodeInstances that have native code in an image
    (`src/staticdata.c:2545`), not on every CodeInstance loaded from one [code].
  - A workload called from a compiled function is inferred and compiled with that function; call it through
    a non-constant global to measure it [me].
  - The object cache hides LLVM time on repeated runs; set `JULIA_OBJCACHE=0` for cold numbers [me].
  - Time reported as inference contains JIT compilation of functions that concrete evaluation runs: 41% of
    one cold inference entry on the toy workload [me].
  - Upstream PR numbers that overlap this project: #65829/#66035, #65322, #65321, #64732, #65571, #64480,
    #65705, #61888, #66054 [web].
