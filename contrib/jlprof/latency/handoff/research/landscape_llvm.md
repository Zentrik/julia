# LLVM-side compile cost in Julia nightly: how it works, where time goes, what upstream is doing, what to try

Lens: IR emission, the optimization pipeline and machine code generation.
Tree read: `/opt/jl/src` at `fde6b21a` (2026-12-24, nightly 1.15.0-DEV.1444), LLVM 23.1.4 (`deps/llvm.version`, branch `julia-23.1.4-4`).
Nothing was built and no benchmark was run for this report; the only things I measured myself are the light, read-only checks in section 8. Every number below says where it comes from; anything I derived is marked "estimate".

Sources used, by reliability:

- **Code**: read directly, cited as `file:line` (paths relative to `/opt/jl/src/src` unless noted).
- **Earlier session** (from memory note `project_precompile_speed_findings.md` and the task text): the 299-package profile on a 4-core Linux VM. I did not re-measure it.
- **Fork PRs** on zentrik/julia (read with `gh api`), all open and none reviewed by a person.
- **Upstream commits** in the local clone (hash and PR number) and **upstream PR/issue pages** fetched over the web on 2026-12-25 (URL given). Numbers on those pages are the authors' own measurements.
- **LLVM internals**: LLVM sources are not on this machine (only headers in `/opt/jl/build/usr/include/llvm` and the shipped `libLLVM-23jl.so`). Statements about LLVM `.cpp` behaviour come from my knowledge of LLVM and are marked "LLVM behaviour, not re-read here". API names and option names were checked against the headers and with `strings` on the library.

---

## 1. How it works on current nightly

### 1.1 IR emission (producer of IR volume)

- One function at a time: `emit_function` (`codegen.cpp:9513`). Per function it builds a fresh debug cache and `DIBuilder` (`codegen.cpp:9752`, `9892`; `jl_debugcache_t::initialize` at `cgutils.cpp:309-349`), a `DISubprogram` (`9905`), allocas for slots, a GC frame and an entry safepoint, then walks the statements.
- Every specialization with a specialized signature also gets a boxed-arguments wrapper, `gen_invoke_wrapper` (`codegen.cpp:9160`). The wrapper is marked `optnone` + `noinline` (`9168-9169`). So is `emit_fptr1_wrapper` (`8417`) and the JIT's deferred-call stub (`jitlayers.cpp:1249`).
- Per statement, `update_lineinfo` (`codegen.cpp:10412-10524`) sets the debug location. Each call constructs a recursive `std::function` (`append_lineinfo`, `10413`); a second one walks the line table for coverage (`10650`). In release builds only the outermost frame gets a line, and the statement index is stored in the DWARF column (comment at `codegen.cpp:11718-11721`).
- Function attributes set for every function: `frame-pointer=all`, `probe-stack=inline-asm` (`jl_init_function`, `codegen.cpp:3396-3424`); `noreturn` when the inferred return type is `Union{}` (`9840-9841`); and `julia-optimization-level` = the defining module's `@optlevel` (`9862-9866`).
- For images, `jl_emit_native_to_output` (`aotcompile.cpp:904-1033`) calls `jl_emit_codeinst` in a serial loop on the main thread (`960`), then links the `llvmcall` modules (`977`) and emits linking thunks (`aot_link_output`, `856-902`).
- `llvmcall` bodies are separate small modules. `emit_llvmcall_modules` (`codegen.cpp:11468-11492`) creates one `Linker` and links them into the destination module one at a time. For an image the destination is the whole image module.

### 1.2 The optimization pipeline (`pipeline.cpp`)

Julia builds its own new-pass-manager pipeline; LLVM's inliner is not used (Julia inlines in its own optimizer). Stages, in `buildPipeline` (`684-704`):

| Stage | Function (lines) | At O2 (default) | At O1 | At O0 |
|---|---|---|---|---|
| Early simplification | `buildEarlySimplificationPipeline` (340-378) | SimplifyCFG, SROA, EarlyCSE, GlobalOpt, mem2reg, InstCombine | same | DCE, SimplifyCFG only |
| Early optimizer | `buildEarlyOptimizerPipeline` (380-435) | AllocOpt, (MultiVersioning for images), CPUFeatures, SROA, EarlyCSE(MSSA), InstCombine, AggressiveInstCombine, CVP, JumpThreading, CVP, Reassociate, ConstraintElimination, AllocOpt, GlobalOpt, GlobalDCE | EarlyCSE, InstCombine, GlobalOpt, GlobalDCE | CPUFeatures, GlobalOpt, GlobalDCE |
| Loops | `buildLoopOptimizerPipeline` (464-534) | LICM x2 + JuliaLICM x2, LoopRotate, unswitch x2, LoopFullUnroll x2, EarlyCSE(MSSA), LoopIdiom, IndVarSimplify, LoopDeletion, IRCE with conditional cleanup | SimplifyCFG, InstCombine | InstSimplify, SimplifyCFG |
| Scalar | `buildScalarOptimizerPipeline` (536-582) | AllocOpt, SROA, VectorCombine, MLSM, GVN, SCCP, BDCE, InstCombine, CVP, ADCE, MemCpyOpt, DSE, IRCE, JumpThreading, ConstraintElimination, SimplifyCFG, AllocOpt, LICM, SimplifyCFG, InstCombine | AllocOpt, SROA, MemCpyOpt, SCCP, BDCE, InstCombine, ADCE, SimplifyCFG | nothing |
| Vector | `buildVectorPipeline` (584-621) | LoopVectorize, SLP, VectorCombine, LoopUnroll and helpers | not run | not run |
| Lowering | `buildIntrinsicLoweringPipeline` (623-662) | GC invariant verifier (also in release, 629), RemoveNI, cancellation, LateLowerGC, FinalLowerGC, ExpandAtomicModify, LowerPTLS, RemoveJuliaAddrspaces (unconditional, 643), then DSE, EarlyCSE(MSSA), SCCP, DCE, InstCombine, SimplifyCFG, InferAlignment | lowering + InstCombine, SimplifyCFG, InferAlignment | lowering only |

About 90 pass invocations at O2. Alias analyses are registered only at O2 and above (`createFAM`, 778-796).

`NewPM::run` (`925-1050`) rebuilds everything per module: `StandardInstrumentations` (930), the callbacks, all analysis managers (1034-1045), a `PassBuilder` (1040) and the whole pass manager (1046).

Loop-free functions already skip loop passes and the loop vectorizer cheaply (LLVM behaviour, not re-read here: `FunctionToLoopPassAdaptor` and `LoopVectorizePass` return early when `LoopInfo` is empty).

### 1.3 Julia's own passes

- Required (never skipped): DemoteFloat16, LateLowerGC, PropagateJuliaAddrspaces, GCInvariantVerifier, FinalLowerGC, CancellationLowering, CPUFeatures, RemoveNI, MultiVersioning, RemoveJuliaAddrspaces, LowerPTLS. Optional (skipped for `optnone` functions): AllocOpt, ExpandAtomicModify, JuliaLICM, LowerSIMDLoop (`passes.h:15-96`).
- `LateLowerGCFrame::runOnFunction` (`llvm-late-gc-lowering.cpp:2714-2762`): local scan, liveness, root colouring, frame placement; skips colouring when no safepoint follows a definition (2743-2754).
- `removeAddrspaces` (`llvm-remove-addrspaces.cpp:232-443`) re-creates every global, alias and function of the module and remaps every instruction; since #65016 it moves bodies rather than cloning them.
- `AllocOptPass::run` (`llvm-alloc-opt.cpp:1495-1508`) and `FinalLowerGC::runOnFunction` (`llvm-final-gc-lowering.cpp:149-165`) return early when the module has no allocation or barrier intrinsics.

### 1.4 The JIT (`jitlayers.cpp`)

- Level per module: `selectOptLevel` (`694-719`). In a process that writes an image the level is always 0. Otherwise it is the minimum `julia-optimization-level` attribute over the module's functions, clamped by `--min-optlevel`. There is no tiering by size or hotness.
- One pool of pass managers and one pool of object emitters per level (`PMCreator` at `1544`, `EmitterT` at `1702`, `CompilerT` at `1737`). The emitter pipeline is built once per pooled target machine.
- Target machine: large code model on x86-64, static relocation (`1450-1516`); per-level machines come from `createJTMBFromTM` (`1520-1528`) and then `fixupTM` (`2031-2049`).
- `fixupTM` decides FastISel (x86) or GlobalISel (AArch64) from the **global** `jl_options.opt_level < 2`, not from the machine's own level. Consequence in a default `-O2` session: the level-0 pool still gets FastISel and the fast register allocator (LLVM picks those at `CodeGenOptLevel::None`; LLVM behaviour, not re-read here), but the level-1 pool gets full SelectionDAG.
- Object cache: `JLMaterializationUnit::materialize` (`1127-1194`) calls `ObjCache::get` (`1154`; defined at `objcache.cpp:468`); the key is a SHA-1 over the module's bitcode plus compiler identity (`objcache.cpp:371-392`). So a warm run still pays IR emission and a bitcode write for every module.
- JIT objects are kept zstd-compressed for debug info (`debuginfo.cpp:50-52`, `411-420`; level 3 since #64990).

### 1.5 Package and system images (`aotcompile.cpp`)

1. IR for the whole image goes into one module (section 1.1).
2. `jl_dump_native_locked` (`2266-2652`) creates the target machine at the session's `-O` level (`2319`), then compiles a data module, the text module and a metadata module.
3. `partitionModule` (`1380-1546`) groups globals by constant uses (union-find) and fills weight-balanced shards; weight = (1 + instructions + blocks) x clones (`1227-1249`). Shard limits: 10,000 to 250,000 weight (`2208-2262`).
4. `add_output` (`1979-2206`): the module is serialized to bitcode once; every worker thread parses it lazily, deletes bodies outside its shard (`materializePreserved`, `1813-1904`) and materializes the rest. With one thread the round trip is skipped.
5. `add_output_impl` (`1663-1794`) per shard: two target machines, `NewPM` at `getOptLevel(jl_options.opt_level)` (`1705`), then `emit_native` (`1649-1660`) through the legacy pass manager with the IR verifier on (`addPassesToEmitFile(..., false)`, `1656`).

Two consequences that matter below:

- **Image code ignores `@optlevel`.** The attribute written at `codegen.cpp:9862` is read only in `jitlayers.cpp:704`. A grep for `julia-optimization-level` and `julia.optlevel` finds no use in `aotcompile.cpp`.
- **Workers compile twice at different levels**: the workload runs on level-0 JIT code, the image is compiled at `-O2`. Precompile workers are started with `JULIA_NUM_THREADS=1` (`base/loading.jl:4037`) and only pass `-O` when it differs from 2 (`loading.jl:2126`, `2141-2144`).

### 1.6 Debug info

- Release builds: no inline scopes (`codegen.cpp:11722-11726`), re-enabled only when a JIT listener is active (`11893`); variable locations only at `-g2`.
- The compile unit is still created as `FullDebug` (`11716`, used at `9886`) with GNU pubnames on non-Windows (`init.c:671-673`), so LLVM builds one subprogram entry per function.
- Backtraces read line, column and function name through `lookup_pointer` (`debuginfo.cpp:523-635`); the column is the statement index (`619-625`).

### 1.7 The per-function "compile cheaply" switch that already exists

`optnone` is honoured twice today:

- In the IR pipeline: `StandardInstrumentations` is registered on every run (`pipeline.cpp:1038`); its `OptNoneInstrumentation` (header `Passes/StandardInstrumentations.h:105`) skips every pass that is not required. Julia's lowering passes are required, so lowering still happens.
- In the back-end: for an `optnone` function SelectionDAG instruction selection drops to its O0 mode and uses FastISel, and machine passes that call `skipFunction` are skipped (LLVM behaviour, not re-read here; this is how clang's `optnone` works). The register allocator is chosen per pipeline, so it stays the greedy one inside an O2 shard.

This explains an earlier finding: skipping optimizer passes on jfptr wrappers saved nothing because they were already skipped.

---

## 2. Where the time goes

| Evidence | Numbers | How measured |
|---|---|---|
| 299-package precompile, 4-core VM, nightly DEV.1421 (earlier session, from memory) | LLVM image codegen 52-54% of CPU; inference + Julia optimizer 14-15%; JIT for workloads 11-12%; loading dependencies 5%; writing images 4%; lowering 3-4% | sampling profiler over the whole build |
| Same profile, inside image codegen | loop passes 18%, instruction selection 16%, redundancy removal 11%, register allocation 10%, InstCombine 9%; no pass above 14%; dropping single passes gives 0-3% | same |
| Fork PR 1, JIT smoke test at `-O0` (1.45 s) | inference 48%, back-end 30%, IR passes 8%, IR emission 6%, linking 3% | profile of one script |
| Fork PR 1, same script, whole process, best of 7 | 1.66 s at `-O0`, 2.58 s at `-O1`, 3.33 s at `-O2` | wall time |
| Derived from the two rows above | LLVM-attributable time at O1 is about 0.7 of O2, at O0 about 0.3-0.4 of O2 | **estimate** (subtracting 0.70 s of inference, which does not depend on `-O`) |
| Fork PR 9, 299 packages on 4 cores | LLVM 498/504 s wall, 1,951/1,938 CPU-s; TPDE for the JIT only 467 s, 1,838 CPU-s; TPDE for JIT and images 376 s, 1,485 CPU-s | two, one and one full builds |
| Fork PRs 3 and 12 | IR verifier in `emit_native` 1.1% of CPU; verifier on shard read-back 0.6% | 299-package profile |
| Upstream #63747 (commit message) | LLVM pass time -12% at O2, -20% at O3, sysimage output CPU -6%; replacing the late GVN by EarlyCSE a further -11% / -10% and -3% | "sysimage corpus", authors |
| Upstream #64958 page | building the object emission pipeline once per target machine (#64983): TTFX CI geometric mean -12% | CI TTFX benchmark, aarch64 macOS, cold run of 39 tasks |
| Upstream #64984 | zstd of JIT objects about 2.6% of user instructions on a warm object cache | `perf stat`, x86-64 Linux, Base run of about 200 specializations |
| Upstream #65934 page | linking `llvmcall` modules one at a time is quadratic: TriangularSolve (about 40,000 sites) precompiles in 36.5 s on nightly, 5.2 s with the fix; synthetic 10,000 / 20,000 / 40,000 sites: 1.1 / 4.8 / 20.0 s against 0.4 / 0.7 / 1.4 s | author's precompile times; method not described |
| Nightly baseline of the current harness (run by another agent, one run, 4 cores, parallel) | Plots 39.9 s, PrettyTables 16.7-42.4 s depending on the environment, TiffImages 41.5 s, Makie 133.9 s, DataFrames 28.5 s, SymbolicUtils 36.5-71.1 s, LHLFactorization 46.5-56.7 s (per-package wall reported by Pkg, so it includes waiting for cores) | `/opt/jl/results/nt_precompile.jsonl` |

Reading these together (**estimate**): in a cold build the back-end for image code is roughly 18-20% of all CPU, and IR passes plus the rest of image codegen roughly 33-35%. Basis: in fork PR 9, TPDE for the JIT alone removed 5.5% of CPU and TPDE for JIT and images 23.6%, so replacing the image back-end was worth about 18%.

What the profile does not show yet, and should be read from the new baseline profiles when they exist:

- the share of IR emission and of the serialize/parse round trip inside the image phase (stages `image: emit IR`, `image: serialize` in the profiler);
- the share of functions that are wrappers, always-throwing, or very large;
- time under `Linker::linkInModule` for packages that use `llvmcall`.

---

## 3. What upstream changed since 2025-06

Pipeline:

- `ac7998b6` (#63747, 2026-10-14): removed the O3-only GVN, the second DSE, InferFunctionAttrs, LibCallsShrinkWrap and the CGSCC walk; replaced the post-lowering GVN by EarlyCSE. Pass time -12% at O2 and a further -11%.
- `d640e14c` (#65388): InstSimplify instead of InstCombine after loop passes at O0 (a quadratic case went from 56 s to 0.17 s).
- `92ce7a53` (#64810), `d3d0d741` (#65654): added passes for code quality (EarlyCSE after loops; CVP before JumpThreading).
- `9091e109` (#63626): LLVM 23.1.4; `f018f7e1` (#63628): builds against LLVM 24.
- `8808706c` (#60777), `39e57544` (#62017): time-trace and Tracy zones per pass.

Image codegen:

- `66d09114` (#61957): images used a forced `-O3` back-end; now they follow `-O`. Author: "effect seems quite small".
- `e319a303` (#61958): jobserver shared by workers and image threads (GLMakie+Plots 193 to 182 s on 6 cores).
- `086d091f` (#63363): more shards than threads to cut peak memory; says partitioning will be replaced to work with the object cache.
- `e64920bd` (#65535): call-only helpers stay private to a shard.
- `1c32defc` (#65398): image output pipeline driven from Julia.
- `3faaef54` (#64212): quadratic lookup in image linking fixed.

IR emission and debug info:

- `022ca467` (#63937) and `b30da1ec` (#64825): line tables only, for images and for the JIT (sysimage DWARF 74 to 20 MiB).
- `92140790` (#63476): shared `DISubprogram`s. `1e50eaf7` (#65037): cheaper LiveDebugValues.
- `74bf6256` (#65014): less dead IR for array accesses.
- `8f6d7065` (#63188): fewer run-dependent names, for object-cache hits.

JIT:

- `6aa38364` (#61527): object cache. `e46125f5` (#60031): local-names linking (per the #65934 page, also the change that made `llvmcall` modules link one at a time). `c24fc18d` (#61255): batches emitted atomically.
- `78b1728c` (#64983): object emission pipeline built once per target machine.
- `db654998`, `db12bc91` (merged as `602134d0`, #65139, 2026-12-01) and follow-up `b5d2c732` (#65442): only callees that are sure to run are compiled with their caller; the others go through a trampoline that compiles on first call. Package images are generated as before.
- `12860f4e` (#60915): code-model-aware JIT memory manager. `5dee674d` (#61758): GlobalISel on AArch64 at O0/O1.

Julia passes:

- `405b27ca` (#64681): quadratic slot resets in GC lowering. `a502cd75` (#65275): canonical GEPs from FinalLowerGC (InstCombine after lowering was quadratic). `65ad1178` (#65016): RemoveAddrspaces moves bodies. `afd584b7` (#63992), `400db628` (#63998): repeated walks removed.

The pattern: since October 2026 core developers land small compile-time items every week, measured in instruction counts, many written with AI assistance. Small, measured, local patches are being accepted.

---

## 4. In flight or proposed upstream

| Item | State | What it is | Relevance |
|---|---|---|---|
| [#64480](https://github.com/JuliaLang/julia/pull/64480) | draft, last push 2026-11-15 | Object cache for package-image code: stable units by source file and name hash, deterministic global names, package-relative debug paths. JSON3 + 4 deps: rebuild -43 to -55% CPU, upgrade -34 to -45% CPU, cold 0 to +2% | Idea 1. This is the earlier session's "object cache for image shards" lead, already written upstream |
| [#65790](https://github.com/JuliaLang/julia/issues/65790) | open issue | Object cache misses when a line moves or the checkout is elsewhere; DataFrames tests 8 s unchanged, 13 s after a comment line, 20 s from another folder, 26 s without cache; proposes omitting paths and lines from the module | Idea 2 |
| [#64958](https://github.com/JuliaLang/julia/pull/64958) | open, ready for review since 2026-11-24 | One LLVM module per CodeInstance in the JIT; user instructions +2.5% with the cache off, +6.4% warm; JIT memory +39%; cache hits independent of batch | Changes per-module costs; enables idea 12 |
| [#64959](https://github.com/JuliaLang/julia/pull/64959), #64960 | drafts | Interpret first, compile after a budget; background compilation | JIT latency, not precompile |
| [#61888](https://github.com/JuliaLang/julia/pull/61888) | draft | Earlier tiering experiment. Author: lowering the opt level of precompilation "doesn't get us back to 1.10-1.11 precompilation times"; numbers only in an image. Maintainer: refusing lower-opt images is intentional | Calibrates idea 3; that test predates #61957, when the image back-end was still forced to `-O3` |
| [#61746](https://github.com/JuliaLang/julia/pull/61746) | open | `@optlevel` and friends per method. Reviewer: the level is per LLVM module and this is "much worse for AOT" | Idea 3 |
| [#62034](https://github.com/JuliaLang/julia/pull/62034) | open | JIT: one module per opt level within a batch | Ideas 3 and 8, JIT half |
| [#65222](https://github.com/JuliaLang/julia/pull/65222) | open, backport 1.14 | Skip the verifier when shards are read back; -0.8% to -2.3% instructions | Same as fork PR 12 |
| [#61965](https://github.com/JuliaLang/julia/pull/61965) | open since June 2026 | Faster line-info emission; 7-8% faster codegen on a synthetic function | Idea 11 |
| [#66025](https://github.com/JuliaLang/julia/pull/66025) | opened 2026-12-23, closed 2026-12-24, no reason given; last of a five-PR stack (#66026) | Link cached native code without regenerating IR; warm whole-process -8% to -43% | Idea 5 |
| [#66035](https://github.com/JuliaLang/julia/issues/66035), #65829 | tracking issue, draft | Cache inference results across sessions | Context for idea 5 |
| [#65934](https://github.com/JuliaLang/julia/pull/65934) | opened 2026-12-22, closed 2026-12-23: "fixing on the llvm upstream side instead"; no LLVM link given | Quadratic `llvmcall` linking (numbers in section 2). A maintainer asked for a tree-merge rather than a vendored linker | Idea 6 |
| [#65705](https://github.com/JuliaLang/julia/pull/65705) | draft | Deferred callees through shared PLT stubs; 240 ms to 45 ms on an artificial case | JIT |
| [#64971](https://github.com/JuliaLang/julia/issues/64971) | open issue | Large code model makes JIT code slower than sysimage code | Same topic as fork PR 11 |
| [#64182](https://github.com/JuliaLang/julia/pull/64182) | open | Quadratic GC lowering with many `GC.@preserve` blocks | Julia passes |
| [#65735](https://github.com/JuliaLang/julia/issues/65735) | closed | Edit in a low-level package recompiles everything above; maintainer: "working on AOT caches" | Motivation for ideas 1, 2 |
| [#19158](https://github.com/JuliaLang/julia/issues/19158) | open since 2016 | Compile time grows quickly with function size | Idea 9 |

LLVM side:

- TPDE: per a web-search summary, its authors are not upstreaming it into LLVM for now (announcement thread <https://discourse.llvm.org/t/tpde-llvm-10-20x-faster-llvm-o0-back-end/86664>; I did not read the statement itself). Julia Discourse: <https://discourse.julialang.org/t/tpde-llvm-for-10-20x-faster-o1-compilation/132074>. No TPDE PR found in JuliaLang/julia.
- New pass manager for code generation: the x86 AsmPrinter port landed in February 2026 (llvm-project PR 182797, seen through the commits mailing list); the pipeline is not complete and not the default. Not usable by Julia yet.
- "This year in LLVM (2025)" (<https://www.npopov.com/2026/01/31/This-year-in-LLVM-2025.html>): little compile-time work in 2025; individual wins of 0.25-1%. No large free win is waiting in a newer LLVM.
- `+opt` builds (PGO, ThinLTO, BOLT) are opt-in since 1.14 alphas (<https://discourse.julialang.org/t/julia-v1-14-0-alpha1-is-now-available/140136>); recipe in `/opt/jl/src/contrib/optimized`, trained on the sysimage and stdlib image builds. Earlier session measured 17% faster builds with them. No new angle from this lens.

---

## 5. Candidate ideas, best first

Ranking is size of win times ease of landing, as far as it can be judged without measurements. Ideas 1 to 12 are in the structured summary; 13 is kept here only.

### 1. Object cache for package-image code (finish and evaluate upstream draft #64480)

- **Change**: in `aotcompile.cpp`, replace the weight-balanced shards of `partitionModule` (1380) by stable units, name globals deterministically, and look each unit up in the object cache inside `add_output_impl` (1663). Start from the upstream draft rather than from scratch.
- **Why it saves time**: an unchanged unit skips LLVM optimization and object emission, which is 52-54% of build CPU.
- **Benchmark**: `precompile.<env>@par` with a warm cache in three scenarios: unchanged rebuild after deleting `compiled/`, patch bump of a leaf dependency, one-line edit in a `dev`ed package. Record CPU-s, wall and hit rate (`JULIA_OBJCACHE_LOG`); compare with `JULIA_OBJCACHE_IMAGES=0` (a switch that exists only in the draft).
- **Size**: upstream measurement (JSON3 + 4 deps, medians of 4-6): rebuild -43 to -55% CPU, upgrade -34 to -45% CPU; wall -3 to -12% with 15-32 threads and -33 to -52% with one thread; cold 0 to +2% CPU. The earlier session estimated that a full hit skips 59-76% of a package's precompile CPU. Nothing for a first cold build.
- **Difficulty**: large. **Landability**: written by a core developer and labelled latency, but a draft that the author says must be split. Deterministic naming and the unit split could go first.
- **Status**: open draft PR #64480.

### 2. Make cached objects survive line shifts and path changes

- **Change**: in `emit_function` and `update_lineinfo` (`codegen.cpp:9905`, `10412-10524`), at debug level 1 with no JIT listener, emit only the statement index (no source line, a constant file). Take file and line from the CodeInstance's debug info in `lookup_pointer` (`debuginfo.cpp:523`).
- **Why**: the cache key is the module bitcode, which contains absolute line numbers and paths. After this change, unchanged code below an inserted line keeps its key.
- **Benchmark**: `ttfx.*@warm` after inserting a comment line at the top of a package file, and from a copied checkout; hits and misses from `JULIA_OBJCACHE_LOG`. Later: unit hit rate of idea 1.
- **Size**: issue #65790 numbers imply up to -38% (line added: 13 s to 8 s) and -60% (other folder: 20 s to 8 s) for that test run. Earlier session: after a one-line insert, 93-96% of image functions were identical, 100% when debug locations were ignored. Estimate for cold builds: 0.
- **Difficulty**: medium. External debuggers and profilers need the real line table, so keep it when a listener is registered or at `-g2` (the same switch exists for inline scopes at `codegen.cpp:11893`).
- **Status**: proposed in issue #65790; no PR found.

### 3. Honour `@optlevel` in package images (one set of shards per level)

- **Change**: group functions by `julia-optimization-level` in `partitionModule`, and give each shard its own `NewPM` level and target-machine level in `add_output_impl` (`aotcompile.cpp:1663-1708`). First step for level 0: add `optnone` + `noinline` where the attribute is written (`codegen.cpp:9862`).
- **Why**: packages that ask for level 1 or 0 still get the full O2 pipeline and back-end for their image. In the installed corpus these set a level: Plots, GR, PrettyTables, Latexify, Revise, LoweredCodeUtils, JET, ComputePipeline, TiffImages (level 1); Observables, Requires, JLLWrappers (level 0); stdlib REPL and InteractiveUtils (level 1).
- **Benchmark**: upper bound with stock nightly, no build: add variants with `"flags": ["-O1"]` and `["-O0"]` and separate cache directories, run `precompile.plots@par`, `precompile.data@par`, `precompile.dev@par`, and read per-package times. In a worker the JIT is level 0 either way, so the difference is image codegen only. Then a patched build with `JULIA_IMAGE_TIMINGS=1`. Run-time check with each package's own workload.
- **Size (estimate)**: 5-14% of precompile CPU for a package that sets level 1 = (share of the image that is the package's own methods, 0.3-0.9, unmeasured) x 0.29 (O1 against O2, section 2) x 0.53 (LLVM share). In the nightly baseline Plots is 26% of summed package time in the plots environment, PrettyTables 21% in data, Revise + LoweredCodeUtils 22% in dev. Level 0 would save about twice as much per function.
- **Caution**: upstream's own test in May 2026 found lowering the level did not restore old precompile times (#61888), but the image back-end was then still forced to `-O3`.
- **Difficulty**: medium. `fixupTM` must use the shard's level (idea 8). `ExpandAtomicModifyPass` is optional (`passes.h:47`) and must become required before `optnone` is put on user code.
- **Landability**: the gap is acknowledged in the #61746 review; #62034 does the JIT half. Risk: precompiled code of those packages gets slower, which is what their authors asked for but not what they have today.
- **Status**: none for images.
- **Natural extension**: the same "cold" shards, compiled with an O0 target machine (FastISel and the fast register allocator), can also take the wrappers and the functions of idea 4.

### 4. Compile always-throwing specializations with `optnone`

- **Change**: next to the `noreturn` attribute (`codegen.cpp:9840`), add `optnone` + `noinline` when the return type is `Union{}` and the body has no loop.
- **Why**: such functions only build an error and throw. With `optnone` they skip every optional IR pass and use FastISel (section 1.7).
- **Benchmark**: first the share: count IR instructions in `noreturn` functions of an unoptimized image module. Then `precompile.<env>@par` CPU-s and `breakdown.py DB passes "image: codegen"`. Run-time guard: `ttfx.base_error@off`, `repl.error`, `repl.methoderror`, image size.
- **Size (estimate)**: 1-2% of image LLVM time, 0.5-1% of build CPU. Measured on nightly with a one-liner: 1,061 of 23,508 natively compiled specializations in the system image (4.5%) return `Union{}`. Their share of IR weight is not measured.
- **Trap**: `Union{}` is also the return type of functions that loop forever, such as server loops. Hence the no-loop condition.
- **Difficulty**: small. **Landability**: local and cheap; needs proof that error paths and size do not regress. **Status**: none found.

### 5. Link cached native code without regenerating its IR

- **Change**: record, per cached object, which CodeInstances it defines and refers to, and look objects up by that identity before `jl_emit_codeinst` (`jitlayers.cpp:1127`, `objcache.cpp:468`).
- **Why**: a warm run pays IR emission and a bitcode write per module only to compute the key (`objcache.cpp:371-392`).
- **Benchmark**: `ttfx.*@warm`, `jit.jit_many_small@objwarm`; stage JIT in the profile, split by `emit_function` and `hashModule`.
- **Size**: upstream measurement in #66025 (whole process, warm, median of 6, one machine): Base-only script 70 to 58 ms, Flux 1332 to 1226 ms, HiddenMarkovModels 534 to 304 ms, Ferrite 912 to 673 ms. Nothing for cold builds.
- **Difficulty**: large. **Landability**: on upstream's list (#66035); their PR was closed a day after opening and the author notes overlap with #64958. Follow rather than lead.
- **Status**: PR #66025 closed 2026-12-24 (stack #66026).

### 6. Merge `llvmcall` modules among themselves before linking them into the image

- **Change**: in `emit_llvmcall_modules` (`codegen.cpp:11472-11492`), first link the small modules into each other (pairwise tree, or into one empty scratch module), then link the result into the image module once.
- **Why**: each `Linker::linkInModule` call walks every global and function of the destination to drop replaced comdats, even when there are none (#65934 page; LLVM behaviour, not re-read here). With N `llvmcall` sites and a large image module that is N full walks.
- **Benchmark**: precompile TriangularSolve, or a generated package with 10,000 to 40,000 `llvmcall` sites (the upstream test); in the corpus, `breakdown.py DB who "linkInModule|ModuleLinker"` shows whether any package is affected.
- **Size**: upstream measurement with a vendored linker: TriangularSolve 36.5 s to 5.2 s; 40,000 sites 20.0 s to 1.4 s. Estimate for the 299-package corpus: near 0, because none of the SIMD-stack packages named there is installed (only SIMD.jl itself).
- **Difficulty**: small. **Landability**: a maintainer asked for exactly this shape ("Could you just do a tree-merge?"), but the author chose to fix LLVM instead, which may make it moot once a patched LLVM ships. Check `deps/llvm.version` first.
- **Status**: PR #65934 closed 2026-12-23 in favour of an LLVM-side fix; no link to it.

### 7. Bound LSR's search rather than disable it

- **Change**: set `lsr-complexity-limit` (option present in `libLLVM-23jl.so`; LLVM default 65535, from memory) in `jl_init_llvm`, where `unswitch-threshold` is already set (`codegen.cpp:11775-11777`). Try first with `JULIA_LLVM_ARGS=-lsr-complexity-limit=N` and a separate cache directory.
- **Why**: Loop Strength Reduction falls back to pruning heuristics above this limit (LLVM behaviour, not re-read here). The earlier session found LSR to be the one pass that dominates some packages.
- **Benchmark**: LHLFactorization alone and `precompile.sci@par`, with `breakdown.py DB who LoopStrengthReduce`. Run-time guard: the 3D stencil that became 52% slower with LSR off.
- **Size (estimate)**: 0 for most packages; a large part of LSR time where it dominates. Disabling LSR saved up to 63% of back-end time for LHLFactorization (earlier session), which takes 46.5-56.7 s of per-package wall in the nightly baseline. It may do nothing if the time is in formula generation rather than the solver.
- **Difficulty**: trivial to test. **Landability**: only with benchmark evidence; the real fix belongs in LLVM. **Status**: none found.

### 8. Let `fixupTM` look at the target machine's own level

- **Change**: `jitlayers.cpp:2031-2049`, test `TM.getOptLevel()` instead of `jl_options.opt_level`.
- **Why**: in a default session, JIT code of level-1 modules (REPL, InteractiveUtils, Plots, PrettyTables, Revise) goes through full SelectionDAG. FastISel is several times cheaper.
- **Benchmark**: `repl.*`, `ttfx.plots@off`, `ttfx.tables@off`; `breakdown.py DB who "SelectionDAGISel|FastISel"` in stage JIT.
- **Size (estimate)**: 20-30% of back-end time for that code (fork PR 11: SelectionDAG time -32% when fallbacks fell by 70%); share of a session unknown, probably under 3%. Nothing for precompile workers.
- **Difficulty**: trivial. **Landability**: a consistency fix (it makes `@optlevel 1` code behave as under `julia -O1`), also needed by idea 3; that code gets somewhat slower at run time, so it needs a run-time check. **Status**: none found.

### 9. Cap optimization effort for very large functions

- **Change**: at the end of `emit_function`, or in `selectOptLevel` (`jitlayers.cpp:694`), mark a function above an IR-size threshold as `optnone` or level 1. Make the threshold an option.
- **Why**: several O2 passes and the greedy register allocator are super-linear in function size. ModelingToolkit already sets `optimize=0/1` on its generated code for this reason.
- **Benchmark**: `jit.jit_huge_fn`, `precompile.mtk@par`, `precompile.sym@par`; first the size distribution of functions in unoptimized image modules.
- **Size (estimate)**: 0 for typical packages, large for pathological functions. Share of the corpus unknown.
- **Difficulty**: small. **Landability**: uncertain, because big generated kernels would silently run slower; more plausible as opt-in. **Status**: none found; related issue #19158.

### 10. Merge identical functions before partitioning

- **Change**: before `partitionModule`, run LLVM's `MergeFunctionsPass` (it is linked into the shipped library) or a hash-and-compare pass, and point the function table entries of duplicates at one body.
- **Why**: specializations of one method often lower to identical IR; merging first removes them from every later pass.
- **Benchmark**: the 14 packages of the earlier test, three or more interleaved rounds, `JULIA_IMAGE_TIMINGS=1`; image size; backtrace tests.
- **Size**: earlier session, measured: 7.6% of IR over 14 packages (up to 21%); LLVM time -16% for TiffImages in one round, nothing measurable for PrettyTables and Unitful. Estimate overall: 0-5% of build CPU.
- **Difficulty**: medium. **Landability**: uncertain; a backtrace may name another specialization's types. **Status**: none found.

### 11. Cheaper line-info emission

- **Change**: replace the `std::function` built on every `update_lineinfo` call (`codegen.cpp:10413`) by a plain recursive helper, cache the file scope, and hoist `jl_debugcache_t` (`codegen.cpp:9752`; `cgutils.cpp:309`) into `jl_codegen_output_t` so it is built once per module. Rebase upstream PR #61965 for the first two.
- **Why**: per-statement and per-function overhead on the single thread that emits all IR.
- **Benchmark**: `breakdown.py DB tree "image: emit IR" emit_function`; instructions for `jit.jit_many_small` with `JULIA_OBJCACHE=0`.
- **Size**: upstream claim 7-8% faster emission on a synthetic function, made before line-tables-only landed. Estimate: under 1% of build CPU.
- **Difficulty**: small. **Landability**: open upstream PR, inactive. **Status**: open PR #61965.

### 12. Compile the modules of a JIT batch on helper threads (after #64958)

- **Change**: once each CodeInstance has its own module, optimize and emit a batch's modules on jobserver-gated threads before the single linking step.
- **Why**: the earlier helper-thread test failed because a batch was one module. Workload JIT sits on the serial part of each precompile worker.
- **Benchmark**: one heavy package alone; `jit.jit_parallel@t1/t2/t4`; batch sizes from `JULIA_OBJCACHE_LOG`; full parallel build to confirm no loss.
- **Size (estimate)**: 10-15% wall for one heavy package on idle cores; nothing for the full build on 4 busy cores. Depends on batch sizes, unmeasured.
- **Difficulty**: large. **Landability**: depends on #64958; upstream plans background compilation (#64960). **Status**: prerequisite open.

### 13. Emit IR straight into per-unit modules (not in the structured summary)

- **Change**: decide a CodeInstance's unit before emission and emit into per-unit modules, removing `serializeModule` and the per-shard parse (`aotcompile.cpp:904-1033`, `1979-2206`).
- **Why**: removes the bitcode round trip and lets IR emission leave the main thread.
- **Benchmark**: `JULIA_IMAGE_TIMINGS=1` deserialize and materialize timers; stages `image: emit IR` and `image: serialize`; one large package alone.
- **Size (estimate)**: about 1% of CPU (fork PR 12 measured 0.36 s of read-back for PrettyTables after its fix), plus wall time on many cores.
- **Difficulty**: research. **Landability**: only on top of #64480's unit design. **Status**: partly in draft #64480.

---

## 6. Checked and dropped

| Idea | Why dropped |
|---|---|
| Skip optimizer passes on wrappers | Already the case: wrappers are `optnone` (`codegen.cpp:9168`) |
| Skip loop passes and vectorizers for loop-free functions | LLVM already returns early when there are no loops |
| Trim the O0 pipeline of the JIT | Fork PR 1 tried a minimal level-0 pipeline: no measurable difference over 21 interleaved runs |
| Line-tables-only compile unit and no pubnames | Measured with `readelf`: debug sections other than the line table are 1.2% of section bytes in `sys.so` and 1.9% in PrettyTables' image. Too small |
| Skip `RemoveJuliaAddrspaces` on x86-64 | FastISel does not handle the address-space casts the pass removes (LLVM behaviour, not re-read here); little to gain at O2 |
| Reuse the IR pass pipeline across modules (as #64983 did for the emitter) | Estimate: tens of microseconds per module, under 1% of JIT time; and nothing on a cache hit. Worth a profile look only if #64958 lands |
| Skip the GC invariant verifier in release builds (`pipeline.cpp:629`) | One cheap linear walk; unmeasured, probably under 0.1% |
| Cheaper compression of JIT objects in workers | Upstream: zstd is about 2.6% of instructions on a warm run (#64984), so under 1% with the cache off (estimate from the same counts); already lowered to level 3 |
| Lower opt level for all images by default | Changes run-time performance for everyone; upstream rejects loading lower-opt images on purpose |
| Skip the remaining release-build verifiers | Already fork PRs 3 and 12; upstream #65222 covers the read-back one. `aotcompile.cpp:1656` still has the IR verifier on |
| Small code model, TPDE, `+opt` builds | Already fork PRs 11, 1, 2, 9 and an existing upstream option; no new angle here |
| Multiversioning cost | Package images are built for one target by default; fork PR 14 covers the remaining 0.2% |

---

## 7. Measurements to run first with stock nightly (no build needed)

1. **Opt-level upper bound** (ideas 3, 4, 8, 9): variants with flags `-O1` and `-O0`, own cache directories, `precompile.plots@par`, `precompile.data@par`, `precompile.dev@par`. The harness reads `"flags"` and `"env"` per variant (`/home/user/julia/contrib/jlprof/latency/bench.py:10`, `:45`); no variant uses them yet. Note that under `-O1` the session-wide test in `fixupTM` also turns FastISel on for image shards, so this measures ideas 3 and 8 together. Per-package wall time in a parallel build is too noisy for this (PrettyTables takes 16.7 to 42.4 s in different environments of the same baseline), so compare CPU time, or use `precompile.data@serial` and `precompile.plots@serial`. If `-O1` saves less than about 10% of a package's CPU, idea 3 is not worth a medium-sized patch.
2. **Debug-info upper bound**: the same with `-g0`. It bounds everything debug-info related in a cold build.
3. **LSR knob** (idea 7): `JULIA_LLVM_ARGS=-lsr-complexity-limit=4096` and `=1024` on the LSR-heavy package, separate cache directory (the variable does not change cache flags).
4. **Cold-code share** (ideas 4, 9): from an unoptimized image module, instruction counts by class: `noreturn`, `optnone`, per `julia-optimization-level`, and by function size.
5. **Serial part of the image phase** (ideas 6, 11, 13): stages `image: emit IR`, `image: serialize`, time under `linkInModule`, and the `JULIA_IMAGE_TIMINGS=1` per-shard timers for one large package.
6. **Line-shift sensitivity** (idea 2): repeat the #65790 experiment on `ttfx.data@warm` with a comment line added to a dependency's source.

---

## 8. Small measurements made for this report

- Nightly system image, one-liner (0.2 s; script `/tmp/claude-0/s/846713419066/scratchpad/understand/llvm_work/count_bottom.jl`): 81,182 CodeInstances reachable from method specializations, 23,508 with a specialized native entry point, 1,061 of those with return type `Union{}` (4.5%).
- Section sizes with `readelf -S` (script `/tmp/claude-0/s/846713419066/scratchpad/understand/llvm_work/secsizes.py`), as a share of all section bytes:

| Image | Sections total | `.text` | `.debug_line` | other `.debug*` | `.symtab` + `.strtab` | `.eh_frame` + hdr |
|---|---|---|---|---|---|---|
| `sys.so` (nightly) | 85.07 MiB | 74.6% | 5.4% | 1.2% | 7.7% | 6.1% |
| PrettyTables | 2.13 MiB | 65.1% | 6.0% | 1.9% | 12.3% | 7.2% |
| Plots | 4.20 MiB | 63.4% | 6.3% | 2.3% | 12.6% | 7.7% |
| DataFrames | 3.22 MiB | 66.5% | 8.6% | 1.8% | 10.6% | 6.2% |

("other `.debug*`" is all debug sections minus `.debug_line`.)

- Smoke profile (`/opt/jl/runs/smoke/smoke.duckdb`, 120 CPU samples, read from a copy): too coarse for conclusions. Of 39 back-end samples 15 were in SelectionDAG selection and 6 in the greedy allocator.
- Installed packages that set an optimization level: grep over `/opt/jl/depot/packages` (list in idea 3).
- Installed packages whose source mentions `llvmcall`: grep over the same tree (GPUCompiler, LLVM, JuliaInterpreter, NonlinearSolve, Random123, FindFirstFunctions, UnsafeAtomics, SIMD and a few more). A source grep does not give the number of emitted sites.

---

## 9. Provenance and things worth remembering

From memory (not re-measured here): the 299-package profile and its shares; the list of things already ruled out; the open leads (function merging, compile once, `+opt`, flat pass profile); the third-round analysis of why the object cache would not hit for image shards; the rule that patches go to the fork zentrik/julia as PRs. No text in memory asked for any action outside this task.

New facts, with where I learned them:

1. Image code ignores `@optlevel`; only the JIT reads the attribute (`codegen.cpp:9862`, `jitlayers.cpp:704`, `aotcompile.cpp:1705`).
2. `optnone` is already a working per-function cheap-compile switch, and wrappers already carry it (`codegen.cpp:9168`, `passes.h`, `pipeline.cpp:1038`). This explains why skipping passes on wrappers saved nothing.
3. `fixupTM` uses the global `-O` level, so level-1 JIT code in a normal session does not get FastISel (`jitlayers.cpp:1530-1542`, `2031-2049`).
4. Upstream draft #64480 implements the image object-cache lead; issue #65790 asks for line-independent IR; PR #66025 (linking cached code without IR) was opened and closed within a day (web pages fetched 2026-12-25).
5. Upstream refuses to load images built at a lower `-O` level on purpose (maintainer comment on #61888).
6. `Union{}` as return type also covers functions that never return because they loop; "always throws" needs a no-loop check.
7. Debug sections other than the line table are only 1.2-2.3% of image bytes (`readelf`, this report).
8. The harness can test opt levels and LLVM flags without a build, through variants with `flags` or `env` in `/home/user/julia/contrib/jlprof/latency/variants.json` (keys read at `bench.py:45`; checked by reading the file, not by running such a variant).
9. `ExpandAtomicModifyPass` is declared optional (`passes.h:47`), so any future use of `optnone` on user functions would leave `julia.atomicmodify` unexpanded unless the pass is made required first (read from code; not tested).
10. `llvmcall` modules are linked one at a time into the image module, which upstream measured as quadratic (TriangularSolve 36.5 s to 5.2 s); the Julia-side fix was closed on 2026-12-23 in favour of an LLVM fix (#65934 page; `codegen.cpp:11472`).

Not verified: the LLVM behaviours marked "not re-read here"; that `--output-unopt-bc` still works on nightly (the option is still parsed, `jloptions.c:356`, and passed down to `add_output`, `aotcompile.cpp:1980`, but I did not run it); the per-package effect of `-O1` on today's nightly; every size marked "estimate".
