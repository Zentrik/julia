# Landscape: precompilation throughput (building package images)

Lens: `base/precompilation.jl`, `base/loading.jl` (`compilecache`, `create_expr_cache`), the worker
process, `src/aotcompile.cpp`, `src/staticdata.c`, `src/precompile.c`, cache variants, upstream work.
Tree read: `/opt/jl/src` at `fde6b21a` (nightly 1.15.0-DEV.1444, LLVM 23). Written 2026-12-25.

Nothing in this report was timed by me. The machine was busy, so I only read code, read git history,
searched the web and ran light scripts (`nm`, `objdump`, one Julia one-liner, two small Python scripts
over existing result files). Every number carries a source tag:

- **[M]** memory notes of the repository "zentrik/julia" (measured by an earlier Claude session on a
  4-core VM, nightly 1.15.0-DEV.1421, unless stated).
- **[T]** transcript of that earlier session (`/tmp/claude-0/s/846713419066/scratchpad/prev_session/pages/`),
  same machine, eBPF stack sampler.
- **[U]** upstream commit message or PR text (their machine, their method, as stated there).
- **[B]** the orchestrator's baseline `/opt/jl/results/nt_precompile.jsonl` (official nightly, 4 cores,
  ONE repetition per benchmark, cold caches, empty object cache).
- **[C]** a check I ran this session (what and how is listed in section 9).
- **[E]** my estimate, derived by arithmetic from the tagged numbers. Not measured.

---

## 1. How it works on current nightly

### 1.1 Driver (parent process)

- `do_precompile` (`base/precompilation.jl:3417`). Default number of concurrent workers is
  `min(EFFECTIVE_CPU_THREADS + 1, 16)` (`:3455-3456`; Windows: half the threads + 1), overridden by
  `JULIA_NUM_PRECOMPILE_TASKS` (`:3457`). On the 4-core machine: 5 workers.
- Jobserver (`:10-34`, set up at `:3536-3553`): a named POSIX semaphore whose name is exported to the
  workers through `ENV["JULIA_PRECOMPILE_JOBSERVER"]` (`:23`). Budget `EFFECTIVE_CPU_THREADS + 1` tokens
  (`JULIA_PRECOMPILE_THREADS` overrides; `:3549`). It is created only if more than one task is allowed
  and `JULIA_IMAGE_THREADS` is not set alone (`:3547`). On 4 cores: 5 tokens.
- One Julia task per (package, config) in `spawn_precompile_tasks!` (`:2800-3059`). A task waits for
  the events of ALL its dependencies (`:2841-2846`), then takes a slot by priority (`:2894`).
  The slot comes from `WorkerLimiter` (`:36-63`, `_acquire_slot` `:110-122`) and includes one jobserver
  "baseline" token for the worker's whole life (`_jobserver_acquire_baseline`, `:75-96`: polling with
  `Base.sleep`, 5 ms doubling to 100 ms, timeout 240 s at `:68`).
- Priority = height of the chain of dependents weighted by a cost estimate
  (`precompile_cost_estimate` `:2718-2730`, `schedule_height!` `:2760-2771`). Priority only orders who
  gets a free slot. Once a worker runs, nothing gives it more CPU than its neighbours.
- The task calls `Base.compilecache` (`:2936` / `:2962`), with `--compiled-modules=strict` when the
  package has dependencies (`:2923-2927`), and releases the slot in `finally` (`:3024`). The per-package
  seconds that `precompilepkgs(timing=true)` prints are `@elapsed` around `compilecache`, so they start
  after the slot was granted and include any CPU contention while the worker ran [C].

### 1.2 `compilecache` and the worker launch

- `compilecache` (`base/loading.jl:4130-4279`) calls `create_expr_cache` (`:3978-4056`), which spawns
  `julia --output-ji <tmp.ji> --output-o <tmp.o> --output-incremental=yes --startup-file=no ...`
  (`:4033`) with `JULIA_NUM_THREADS=1` and `OPENBLAS_NUM_THREADS=1` (`:4037`); the program arrives
  over stdin. The driver passes "preresolved" package tables so the worker does not walk the
  environment again (`:2843-2926`, upstream #64834).
- After the worker exits the PARENT parses the cache header (`:4200`), links the object archive to a
  shared library with lld (`Linking.link_image`, `:4205-4208`, zstd-compressed debug sections per
  `base/linking.jl:131-132`), checksums the `.so` (`:4211-4226`), renames both files into place
  (`:4244`, `:4258`) and prunes old cache files (`:4265`, at most `MAX_NUM_PRECOMPILE_FILES = 10` per
  package, `:4128`). Only then do dependents start.

### 1.3 Life of one worker (the order matters for every overlap idea)

1. **Start, load dependencies.** `include_package_for_output` (`base/loading.jl:3867-3932`) loads every
   dependency image (`_include_from_serialized`, `:1575-1640`; time summed by
   `_precompile_dep_load_ns`, `:3258-3288`).
2. **Include the package**: parsing, lowering, macro expansion, top-level evaluation, type inference,
   and the precompile workload. Code that runs goes through the JIT at **O0** because
   `selectOptLevel` forces O0 whenever output is being generated (`src/jitlayers.cpp:694-719`). Callees
   that might not run are compiled lazily, also during the workload (upstream #65139, f573da14). The
   JIT's object cache (LMDB, shared by all workers) serves repeats (`src/objcache.cpp`).
3. **Output**, driven from Julia since #65398: `jl_write_compiler_output` (`src/precompile.c:282`)
   calls `Compiler.write_compiler_output` (`Compiler/src/precompile.jl:683-731`):
   1. `wait_and_disable_finalizers` (`:672-679`): two GC runs (`:674-675`).
   2. `collect_and_infer_code` (`:494`, body `:345-459`): decides which CodeInstances go in the image.
      What goes in is everything that was inferred, not what the JIT compiled (commit f573da14 says so
      in its message).
   3. `create_native` (`:543-559`) -> `jl_create_native_impl` (`src/aotcompile.cpp:669`): emits LLVM
      IR for all of it into ONE module. Serial.
   4. `serialize_heap` (`:609-623`) -> `jl_serialize_heap` (`src/precompile.c:148`) ->
      `jl_create_system_image` (`src/staticdata.c:3677-3790`). Serial, GC off. It reads the tables of
      global-variable slots and external functions from the native code description
      (`src/staticdata.c:3266-3274`). Heap compression runs only with `--compress-sysimage`
      (`:3776-3788`), which is off by default [C].
   5. `write_image!` (`:633-667`) -> `jl_write_image` (`src/precompile.c:225-275`): writes the heap to
      the `.ji` first (`:239-249`), and only THEN calls `jl_dump_native` (`:264`).
4. **`jl_dump_native_locked`** (`src/aotcompile.cpp:2266-2652`), where about half of all CPU goes:
   - `multiversioning_preannotate` (`:2417`), then `add_output` (`:1979-2206`).
   - Thread count: `compute_image_thread_count` (`:2225-2252`; `JULIA_IMAGE_THREADS` wins). Shard count:
     `compute_image_shard_count` (`:2254-2262`) with `jl_image_max_shard_weight = 250000` and
     `jl_image_min_shard_weight = 10000` (`:2208-2209`). A small module takes a one-thread fast path with
     no bitcode round trip (`:2020-2046`).
   - `partitionModule` (`:1380-1546`, called `:2057`) balances function weights (`getFunctionWeight`,
     `:1227-1249`) over the shards. `serializeModule` (`:1797-1805`, called `:2061`) writes the WHOLE
     module to bitcode once; the original is freed (`:2065`).
   - Each shard thread (`:2094-2128`) lazily re-reads the whole bitcode, keeps its own functions
     (`materializePreserved`, `:1813-1904`), fixes up variables (`construct_vars`, `:1907`), then
     `add_output_impl` (`:1663-1794`) runs the optimization pipeline and `emit_native` (`:1649-1660`).
     The optimization level is one global value for every shard:
     `NewPM optimizer{..., getOptLevel(jl_options.opt_level), options}` (`:1705`) and the target machine
     level at `:2319`.
   - Thread pool: starts with the baseline thread plus whatever tokens `sem_trywait` gets
     (`:2146-2155`), then polls for more with `uv_sleep(100)` (`:2159-2177`); a thread gives its token
     back only when no shard is left (`:2132-2142`). Token grants ignore package priority
     (`JobserverClient`, `:71-144`).
   - Objects are written into an archive (`WRITE_ARCHIVE`, `:2627-2650`).
5. **Exit**: `src/jlapi.c:1218-1239` -> `jl_atexit_hook` (`src/init.c:280-369`: finalizers, libuv
   shutdown, `jl_teardown_codegen` at `:365`) -> loader `exit` (`cli/loader_exe.c:122-125`).

### 1.4 Cache variants

- `CacheFlags` (`base/loading.jl:2070-2126`): pkgimages on/off, debug level, check-bounds, inline, opt
  level, coverage. The cache file name hashes project path, environment, sysimage, julia binary, cache
  flags, CPU target and preferences (`:4085-4111`).
- The loader accepts a cache built with a HIGHER opt or debug level than requested, everything else
  must match (`src/staticdata_utils.c:606-612`) [C].
- `Pkg.test` on nightly no longer forces `--check-bounds=yes`, and coverage runs reuse plain images
  (`can_use_plain_coverage_cache`, `:2169-2174`). The classic "tests build a second set of images" cost
  is gone on nightly [C, code reading].
- Default flags on the official nightly: `-C native -g1`, sysimage compression off, package images are
  single-target [C].
- Build ids are random per build (`src/module.c:621`), and images refer to their dependencies by
  offset, so a rebuilt dependency always forces its dependents to rebuild, even if nothing changed.

---

## 2. Where the time goes

### 2.1 Whole build, CPU shares [T]

299 packages, 673 images, 4 cores, nightly DEV.1421 plus fork PRs 3-8, 521 s wall, 2090 core-seconds,
cores 95% busy. Shares of all core time:

| Phase | Share | Core-s |
|---|---|---|
| Image code generation in LLVM (shards) | 52.3% | 1091 |
| Type inference + Julia optimizer | 14.5% | 302 |
| JIT for the workload (O0) | 11.1% | 231 |
| Loading dependencies | 4.7% | 99 |
| Lowering + macros | 3.4% | 72 |
| Heap serialization | 2.6% | 54 |
| Running workload code | 2.4% | 50 |
| Process start/exit | 2.1% | 45 |
| Emitting LLVM IR (`create_native`) | 1.8% | 37 |
| Idle | 5% | |

Inside the 1091 core-s of image code generation [T]: machine code generation 530 s, IR optimization
492 s, module split and IO 52 s. No single pass is above 14%; removing any one pass gave 0-3% [M].
Bitcode round trip 2.6% of all CPU, of which 13.1 s was the verifier on re-read (removed by fork
PR 14 / upstream #65222) [T]. Link step 0.4% [T]. Top 10 images = 41% of CPU [T].

### 2.2 One package: what is serial [E from T]

Everything except the shards runs on one thread. From the shares above, a typical image is about 47%
serial CPU (deps 5, lowering 3.4, inference 14.5, JIT 11.1, run 2.4, IR 1.8, serialize 2.6, split
prep about 1.5, start/exit 2.1, link 0.4) and 52% parallel shard work. Memory says the same from a
direct measurement: "building one heavy package is about 68% serial" in wall time [M].

Upstream's own table agrees [U, e319a303 / #61958, 6-core M2, `precompilepkgs(timing=true)`]:
Plots 24.9 s total = 17.3 s include (3.5 s deps, 12.4 s compile) + 7.6 s image generation;
Makie 80.0 s = 56.0 s include + 24.0 s image generation; GLMakie 39.3 s = 26.8 s + 12.5 s.
So image generation is about 30% of a big package's wall time once it has cores, and the serial
"include" part is 70%.

### 2.3 Two regimes, and the benchmarks sit in the second [B, C]

- **Saturated**: the 299-package build keeps 4 cores 95% busy [T]. Only saving CPU helps.
- **Chain-bound**: every per-environment benchmark in the orchestrator's baseline. I computed, from
  the per-package seconds in the baseline file and each environment's `Manifest.toml`, the longest
  dependency chain by summed package seconds [C]:

| Benchmark | Wall s | CPU s | Busy cores | Longest chain (s) | Chain / wall |
|---|---|---|---|---|---|
| precompile.jump@par | 76.1 | 158.5 | 2.08 | Parsers 12.4 -> JSON 8.7 -> MathOptInterface 40.9 -> JuMP 12.1 | 99% |
| precompile.data@par | 54.5 | 161.3 | 2.96 | StringManipulation 3.8 -> PrettyTables 20.5 -> DataFrames 28.5 | 98% |
| precompile.web@par | 59.9 | 150.8 | 2.52 | Reseau 22.8 -> HTTP 36.0 | 99% |
| precompile.plots@par | 72.8 | 175.6 | 2.41 | Parsers 19.5 -> JSON 9.1 -> GR 2.0 -> Plots 39.9 | 98% |
| precompile.makie@par | 246.7 | 577.8 | 2.34 | Parsers 31.5 -> JSON 22.8 -> Makie 133.9 -> CairoMakie 32.9 | 90% |
| precompile.ad@par | 37.5 | 83.8 | 2.24 | MacroTools 2.7 -> IRTools 13.8 -> Zygote 20.4 | 98% |
| precompile.flux@par | 170.9 | 394.4 | 2.31 | LLVM 16.2 -> JuliaIR 44.9 -> GPUCompiler 27.7 -> KernelAbstractions 21.3 -> NNlib 10.2 -> MLUtils 4.6 -> Flux 40.7 | 98% |
| precompile.sym@par | 115.3 | 249.1 | 2.16 | StaticArrays 8.7 -> Graphs 1.9 -> SymbolicUtils 36.5 -> SymbolicLimits 16.7 -> Symbolics 46.6 | 97% |
| precompile.ode@par | 327.7 | 880.5 | 2.69 | LHLFactorization 56.7 -> LinearSolve 42.0 -> NonlinearSolveFirstOrder 46.6 -> NonlinearSolve 62.1 -> ... -> OrdinaryDiffEqDefault 31.6 | 97% |
| precompile.sci@par | 187.7 | 507.0 | 2.70 | PureKLU 49.3 -> LinearSolve 31.4 -> NonlinearSolveFirstOrder 39.9 -> NonlinearSolve 54.2 | 93% |
| precompile.dev@par | 31.8 | 97.9 | 3.08 | Parsers 15.7 -> JSON 10.9 -> BenchmarkTools 3.9 | 98% |
| precompile.stats@par | 10.5 | 24.6 | 2.34 | MacroTools 2.4 -> Accessors 1.9 -> Roots 2.0 -> Distributions 2.5 | 92% |

  One chain of 2-9 packages is busy from start to end while 1-2 of the 4 cores idle on average.
  In this regime wall time falls only if (a) the serial part of a chain package gets shorter, (b) its
  shards get more threads sooner, or (c) links of the chain overlap. Saving CPU off the chain does
  nothing for wall time.

- **The chain itself is slowed by its neighbours** [B, C]. Same package, same version, different
  environment: Parsers v3.0.6 takes 11.6 s in the 12-image environment and 31.5 s in the 262-image
  one (12.4 / 13.9 / 15.7 / 19.5 s in between); JSON v1.14.0 takes 8.7 s (jump) and 22.8 s (makie);
  StaticArrays v1.9.26 4.8 s (ad) to 10.0 s (ode); LinearSolve v5.26.0 31.4 s (sci) to 42.0 s (ode).
  These seconds start after the slot was granted, so the difference is CPU contention while running:
  with 5 workers on 4 cores each holds one baseline token, which leaves ZERO spare tokens, so the
  chain's root compiles its shards on one thread and shares cores in its serial phases too. One
  repetition, so treat single values as plus or minus a few seconds.

### 2.4 Other measured facts that bound ideas

- JIT object-cache key hashing (`hashModule`): 18.2 s = 0.92% of all CPU [T]. The cache still pays
  for itself: without it PrettyTables builds about 15% slower, CSV the same [M].
- 369 images hold 57k functions plus 57k `jfptr_` wrappers = 12.8% of machine code; only about 30% of
  the wrapper code per image is duplicate [T].
- About 8% of code looks like repeats of the same function in other images; 133 JLL images cost
  48.7 s = 2.5% of the build [T].
- Functions with identical IR before optimization: 7.6% of IR over 14 packages, up to 21%; LLVM time
  fell 16% for TiffImages (one round), nothing measurable for PrettyTables and Unitful [M].
- Official `+opt` binaries (PGO + LTO + BOLT) of 1.14.0-rc1 build 224 packages about 17% faster: wall
  134.7 / 158.5 / 154.1 s normal against 121.3 / 126.3 / 124.9 s opt over three alternating rounds
  [M, T]. Upstream quotes "roughly 10%" [U, Discourse 1.14 alpha announcement].
- Image code and the object cache: with symbol counters normalized, an unchanged rebuild has 100%
  identical functions, one edited function 98-99.97%, a dependency patch bump 82-100%; a full hit
  would skip 59-76% of a package's precompile CPU [M].
- Scheduler replay for the Plots environment, wall saved at 4 / 8 / 16 / 32 cores [T]: image code
  generation twice as fast 23.0 / 13.9 / 7.7 / 5.2%; inference twice as fast 10.8 / 13.8 / 16.8 /
  17.4%; JIT twice as fast 10.0 / 13.0 / 15.2 / 15.7%; shard threads to the critical chain first
  6.7 / 3.4 / 1.0 / -0.1%; image compiled while the workload runs 20.2 / 18.8 / 15.7 / 10.3%
  (optimistic bound). A replay, not a real build.

---

## 3. What upstream changed since 2025-06 (local clone, `git log`, bodies read)

Scheduler and driver:
- e319a303 (#61958, 2026-06-19) jobserver shared by workers and shard threads. GLMakie+Plots cold
  build 193 s -> 182 s (about 6%) on a 6-core M2; Plots image generation 9.70 -> 7.60 s, Makie
  32.1 -> 23.95 s [U].
- 639e33fe (#63016, 2026-09-12) slots go to the package with the tallest chain of dependents.
- 5f084519 (#62586), 5b8ad62e (#63317), f2bedcd6 (#63327): cheaper no-op runs, cache files the driver
  already validated are reused.
- e9afd2ce (#64834, 2026-11-25) driver hands workers preresolved package tables.
- 4e59e700 (#62568) `CACHE_FETCH_HOOK` (hook to fetch a cache instead of building).

Image pipeline:
- ad844508 (#61649, 2026-08-06) split images: heap in `.ji`, code in `.so`.
- 1c32defc (#65398, 2026-12-15) the output pipeline is driven from Julia (`Compiler/src/precompile.jl`).
- 086d091f (#63363, 2026-09-30) more shards than threads (10k / 250k weights); author says the
  partitioner is to be replaced for the object cache.
- e64920bd (#65535) call-only helpers private per shard; ecd377e0 (#65269) same code selected with and
  without native code; d93b1a32 (#65190) no `.so` for images without code; c1eb34c1 (#65296) each
  CodeInstance emitted once; 21a70e45 (#61479) compiled CodeInstances from other images are not
  inferred again; 3faaef54 (#64212) indexed lookup of equivalent CodeInstances.
- 66d09114 (#61957, 2026-06-26) package-image target machine level follows `-O` (was forced to
  aggressive); "effect seems quite small" [U].
- e584da7e (#64840, 2026-12-11) new image format (loading and relocation cheaper).

JIT inside workers:
- 602134d0 (#65139, 2026-12-01) callees that might not run are compiled on first call; with f573da14
  also while a package's workload runs. "Precompiling the corpus's environments takes 2.6% fewer
  instructions" [U].
- 6aa38364 (#61527, 2026-07-07) object cache for JIT code; 8f6d7065 (#63188), 36b5a7e6 (#64648),
  e46125f5 (#60031) make JIT and image code more alike (stable names, same TLS lowering, local names).
- 78b1728c (#64983) emission pipeline built once per target machine; b30da1ec (#64825) JIT emits only
  line tables in release builds; 1e50eaf7 (#65037), 65ad1178 (#65016), 74bf6256 (#65014), 00e90dcc
  (#65012): -1.5%, -1.5%, -1.0%, -0.2% instructions on upstream's corpus [U, per #64998].

Pipeline and build:
- d640e14c (#65388) InstSimplify instead of InstCombine after loop passes at `-O0`; d3d0d741 (#65654)
  CorrelatedValuePropagation before early JumpThreading.
- 1a192a03 (#63179, 2026-09-15) one flow for PGO + ThinLTO + BOLT builds (`contrib/optimized`).
- d1f1fc3e (#63642) zstd debug sections at link; 55cff6d8 (#64012) split images not checksummed on load.

---

## 4. In flight or proposed (web, fetched 2026-12-25)

- **Object cache for image code**: https://github.com/JuliaLang/julia/pull/64480 (draft). Units are
  functions hashed by source file and name into a power-of-two number of units that does not depend
  on the thread count. Their numbers for `Pkg.precompile()` of JSON3 + 4 dependencies, Ryzen 5950X,
  median of 4: cache off 4.80 s wall / 10.4 s CPU; rebuild 4.24 s (-12%) / 4.72 s (-54%); upgrade
  4.61 s (-4%) / 5.91 s (-43%); cold unchanged. After Parsers 2.8.7 -> 2.8.8, 28 of 39 units reused.
  Known weakness: units in an edited file miss because line numbers move
  (https://github.com/JuliaLang/julia/issues/65790).
- **Release the Julia heap before compiling**: https://github.com/JuliaLang/julia/pull/63531 (open,
  backport label for 1.14). New order: emit IR, serialize heap, run hooks, tear down the heap, then
  LLVM. Aim is peak memory. Any idea that keeps the heap alive during LLVM work runs against it.
- **Skip the verifier when shards re-read bitcode**: https://github.com/JuliaLang/julia/pull/65222
  (open): -0.8% instructions at 1 image thread, -2.3% at 128 [U]. Same as fork PR 14.
- **One LLVM module per CodeInstance in the JIT**: https://github.com/JuliaLang/julia/pull/64958 (open),
  stacked with experimental tiered execution (#64959, #64960). Costs +2.5% instructions without
  cache [U].
- **Tiered compilation**: https://github.com/JuliaLang/julia/pull/61888 (draft). The author wanted
  faster precompilation, then wrote "reducing the opt level of package precompilation doesn't get us
  back to 1.10-1.11 precompilation times ... kills this idea" and "not currently seeing speed
  improvement in precompiling GLMakie". No numbers in text (they were in an image). This is direct
  evidence against expecting much wall time from lower optimization levels.
- **Optimization level per method / per batch**: https://github.com/JuliaLang/julia/pull/61746 (open)
  and https://github.com/JuliaLang/julia/pull/62034 (open, JIT only). A maintainer notes the shared
  module flaw "is much worse for AOT"; another: "I guess we need to shard based on optimization level?".
- **Inference results cached across sessions**: https://github.com/JuliaLang/julia/pull/65829 (draft),
  tracking issue #66035. Cold precompile unchanged in their table.
- **Caches not shared between identical checkouts outside a depot**:
  https://github.com/JuliaLang/julia/issues/65717 (open).
- **Compressed `.ji`**: https://github.com/JuliaLang/julia/pull/64668 (open): 505 MB -> 108 MB, about
  6% more precompile CPU, loads 8-39% slower [U].
- Closed without merge: #62182 (shards sized by work and memory; Plots image generation 8.98 ->
  6.21 s; closed because the code generator is being reworked); #65503 (minimum shard weight 10k ->
  2.5k: "No improvement"); #62125 (debug level 0 for workload code: 181 -> 174 s for 316 packages,
  backtraces lost frames).
- Prebuilt caches from the registry:
  https://discourse.julialang.org/t/pre-built-binaries-via-the-registry/134515 (proposal only).
- Background precompilation: https://github.com/JuliaLang/julia/pull/62340.
- `+opt` builds: https://discourse.julialang.org/t/julia-v1-14-0-alpha1-is-now-available/140136
  (experimental, `juliaup add 1.14+opt`; no nightly variant found).
- JuliaCon 2026, "Why is compilation as slow as it is?" (G. Baraldi),
  https://pretalx.com/juliacon-2026/talk/PBYF33/ : the abstract says (pre)compilation time has
  regressed significantly since 1.10. No recording or numbers found.
- TPDE: only Discourse threads, no upstream PR found.

---

## 5. Candidate ideas

Ranking by my judgment of size times chance of working times ease (used in the structured summary):
5.1, 5.2, 5.3, 5.4, 5.5, 5.6, 5.7, 5.10, 5.9, 5.8, 5.11, 5.12. All sizes are estimates [E] unless
a source tag says otherwise. "Chain wall" means wall time of a chain-bound build (section 2.3).

### 5.1 Compile the image while the workload still runs, measured where it can show (fork PR 10, new angle)

- Change: fork PR 10 (`JULIA_IMAGE_EARLY`) already does it. The new point is where to measure:
  the earlier test used the saturated 299-package build and saw nothing [M]; every per-environment
  benchmark is chain-bound with 1-2 idle cores [B].
- Mechanism: shard work (about 30% of a chain package's wall) moves onto idle cores during the serial
  include phase.
- Size: 18% for single packages [M, measured]; replay 20.2% for the Plots environment at 4 cores
  [T, optimistic]. For `precompile.*@par`: 8-15% wall [E].
- Benchmark: `precompile.{plots,jump,web,data,makie}@par` with and without `JULIA_IMAGE_EARLY` on the
  fork build; also `@serial`; watch peak RSS.
- Difficulty: prototype exists; making it robust is large.
- Landability: low to medium. It keeps the heap alive during LLVM work, the opposite of #63531.
- Upstream: none.

### 5.2 Image code from the object cache (upstream draft #64480)

- Change: stable partition units and deterministic symbol names in `partitionModule`
  (`src/aotcompile.cpp:1380`), then a cache lookup around `add_output_impl` (`:1663`).
- Mechanism: an unchanged unit skips LLVM optimization and object emission.
- Size: rebuild -54% CPU / -12% wall, upgrade -43% CPU / -4% wall on a 5-package example [U]; bound
  59-76% of a package's precompile CPU on a full hit [M]. Cold builds: zero.
- Benchmark: missing today. Add "warm object cache" runs: (a) wipe `compiled`, keep the cache,
  rebuild; (b) bump one mid-level dependency; (c) add one line at the top of a package's largest file.
  The harness currently wipes the object cache before every precompile run
  (`/home/user/julia/contrib/jlprof/latency/bench.py:137-138`).
- Difficulty: large (a draft exists). Our possible contribution: corpus evaluation, and the line-shift
  miss (#65790).
- Landability: high, it is the maintainers' own direction.
- Upstream: open draft.

### 5.3 Profile-guided, link-time-optimized builds as the default, trained on package builds

- Change: `contrib/optimized` (stage1, workload, stage2, bolt). Today's training workload is the
  system image and stdlib image builds; add a package corpus.
- Mechanism: the compiler itself (LLVM, inference, runtime) runs faster.
- Size: 17% wall on 224 packages [M, measured on official 1.14.0-rc1 `+opt`]; upstream says about 10%.
  A wider training set: a few percent more [E, unmeasured].
- Benchmark: all `precompile.*`, `load.*`, `ttfx.*` with an `+opt` build of the same commit.
- Difficulty: medium (build infrastructure, long builds).
- Landability: exists upstream as experimental; default-on is the release managers' decision.
- Upstream: landed as experimental (#63179, JuliaCI/julia-buildkite#666).

### 5.4 Give the critical chain the CPU, not only the slot (new evidence)

- Change: in `spawn_precompile_tasks!` (`base/precompilation.jl:2894-2962`) start workers whose
  schedule height is far below the current maximum at lower OS priority (`nice`), and let the
  top-priority worker take shard threads without tokens or reserve tokens for it
  (`add_output`, `src/aotcompile.cpp:2146-2177`; `JobserverClient` `:71-144`).
- Mechanism: section 2.3: the chain's packages run 1.6-2.7 times longer when 4 other workers share 4
  cores, because slots are prioritized but CPU and tokens are not.
- Size: replay 6.7% / 3.4% / 1.0% / -0.1% at 4 / 8 / 16 / 32 cores for shard threads alone [T]. With
  serial phases included: 3-7% of chain wall on 4 cores [E]. Not more, because the first phase is
  also bounded by total work: for plots the dependencies need at least about 25 s on 4 cores against
  30.6 s today [E]. Zero on the saturated corpus build (replay: perfect priorities gain nothing [M]).
- Benchmark: `precompile.{makie,plots,dev}@par`; watch the Parsers and JSON seconds. Free pre-test:
  run with `JULIA_NUM_PRECOMPILE_TASKS=3` and see whether Parsers drops toward 12 s and wall falls.
- Difficulty: small for a Linux prototype, medium for all platforms.
- Landability: plausible, extends #61958 and #63016 by the same author.
- Upstream: none found.

### 5.5 Overlap the serial output steps

- Change: start `multiversioning_preannotate`, `partitionModule` and `serializeModule`
  (`src/aotcompile.cpp:2417`, `:2057`, `:2061`) on a helper thread right after `create_native`, while
  the main thread runs `serialize_heap` (`Compiler/src/precompile.jl:683-731`). Stronger variant: start
  shards then too.
- Mechanism: two serial steps that do not need each other's results run side by side. The heap
  checksum is only needed by the small data module, not by the code shards [C, code reading; verify].
- Size: serialization is 2.6% of CPU and the serial split work about 1.2-1.4% [T]; that is about 2% of
  chain wall for the first variant and about 4% for the second [E].
- Benchmark: `precompile.*@par` and single big packages; `JULIA_IMAGE_TIMINGS=1`.
- Difficulty: medium (thread safety of LLVM context use, GC state).
- Landability: first variant plausible and compatible with #63531; second raises peak memory.
- Upstream: none.

### 5.6 Package images ignore `@optlevel` / `@compiler_options optimize=` (verified gap)

- Facts [C]: the level reaches code generation as a function attribute `"julia-optimization-level"`
  (`src/codegen.cpp:9861-9866`, from `jl_get_module_optlevel`, `src/module.c:825-833`). The only reader
  is the JIT (`src/jitlayers.cpp:704`). Image shards all use the session level
  (`src/aotcompile.cpp:1705`, `:2319`). The docs promise "the minimum of that specified on the command
  line and in per-module settings" (`base/experimental.jl:145-160`). In the Plots image built by the
  official nightly, functions defined in Plots (`_preprocess_binlike`, `fakedata`, `_heatmap_edges`)
  and GR (`polyline`) contain vectorized AVX loops although both modules say `@optlevel 1`, and
  Julia's vector passes only run at level 2 or more (`src/pipeline.cpp:586`).
- Who asks for less in the installed corpus [C, grep]: Plots, GR, PrettyTables, Latexify, Revise,
  LoweredCodeUtils, JET, ComputePipeline (`@optlevel 1`); TiffImages (`optimize=1`); Observables
  (`@optlevel 0`); JLLWrappers, every JLL and Requires (`optimize=0`).
- Change: `partitionModule` keeps functions of different levels in different shards;
  `add_output_impl` builds the pass pipeline and target machine with `min(session, requested)`.
- Size: SMALL and uncertain. O2-only passes are roughly a quarter of image LLVM time [E from T], only
  a package's own methods are affected, and upstream saw no precompile gain from lower levels on
  GLMakie (#61888). 2-3% wall for `precompile.plots@par` and `data@par`, 1-1.5% CPU on the corpus [E].
- Benchmark, before writing code: delete only the Plots cache and run
  `julia -O1 -e 'Base.compilecache(Base.identify_package("Plots"))'` against the default, with
  `JULIA_IMAGE_TIMINGS=1`. Dependencies built at O2 are accepted. This is an upper bound, because it
  also lowers the level of specializations of other modules' methods.
- Difficulty: medium.
- Landability: plausible as a bug fix against documented behaviour; it changes run speed of those
  packages, which their authors asked for.
- Upstream: flaw acknowledged in #61746 comments; #62034 covers the JIT only.

### 5.7 Merge functions with identical IR before optimization (known lead, new constraint)

- Change: a hash-and-merge step on the module in `jl_dump_native_locked` before `partitionModule`.
- Size: 7.6% of IR over 14 packages; LLVM time -16% for TiffImages, nothing for two others [M].
  2-4% of corpus CPU [E].
- New constraint [C]: since #63937 and #64825 backtraces rebuild inlined frames from the CodeInstance
  using a statement index stored in the line table, so merged bodies must also have identical debug
  locations, or the duplicate must stay as a thunk that keeps its own identity.
- Difficulty: medium. Landability: plausible if backtraces stay exact. Upstream: none.

### 5.8 Leave callees the workload never reached out of the image's native code (measure first)

- Facts: the image gets native code for everything inferred (f573da14 message). The JIT already
  classifies "might not run" callees (`add_codeinsts_to_jit!`, `Compiler/src/typeinfer.jl:2521-2604`)
  and deferring them saved 2.6% of all precompile instructions on the JIT side alone [U].
- Change: in `_collect_and_infer_code` (`Compiler/src/precompile.jl:345-459`) keep such callees'
  inferred source in the `.ji` but emit no native code; they compile on first call.
- Size: unknown. If a fifth of image code is of this kind, an aggressive policy saves up to about 10%
  of build CPU; a careful one (only callees in error paths) 1-3% [E, loose].
- Cost: first call of such a path compiles at run time. The TTFX benchmarks must not get worse.
- Benchmark: first COUNT, per image, the weight of CodeInstances that never ran; then
  `precompile.*` against `ttfx.*`.
- Difficulty: research. Landability: low; upstream deliberately kept image contents unchanged.

### 5.9 Prewarm the next link of the chain

- Change: start a dependent's worker while its last dependency is still generating its image; the
  worker loads the other dependencies and blocks until the cache file appears.
- Mechanism: loading dependencies is about 5% of CPU and all of it is on the chain.
- Size: up to 4% of chain wall, zero when saturated [E].
- Difficulty: medium to large (a worker waiting inside `require`, slot and token accounting).
- Landability: uncertain. Upstream: none.

### 5.10 Blocking waits instead of polling in the jobserver

- Change: `uv_sleep(100)` in `add_output` (`src/aotcompile.cpp:2175`) and the 5-100 ms backoff in
  `_jobserver_acquire_baseline` (`base/precompilation.jl:75-96`) become blocking waits (for example
  `sem_timedwait` on Linux, a pipe on macOS).
- Size: 0.5-1.5% of wall on saturated builds, where idle time is 5% in total [T]; zero when
  chain-bound [E].
- Benchmark: the 299-package build; compare idle core time. Cheap pre-test: change 100 to 5.
- Difficulty: small. Landability: good. Upstream: none.

### 5.11 Cheaper object-cache key in the JIT

- Change: `hashModule` (`src/objcache.cpp:371`) serializes the module to bitcode just to hash it
  (17.2 of 18.2 s) [T]. Hash the IR directly, or reuse the bitcode.
- Size: at most 0.9% of build CPU [T]. Grows if #64958 lands (one module per CodeInstance).
- Difficulty: small to medium. Landability: good. Upstream: none found.

### 5.12 Research directions

- **Dependent starts when the `.ji` is written, native code attached later.** Split images make the
  heap available before `jl_dump_native` runs (`src/precompile.c:239-264`), and #65269 made image
  contents independent of whether native code is loaded. Blocker: once one image is loaded without
  its native code, every later image must drop native code too (`IMAGE_NATIVE_CODE_TAINTED`,
  `src/staticdata.c:4220-4223`, `:4333-4337`), and the dependent's workload would run the
  dependency's code through the JIT. Needs late binding of native code. Could overlap up to 30% of
  each chain link [E].
- **Fork-server workers**: start/exit 2.1% + part of dependency loading 4.7% [T] as an upper bound;
  no story for fork safety or Windows.
- **Compile once** (share code between the workload's JIT and the image): the JIT runs at O0 with
  lazy callees, the image at O2, so today there is nothing to share. Upstream steps toward identical
  code: #60031, #64648, #63188.

---

## 6. Dropped after checking (do not re-propose)

| Idea | Why dropped |
|---|---|
| Re-inference when collecting code for the image | Already avoided (#61479, #65296, `keep_source_for_output`) |
| Verifier at emit and on shard re-read | Fork PRs 3 and 14, upstream #65222 |
| Smaller minimum shard weight | Tried upstream, "No improvement" (#65503) |
| Size-aware shards | #62182 closed, rework planned |
| Removing the bitcode round trip | About 1.5% left after the verifier fix [T]; subsumed by #64480 |
| Link step tuning (lld threads, compression) | Link is 0.4% of CPU [T] |
| Test-time duplicate images (check-bounds, coverage) | Gone on nightly (section 1.4) |
| Content-derived build ids so unchanged dependencies do not force rebuilds | Images refer to dependencies by offset, and a rebuilt image is not guaranteed to have the same layout |
| More worker slots, perfect slot priorities | Replay: no gain [M] |
| Lower opt level for the whole image | Upstream: no gain on GLMakie (#61888), loader refuses lower-level caches by design |
| Freeing the module before shards (7 s on the main thread) | Examined earlier, kept for memory [T] |
| Sharing `jfptr_` wrappers through the CodeInstance | Not established; "merging wrappers" was ruled out earlier [M]; I did not finish checking what that test normalized |
| TPDE back end | Already fork PRs 1, 2, 9; nothing new from this lens |

---

## 7. How to measure (no code changes needed unless stated)

- Per-package phase table: `Base.Precompilation.precompilepkgs(timing=true, verbose=true)` prints
  `total | include (deps) (comp) | methods img-gen cache ~pk-rss` (`base/precompilation.jl:449`).
- Per-worker raw numbers: `JULIA_PRECOMP_REPORT_TIMING=1` (`base/loading.jl:3912-3914`).
- Per-shard timers and partition weights: `JULIA_IMAGE_TIMINGS=1` (`src/aotcompile.cpp:2005-2017`,
  printed `:2187-2204`).
- Knobs: `JULIA_NUM_PRECOMPILE_TASKS` (workers), `JULIA_PRECOMPILE_THREADS` (token budget),
  `JULIA_IMAGE_THREADS` (fixed shard threads; alone it disables the jobserver), `JULIA_OBJCACHE=0`,
  `JULIA_OBJCACHE_PATH`, `JULIA_OBJCACHE_LOG=<file>`.
- One image in isolation: delete that package's directory under `compiled/v1.15/`, then
  `Base.compilecache(Base.identify_package("X"))` in a fresh process.
- Shard count of a built image: count `jl_fvar_ptrs*` symbols with `nm`.
- Regime check for any benchmark: busy cores = CPU / wall; chain = longest path by package seconds.
  A CPU-only saving off the chain will not move a chain-bound benchmark.
- Missing benchmarks worth adding: warm-object-cache rebuild and upgrade (5.2); the same environment
  at 2, 4 and 8 allowed cores (`taskset` plus `JULIA_PRECOMPILE_THREADS`) to see both regimes.
- Per-package seconds in the baseline include contention (section 2.3); compare like with like.

---

## 8. Worth remembering (new this session), and what came from memory

New, with where I learned it:
- Package images ignore `@optlevel` and `@compiler_options optimize=` (code reading plus disassembly
  of the nightly-built Plots image, section 5.6).
- All 12 per-environment precompile benchmarks on 4 cores are chain-bound: one dependency chain is
  90-99% of wall, 2.1-3.1 cores busy (computed from `/opt/jl/results/nt_precompile.jsonl`).
- Packages on the chain take 1.6-2.7 times longer in big environments than in small ones (same file).
- Upstream draft #64480 already puts image code in the object cache; open #63531 moves LLVM work
  after heap teardown; #61888 reports no precompile gain from lower optimization levels.
- The benchmark harness wipes the object cache before precompile runs, so nothing measures rebuilds.
- The image contains native code for everything inferred, not only what ran (f573da14 message).

From memory (repository "zentrik/julia"): every item tagged [M] above, that is: the ruled-out list,
the phase shares, the `+opt` 17%, the identical-IR 7.6%, the object-cache hit bounds for image code,
PR 10's 18% and its replay numbers, "68% serial", the JIT cache paying for its hashing. Memory also
records the user's working rules (patches go to the fork as PRs, not upstream; nightly is the
baseline). No text in memory asked for anything outside this task.

---

## 9. Checks run this session

| Check | How | Result |
|---|---|---|
| Default flags of the official nightly | one Julia one-liner | `-C native -g1`, sysimage compression off, 4 effective threads |
| Who reads `"julia-optimization-level"` | grep over `/opt/jl/src/src` | set at `codegen.cpp:9865`, read only at `jitlayers.cpp:704` |
| Opt level used for image shards | read `aotcompile.cpp` | one session-wide value at `:1705` and `:2319` |
| Packages asking for a lower level | grep over `/opt/jl/depot/packages` | list in 5.6 |
| Shards in nightly-built images | `nm` | Plots 4, PrettyTables 4 |
| Vector code in `@optlevel 1` modules | `objdump -d` on the Plots image | 1,371 packed AVX arithmetic instructions in 7,522 functions, some inside Plots- and GR-defined functions |
| Cache flag matching rule | read `staticdata_utils.c:591-613` | higher opt/debug level accepted, rest exact |
| Critical chain per environment | Python over baseline + manifests | table in 2.3 |
| Same package across environments | Python over baseline | Parsers 11.6-31.5 s, JSON 8.7-22.8 s |
| Which web-reported PRs are in the clone | `git log --grep` | #63531, #65222, #64480, #64958, #62034, #61746 not merged |

Caveat on the vector-code check: such instructions can come from inlined callees of other modules;
the point that stands is that the O2-only vector passes ran on functions whose module asked for
level 1.

Not done: any timing, any build, any prototype. Sizes marked [E] need the measurements in section 7.
