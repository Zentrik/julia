# Landscape: front-end and runtime overheads during compilation

Lens: parsing, lowering, macro expansion, top-level evaluation, method and type definition, symbol
interning, GC and page faults during compile. Read-only study of upstream master (`/opt/jl/src`,
HEAD fde6b21a, nightly 1.15.0-DEV.1444) plus light measurements with the official nightly binary
`/opt/jl/nt/bin/julia`. Nothing was built. Written 2026-12-25.

## 0. Verdict in five lines

1. JuliaLowering (JL) is the default lowerer on this nightly. On Base sources it is 3 to 4 times
   faster than flisp (measured), but it allocates about 11 KB per source line and still carries debug
   assertions, a per-thunk debug-info step with a cost that grows with file length, and an
   Expr round trip for most macros.
2. The largest front-end cost that is not "lowering proper" is LLVM compilation of macro expander
   bodies: no macro method in the sysimage has native code (0 of 267, measured), each process compiles
   every macro it expands, and the steady-state speed of an interpreted expander is the same as a
   compiled one within noise (measured). The sibling TTFX agent found the same thing independently.
3. New finding: under JL, a top-level `for ... @eval ... end` loop is inferred and LLVM-compiled as a
   thunk (about 2.1 to 2.5 ms each, measured); under flisp the same loop was interpreted. 869 such loops
   exist in the package depot.
4. Per-definition costs (method insertion, struct creation, docstrings) are small: lowering is 2 to 10
   times the evaluation cost of a definition. Method-table insertion is not a lever.
5. Everything in this lens together is roughly 3.4% (lowering and macro execution) plus up to 3.4%
   (compilation triggered inside macro expansion) of the 299-package build, by the earlier session's
   numbers. The ideas below can plausibly remove a quarter of the first and a large part of the second.
   None of them competes with LLVM image codegen (52 to 54%).

## 1. How to read the numbers

- Machine: 4 shared cores, a Julia source build running the whole time, load average 1.5 to 2.8.
  Wall times are noisy: identical code measured in adjacent 0.5 s blocks differed by up to 40% in one
  run. Where it mattered I interleaved variants or used allocation counts, which are deterministic.
- Hardware counters are NOT available in this VM (`perf stat -e instructions,cycles` prints
  `<not supported>`), so there are no instruction counts. Sampling works with
  `/usr/lib/linux-tools-6.8.0-163/perf record -F 9999 -g -k CLOCK_MONOTONIC` (the `/usr/bin/perf`
  wrapper fails on this kernel). Frame-pointer stacks are fine in `sys.so` and `libjulia`, and lost
  inside libLLVM.
- All Julia runs: `--startup-file=no --history-file=no`, nightly 1.15.0-DEV.1444.
- The nightly has a persistent JIT object cache (`src/objcache.cpp`, LMDB, default
  `DEPOT_PATH[1]/cache/v1.15/objcache-lmdb1`). It changes JIT timings by about 4x between a cold and a
  warm run. "Cold cache" below means `JULIA_OBJCACHE_PATH` pointed at an empty directory.
- "Estimate" marks anything not measured. Numbers quoted from the earlier session are second-hand
  (from the transcript and from the memory note `project_precompile_speed_findings.md`).
- Corpus counts are over `/opt/jl/depot/packages` (461 package directories, 464 package versions),
  which is a superset of the 299-package corpus.

Disclosures:
- Two runs exceeded the "under 5 s of CPU" limit: the first macro benchmark at default `-O2`
  (about 5.2 s for one variant, about 7 s for three) and the interleaved A/B in section 3.4 (6.0 s,
  because the machine was slow at that moment). Every other run was under 2.5 s.
- My early runs did not set `JULIA_OBJCACHE_PATH`, so they added entries to the default object cache
  at `/root/.julia/cache/v1.15/objcache-lmdb1` (it existed before I started; other agents use it too;
  115 MB when last checked). Consequence for the benchmark phase: the default cache is now warm for
  Base macro bodies at `-O0` and `-O2`. A cold measurement must set `JULIA_OBJCACHE_PATH`.
- All my files are under
  `/tmp/claude-0/s/846713419066/scratchpad/understand/frontend_work/`.

## 2. How it works on the current nightly

### 2.1 Which front end runs

- `Core._parse`, `Core._lower` and `Core._toplevel_eval` are hooks (`base/boot.jl:1275-1297`).
  Checked at run time: `Core._lower === Base.JuliaLowering.core_lowering_hook`,
  `Core._toplevel_eval === JuliaLowering.__script_exit_eval`, the parser is JuliaSyntax.
- JL is switched on during the build (`base/Base.jl:351-352`) and again at startup by `init_frontend`
  (`base/client.jl:854-861`), this time with `freeze_world_age=true`: lowering runs in the world of
  process start (`JuliaLowering/src/runtime.jl:20-27`). `JULIA_USE_FLISP_LOWERING=true` selects flisp.
- flisp is still used for bootstrap, and for `macroexpand` (`src/ast.c:1131-1142`, the
  `jl-expand-macroscope` call at :1139, and `julia-bq-macro` for quotes at :1049). The flisp image is
  only loaded on first use (`jl_ast_ctx_enter`, `src/ast.c:170-187`; `jl_init_flisp` :205-213).
  `Base.Docs.docm` and `@kwdef` call `macroexpand`, so most package builds still start flisp (the
  earlier session counted 446 of 673 processes; fork PR 5 addresses the start cost).

### 2.2 The path of one source file

1. `include` -> `Base._include` (`base/loading.jl:3790-3810`) -> `include_string`
   (`base/loading.jl:3722-3749`): the whole file is parsed once with
   `Meta.parseall(code; filename, mod, type=Syntax)`, then each child goes to `Core.eval(mod, c)`.
2. `Core.eval` -> `jl_toplevel_eval_in` (`src/toplevel.c:830-867`) -> the `_toplevel_eval` hook
   (:833-851) -> `__script_exit_eval` (`JuliaLowering/src/hooks.jl:40-48`) -> `_eval`
   (`JuliaLowering/src/eval.jl:846-883`), which lowers and evaluates statement by statement.
3. Lowering of one statement (`_core_lowering_hook`, `JuliaLowering/src/hooks.jl:13-38`):
   `rebase_layers` -> `expand_forms_1` (macro expansion) -> `expand_forms_2` (desugaring) ->
   `resolve_scopes` -> `convert_closures` -> `linearize_ir` -> `to_lowered_expr`
   (`JuliaLowering/src/eval.jl:677-809`), which also builds the byte-precise debug info
   (`add_debuginfo!`, `eval.jl:507-530`).
4. Macro calls (`JuliaLowering/src/macro_expansion.jl`, `expand_macro`): a macro with a
   `MacroContext` method runs on `Syntax` directly. Any other macro gets its arguments converted to
   `Expr` (`syntax_to_expr`, macro_expansion.jl:245) and its result converted back
   (`expr_to_syntax`, :268). Native `Syntax` versions exist for `@inline`, `@noinline`,
   `@nospecialize`, `@eval`, `@generated`, `@ccall`, `@cfunction`, `@goto`, `@label`, `@isdefined`,
   `@locals`, `GC.@preserve`, `@opaque` (`JuliaLowering/src/syntax_macros.jl`); everything else
   (docstrings, `@inbounds`, `@propagate_inbounds`, `@assume_effects`, `@assert`, `@static`, `@kwdef`,
   `@enum`, logging macros, all package macros) takes the Expr bridge. Checked at run time: `@inbounds`,
   `@propagate_inbounds`, `@assume_effects`, `@assert`, `@static`, `@boundscheck`, `@simd` and `Core.@doc`
   have no `MacroContext` method on this nightly; `@inline` has one.
5. The macro expander itself is a Julia method. `jl_compile_method_very_internal` skips inference for
   it (`src/gf.c:4530-4534`, comment: "the performance cost of inference is likely to significantly
   exceed the actual runtime") and falls to the uninferred path (`src/gf.c:4569-4621`), which calls
   `jl_generate_fptr_for_unspecialized` (:4609; `src/jitlayers.cpp:594-650`): the body is compiled by
   LLVM. It is not interpreted unless `--compile=min` or a module-level `compile=min` is set
   (`src/gf.c:4453-4507`). These compiles do not appear in `--trace-compile` (only the inferred path
   records, gf.c:4564-4566). Images never contain macro code: `enqueue_specializations!` skips every
   macro method (`Compiler/src/precompile.jl:279-282`, also :219).
6. The lowered thunk goes to `jl_eval_thunk` (`src/toplevel.c:734-791`). Decision at :758-763:
   compile if `has_ccall`, or if `forced_compile || (!has_defs && fast && has_loops)` and compilation
   is enabled; otherwise interpret (:783). When compiled without definitions the thunk is also
   inferred (:772-774). `has_defs` comes from `expr_attributes` (`src/toplevel.c:380-448`): top-level
   only expressions, `copyast` (:394-398, comment: "it indicates the presence of `quote` and probably
   `eval`"), and calls to `_typebody`, `declare_const`, `define_method` (:436).
7. The JIT uses optimization level 0 whenever an image is being generated
   (`selectOptLevel`, `src/jitlayers.cpp:694-700`), so precompile workers already compile at `-O0`. Workers run with
   `JULIA_NUM_THREADS=1` (`base/loading.jl:4037`).

### 2.3 Debug machinery that ships enabled

- `const DEBUG_LOWERING = true` (`base/syntax.jl:232`). `@mknode` wraps every node construction in
  `_debug_check_attrs` -> `assert_syntax` when it is true (`base/syntax.jl:275`, :282-285) and records
  a `jl_source` location (:252). `JuliaLowering.DEBUG = DEBUG_LOWERING`
  (`JuliaLowering/src/JuliaLowering.jl:29`) also enables `assert_expandable`
  (`JuliaLowering/src/eval.jl:49`). Introduced by 85979676 (#63490).
- `SourceByteTable` (`JuliaLowering/src/eval.jl:220-265`): the inner constructor runs unconditional
  `@assert issorted/allunique` checks and a `line_starts[begin+1:end]` copy (:226-243). The outer
  constructor (:252-265) copies the line table of the WHOLE file (`map` over `sf.line_starts`, :254)
  and trims it with `popfirst!`/`pop!` loops, once per lowered top-level statement (and once more per
  macro-definition file with byte-precise provenance, via `mk_edge_debuginfo`, :493-504).

### 2.4 GC and memory during compile (facts only)

- First collection after about 45.9 MB of allocation: `default_collect_interval = 5600*1024*sizeof(void*)`
  (`src/gc-stock.c:33`), installed as the first heap target (:4550). After each automatic collection
  the target is `heap_size + target_allocs` with a floor of `max(heap/20, interval/8)` and a cap from
  `overallocation` (:3985-3990), never below 45.9 MB (:4015-4017).
- With one Julia thread there are no extra mark threads and no sweep thread (`src/threading.c:916`).
- Pool pages are 16 KB, carved from 64 MB `mmap` blocks (`src/gc-pages.c:28`, :59). Freed pages are
  released with `MADV_FREE` (:239). Only malloc'd buffers of 256 KB or more ask for huge pages
  (`src/gc-stock.c:4699-4716`). This machine has transparent huge pages in `madvise` mode.
- Thread overhead: I found no evidence of lock or safepoint cost in the single-threaded lowering
  profiles. Not measured for inference or codegen (outside this lens).

## 3. Where the time goes

### 3.1 Throughput of parse and lowering

`frontend_work/lower_bench.jl` lowers every top-level statement of Base source files in module
`Base` without evaluating them (harness precompiled first). Wall time from `time_ns`, allocation
from `Base.gc_num`.

| workload | step | cold (first pass) | warm (later passes) | allocation |
|---|---|---|---|---|
| dict.jl, 1069 lines, 109 statements | parse to `Syntax` | 4.9-7.2 ms | | 2.9 MB |
| | JL lowering | 49.5 ms | 29.3-38.3 ms (27-36 us/line) | 13.9 MB per pass |
| | flisp lowering | 156.5 ms | 118.9-123.2 ms (111-115 us/line) | 1.5 MB (Julia side) |
| dict.jl + array.jl + strings/util.jl, 5810 lines, 492 statements, 20,513 nodes | parse | 21.5-49.2 ms (3.7-8.5 us/line) | | 13.1 MB (78 bytes per source byte) |
| | JL lowering | 197.5-345.9 ms (34-60 us/line) | 89.5-144 ms (15-25 us/line) | 64.2 MB per pass (11 KB/line), 2 collections |
| | flisp lowering | 475.1 ms (82 us/line) | | 7.2 MB |

- A precompile worker lowers each line once, so the cold figure is the relevant one. The depot has
  7,183 `.jl` files under `src/` with 1,918,237 lines (69.9 MB). At 34 to 60 us per line that is
  65 to 115 s of lowering for the depot (estimate from the measured rate), the same order as the
  earlier session's "lowering+macros" stage of 72 core-seconds for the 299-package corpus.
- Cold versus warm, same process, four consecutive passes over the three files (perf with time
  windows, `frontend_work/bywindow.py`): pass 1 took 210.7 ms, passes 2 to 4 took 143.5, 122.4 and
  124.8 ms. The cold-only costs were: compilation of macro bodies 25.1 ms, extra GC 25.9 ms against
  about 7 ms warm, kernel page faults 9.2 ms against about 1 ms, and about 30 ms of other first-touch
  effects.
- Start-up cost of the front end is not measurable: `julia -e 0` 42.7 / 48.2 ms (min / median of 15
  interleaved runs), a script with one function 37.9 / 45.0 ms with JL and 49.8 / 58.7 ms with flisp;
  a 70-line module (`frontend_work/typical.jl`) 79.9 / 92.1 ms with JL and 96.2 / 101.3 ms with flisp.
  `--trace-compile` on that module showed two compiled methods, neither from the front end.

### 3.2 Profile of JL lowering

perf, 9999 Hz, four passes over the three files, 5,175 samples inside `core_lowering_hook`
(`frontend_work/perf_jl_reps.script`). Inclusive shares, so they overlap:

| share | what |
|---|---|
| 11.2% (16.8% first pass, 6.3-6.5% later) | garbage collection (`ijl_gc_collect`) |
| 6-12% (first pass 6%, later passes 10-12%) | allocation fast and slow paths (exclusive category from `bywindow.py`) |
| 13.0% | `expand_macro` in total |
| 7.9% | Expr <-> Syntax conversion for old-style macros (`est_to_dst`, `_syntax_to_expr`, `expr_to_syntax`) |
| 5.0% | running macro bodies, including their compilation (`__script_entry_macro`) |
| 8.3-9.9% | `add_debuginfo!` (of which `collect_locs` 2.5-3.0%, `mk_edge_debuginfo` 3.2-4.1%, `SourceByteTable` 2.3-3.5%, `add_ci_debuginfo!` 1.9-2.9%) |
| 5.8% | symbol table lookups (`_to_lowered_expr` 3.0%, `to_code_info` 0.8%, `_syntax_to_expr` 0.8%, flisp `scm_to_julia_` 0.7%) |
| 5.7% | syntax validation (`valid_st1`) |
| 3.5-4.8% | debug assertions (`assert_syntax`, `_debug_check_attrs`, `assert_expandable`) |
| 2.5% | docstring macro (`docm`) |
| 1.5% / 1.2% | C `jl_macroexpand` called from `docm` and `@kwdef` / flisp running under it |
| 1.0% (3.4% in the first pass) | `jl_compile_method_very_internal` (macro bodies) |

By outermost pass (first-pass profile, 1,460 samples): `to_lowered_expr` 25.3%, `expand_forms_1`
23.4%, `expand_forms_2` 16.8%, `resolve_scopes` 8.6%, `convert_closures` 6.0%, `rebase_layers` 3.4%,
the rest (mostly `linearize_ir`) 16.4%.

Correction to an earlier reading of mine: one first-pass profile showed `SourceByteTable` at 11.1%
inclusive. A GC pause had started inside it. Across four passes its own share is 2.3 to 3.5%.

### 3.3 Macro expanders are compiled, in every process

`frontend_work/base_macros_first_use.jl`: 65 common Base macros, each lowered twice through
`Core._lower` after the generic lowering paths are warm; "first-use overhead" is first minus second.

| configuration | first-use overhead, 65 macros | per macro |
|---|---|---|
| `-O0`, cold object cache (what a worker pays the first time on a machine) | 580-661 ms (4 runs) | 8.9-10.2 ms |
| `-O2` default, cache cold for that key (1 run) | 559.5 ms | 8.6 ms |
| `-O0`, warm object cache | 140-153 ms (4 runs) | 2.2-2.4 ms |
| `--compile=min` (everything without native code is interpreted) | 30-54 ms (4 runs) | 0.5-0.8 ms |

- Steady state, the second use of all 65: 8.9-12.6 ms compiled, 7.8-11.7 ms interpreted. No
  measurable difference: per use, lowering the statement costs more than running the expander.
- Largest first uses at `-O0` cold: `@enum` 57 ms, `@warn` 47 ms, `@ccall` 44 ms, `@kwdef` 33 ms,
  `@generated` 26 ms, `Threads.@threads` 22 ms, `@cfunction` 20 ms, `@invoke` 20 ms, a docstring 19 ms.
- With a warm cache, `--trace-compile-timing` shows about 48 ms of inferred helper methods that the
  sysimage lacks: `JuliaLowering.ccall_macro_parse(::MacroContext, ::Tuple{Syntax})` 23.6 ms,
  `Base._gen_allocation_measurer(::Expr, ::Symbol)` 7.2 ms, a tuple broadcast of `esc` 7.2 ms,
  `Threads._threadsfor` and `default_func` 2.7 ms, `sprint(show_unquoted, ::Symbol)` 2.6 ms. The rest
  of the warm overhead is the uninferred macro bodies (IR generation, hashing, linking) and first-touch
  effects.
- Synthetic check with 200 distinct small macros (`frontend_work/macro_first_use.jl`): 25.9 ms per
  macro at `-O2` cold, 7.5 ms at `-O0` cold, 1.24 ms at `-O0` warm, 0.029 ms interpreted; 0.084 ms for
  a second use. A perf sample of the `-O2` run had 77% of all samples in libLLVM.
- Reflection (`frontend_work/macro_compiled.jl`): 0 of 267 macro methods in 89 sysimage modules have
  native code (the check reports `true` for `sin(::Float64)` and `JuliaLowering.expand_forms_1`).
- The sibling report `landscape_ttfx.md` measured 19 macros independently: 557-722 ms cold at `-O2`,
  46-52 ms warm, 25.5 ms interpreted, steady state 92 against 100 us per expansion.
- Scale: the depot uses a median of 8 and a mean of 10.8 distinct `@` macros per package (p90 24,
  max 77; 4,974 package-macro pairs; docstrings and string macros not counted). Bottom-up for macro
  bodies alone: about 5,000 to 6,000 first uses at 1.4 to 2.2 ms warm is 7 to 13 s, plus one cold
  compile per distinct macro (about 800 at 9 ms, 7 s): 0.4 to 0.9% of the corpus build (estimate).
  The earlier session measured a much larger total, 82 s of compilation inside macro expansion
  out of 2,443 CPU-seconds (3.4%, second-hand), which also contains inference and JIT of helper
  functions called by macros. JLLWrappers, Requires and DocStringExtensions already set
  `@compiler_options compile=min` for this reason.

### 3.4 `SourceByteTable`: cost grows with file length

`frontend_work/sbt_scaling.jl` lowers the same 300 one-line functions placed in files of different
length:

| lines in the file | time per statement | allocation per statement |
|---|---|---|
| 500 | 34.0 us | 49.6 KB |
| 2,000 | 37.2 us | 55.6 KB |
| 8,000 | 46.7-48.7 us | 79.6 KB |
| 32,000 | 107-108 us | 175.6 KB |

The slope is 2.36 ns and 4.0 bytes per file line per statement: one `Int32` copy of the line table
per statement, exactly what `eval.jl:254` does.

Prototype without rebuilding (`frontend_work/sbt_interleaved.jl`): the two constructors were
redefined at run time (binary search for the line range, no unconditional asserts) and three versions
were run alternately in one process, selected by world age: the shipped code, a control that redefines
the method with its original body, and the patch. Seven rounds over the three Base files, 0 lowering
errors:

| variant | median | min | allocation per pass |
|---|---|---|---|
| shipped | 147.8 ms | 144.9 ms | 64.2 MB |
| control (same body, recompiled) | 147.7 ms | 139.9 ms | 64.2 MB |
| patched | 140.8 ms | 138.6 ms | 59.2 MB |

Median of the paired ratios: patched / control 0.954, patched / shipped 0.960, control / shipped
0.984. So about 4 to 5% less lowering time and 7.8% less allocation on files of 1,000 to 3,400
lines, and much more on long generated files. A first attempt that compared sequential blocks gave
+34% and -46% on two runs for the same code: sequential timing is useless on this machine.

### 3.5 Top-level `@eval` loops are compiled under JL (regression against flisp)

Lowered code of `for op in (:a, :b); @eval $op(x::Int) = x + 1; end`:
- flisp: `Core._expr(...)` calls with `Expr(:copyast, ...)` operands, then `Core.eval(Main, ...)`.
  `copyast` sets `has_defs` (`src/toplevel.c:394-398`), so the thunk is interpreted.
- JL: `JuliaLowering.interpolate_syntax(...)`, `_eval_fill_context(...)`, `at_eval_hook(Main, ...)`
  (`JuliaLowering/src/syntax_macros.jl:283-318`). No `copyast`, so `has_defs` stays 0, `has_loops`
  is 1, and `jl_eval_thunk` infers and compiles the thunk (`src/toplevel.c:758-776`).
  Plain `quote` and `:( )` forms still produce `copyast` under JL; only `@eval` lost it.

`frontend_work/toploop.jl` (60 distinct loops against the same definitions written without a loop):

| run | loop form, per loop | without a loop | extra per loop |
|---|---|---|---|
| JL, `-O0` (4 runs) | 2.52-2.95 ms | 0.38-0.42 ms | 2.10-2.54 ms |
| JL, `-O2` | 2.61 ms | 0.39 ms | 2.21 ms |
| JL, `--compile=min` | 0.50 ms | 0.38 ms | 0.12 ms |
| flisp, `-O0` (2 runs) | 2.21-2.93 ms | 2.02-3.03 ms | 0.19 and -0.10 ms |

A warm object cache does not help (2.57 against 2.52 ms) and `-O2` equals `-O0`, so the cost is
inference and IR generation of a thunk that runs once. A more typical nested loop with three
definitions (`frontend_work/toploop2.jl`): 3.96-3.99 ms compiled, 1.64-1.70 ms interpreted, so 58% of
the loop's cost is the compile.

Scale (`frontend_work/count_toploops.py`): 1,376 loops at column 0 in package sources, 869 of them
contain `@eval`, in 129 of 461 packages (Symbolics 49, SciMLOperators 34, SparseConnectivityTracer
34, IntervalArithmetic 33, FillArrays 30, Unitful 30). At 2.1 to 2.5 ms each: about 2 s per depot
build (0.1% of the corpus, estimate), 70 to 120 ms in the packages that use the pattern most.

A fix must not key on `Expr(:latestworld)`: a numeric loop with `global s += i` also carries it
(checked), and the comment at `src/toplevel.c:389-392` wants those loops compiled.

### 3.6 Per-definition costs

`frontend_work/defs_bench.jl`, 500 definitions each, through `Meta.parse` + `Core._lower` +
`Core.eval` (the path `@eval`-generated code takes). Microseconds per definition:

| definition | parse | lower | eval | allocation |
|---|---|---|---|---|
| new one-line function | 19.2 | 50.1 | 12.0 | 61 KB |
| method added to one new function | 11.0 | 40.9 | 5.9 | 50 KB |
| `Base.show(io::IO, x::T)` | 15.3 | 44.8 | 12.0 | 62 KB |
| `Base.convert(::Type{T}, x::Int)` | 16.4 | 49.8 | 23.4 | 67 KB |
| `Base.:+(a::T, b::T)` | 14.8 | 31.3 | 7.7 | 57 KB |
| struct with 2 fields | 15.0 | 72.1 | 98.4 | 171 KB |
| parametric struct with supertype | 37.0 | 117.9 | 132.8 | 209 KB |
| method with 2 keyword arguments | 20.9 | 171.1 | 24.3 | 168 KB |
| `const C = 1` | 9.6 | 13.8 | 2.6 | 22 KB |
| docstring + one-line function | 14.6 | 176.1 | 16.4 | 107 KB |

- Method insertion including invalidation checks is 6 to 24 us even for `convert`, `show` and `+`.
  With roughly 87,000 function definitions in the depot (rough regex count) that is under 2 s.
- A struct costs about 100 to 130 us to evaluate, most of it the default constructors, which are
  generated and lowered in Julia since #61036. 6,342 structs in the depot: under 1 s.
- A docstring makes a one-line function 4 times as expensive to lower (134.8-149.6 us against
  34.7 us through the `Syntax` path, +65 KB; `frontend_work/doc_bench.jl`). In the profile of that
  run: macro expansion 23%, `add_debuginfo!` 15%, Expr <-> Syntax conversion 7%, `docm` 6%, C
  `macroexpand` 2.6%. About 20,000 docstrings in the depot: about 2 s (estimate).
- The floor for any top-level statement is about 14 us and 22 KB (the `const` row): fresh contexts,
  dictionaries and sets for each of the five passes.

### 3.7 GC and page faults

- Lowering allocates 11 KB per source line; GC is 6% of warm lowering time and 12 to 17% of the
  first pass. For the depot that is about 21 GB of garbage from lowering alone (estimate from the
  rate), a few hundred young collections spread over all workers.
- Second-hand from the earlier session: GC is 2.9% of the corpus build, page faults 3.2% (64 s),
  and a bigger GC budget in workers did not help. I did not re-test that.
- Zero-code huge-page test: `GLIBC_TUNABLES=glibc.malloc.hugetlb=1` on the cold macro benchmark
  (LLVM-heavy, about 0.8 s): page faults 12.3k -> 10.9k (-11%), task-clock 767-918 ms against
  762-802 ms over 3 runs each. Not distinguishable from noise. System time was only 44 to 64 ms of
  about 800 ms in that process.

## 4. What upstream changed since 2025-06

From `git -C /opt/jl/src log --since=2025-06-01` on the front-end, interpreter, method, type and GC
files, with `git show --stat` on each commit listed.

Front end:
- 8f603333 (#63890, 2026-11-23) JuliaLowering is the default lowerer in late bootstrap and at
  startup. `macroexpand` stays on the C/flisp path.
- e73d8531 (#63614, 2026-10-09) JuliaLowering is compiled into the system image by default.
- f6648d55 (#63650, 2026-10-10) the eval machinery works on `Syntax` directly (`include_string`,
  `_toplevel_eval` hook); flisp parsing is no longer usable after bootstrap.
- 85979676 (#63490, 2026-10-08) the `Syntax` type moves into Base; introduces
  `DEBUG_LOWERING = true` and the present `SourceByteTable` constructors.
- 4fff4a56 (#61991, 2026-06-17) byte-precise `DebugInfo` from JL: the source of the
  `add_debuginfo!` step (8 to 10% of lowering).
- 6c69a8c1 (#62302, 2026-07-11) the lowering hook runs in a fixed world, which removed
  invalidation-driven slowdowns (commit message: CEnum 65.5 s -> 0.66 s, flisp 0.037 s; StaticArrays
  43.4 s -> 6.2 s, flisp 4.0 s).
- 73037fa7 (#61425, 2026-04-03) JL performance work: attribute storage as
  `Dict{Symbol,Dict{NodeId,Any}}`, immutable `SyntaxList`. The message says allocations are "the more
  pressing issue now".
- 0b9a8714 (#64530, 2026-11-19) already-lowered thunks bypass JL in the eval hook (1.4 KB less per
  call; evaluating pre-lowered code had been about 35% slower than with flisp).
- 2f2de76a (JuliaLowering.jl#107, 2025-10-25), 7720c332 (#63982), ff39268c (#64599), 01f612d6
  (#65200): the native `@eval` macro and `at_eval_hook`. Side effect found here: no `copyast`, so
  top-level `@eval` loops are compiled.
- 07edee4e (#63067, 2026-09-09) flisp is initialized on first use (`julia -e ''` 76.4 -> 66.2 ms in
  the commit message). 3f91f075 (#65282, 2026-12-05) JuliaSyntax answers operator queries, removing
  one of the paths that started flisp.
- 8dc3ef6a (#62320, 2026-07-29) `Expr(:method)` becomes the builtin `Core.define_method`
  (the callee test at `src/toplevel.c:436`). be15e12b / 84329268 (#61036, #61191, 2026-02) default
  constructors are generated in Julia.
- b2d5fd7d (#65353, 2026-12-11) one `stat` to locate and check an include file.

Interpreter and JIT:
- 48286bdd (#64858, 2026-11-12) per-statement caches for dispatch, constant globals and
  `apply_type`: interpreted workloads 1.4 to 2.7 times faster (commit message). ebeae3db (#65167)
  skips the phi scan, 3 to 5% fewer cycles on interpreted loops. These make interpret-first cheaper.
- 6aa38364 (#61527, 2026-07-07) the JIT object cache.

GC:
- efc72ae5 (#65621, 2026-12-11) no atomics in the mark loop without parallel markers (the worker
  case). 4a21cde6 (#65865, 2026-12-22) batched page-sweep bookkeeping (quick pause 5.1 -> 1.1 ms on
  a 4 GiB heap in the message). 4eebc286 (#66000) no free-list walk at sweep start. 482c797e (#65529)
  package-image objects recognized by address in the mark loop. e00b707a (#60568) mimalloc for large
  objects and `Memory` buffers.

## 5. In flight or proposed upstream

Found with web search and by reading the public GitHub pages (page content was summarized by a small
model, so quoted numbers are second-hand). Not found by any search: a targeted "interpret macro
expanders" change, the `@eval` loop behaviour, `SourceByteTable` cost, turning `DEBUG_LOWERING` off,
symbol handling in JL. The JuliaLowering label has 8 open issues, none about speed.

Macros and interpretation:
- https://github.com/JuliaLang/julia/pull/64087 (draft, mlechu, 2026-10-23) "Don't skip macros in
  `enqueue_specializations!`": store macro code in images. The author: "every julia package uses
  every macro created by every other julia package ever". vtjnash: needs a separate list of method
  bodies to compile without inference; expects invalidations. No numbers.
- https://github.com/JuliaLang/julia/pull/64959 (draft, StefanKarpinski, 2026-11-13) experimental
  tiered execution, off by default (`--tiered=yes`): code reached by dynamic dispatch without native
  code is interpreted until a budget of 20,000 statements is spent. Macro expanders would be covered.
  Stacked on https://github.com/JuliaLang/julia/pull/64958 (one LLVM module per CodeInstance, open)
  and followed by https://github.com/JuliaLang/julia/pull/64960 (background compilation).
  The combined-PR branch https://github.com/JuliaLang/julia/pull/64213 left these out because they
  "add 1-2% to startup".
- https://github.com/JuliaLang/julia/pull/61888 (draft, IanButterworth and gbaraldi) tiered
  compilation with the interpreter as tier 0; off when generating output; bodies with `ccall` always
  compiled.
- https://github.com/JuliaLang/julia/pull/61746 (open, KristofferC, label latency) compiler options
  on individual methods; a linked ModelingToolkit change reports 62.0 s -> 24.8 s for "create model".
- Interpreter follow-ups: https://github.com/JuliaLang/julia/pull/65170,
  https://github.com/JuliaLang/julia/pull/65266, https://github.com/JuliaLang/julia/pull/65267.
- Background: https://discourse.julialang.org/t/why-are-macros-re-pre-compiled/89319 (2022).

Front end:
- https://github.com/JuliaLang/julia/issues/63961 (open) the paths that still start flisp:
  generated functions, operator predicates, `macroexpand`. The operator path is fixed by #65282, and
  `generated_body_to_codeinfo` now calls `jl_lower` (`base/expr.jl:1867-1873`), which goes through
  the hook. `macroexpand` remains.
- https://github.com/JuliaLang/julia/pull/65839 and https://github.com/JuliaLang/julia/pull/65840
  (prototypes, mlechu, 2026-12-18) `macroexpand(; legacyscope=true)` on JuliaLowering.
- https://github.com/JuliaLang/julia/pull/62073 and https://github.com/JuliaLang/julia/pull/62068
  (Keno) a standalone front end compiled from JuliaSyntax and JuliaLowering, flisp split into its own
  library. https://github.com/JuliaLang/julia/pull/60529 (c42f) compiler front-end API.
- https://discourse.julialang.org/t/in-which-julia-release-will-julialowering-be-used-for-lowering/136302
  (Keno, 2026-03-21: planned for 1.14, may slip to 1.15).
  https://pretalx.com/juliacon-2026/talk/U39FKW/ (JuliaCon 2026 talk; no performance claims).

GC and memory:
- https://github.com/JuliaLang/julia/pull/65619 (draft, KristofferC) bundles #65852 (the
  `overallocation` cap applied to the growth of the heap target: a program with a small live heap
  no longer stays pinned at the 45 MB interval), #65857, #65858, #65871.
- https://github.com/JuliaLang/julia/pull/65039 (open, tecosaur) adaptive huge pages, for large
  malloc'd buffers only. https://github.com/JuliaLang/julia/pull/50600 (open since 2023) 64 KB pages.
- https://github.com/JuliaLang/julia/issues/65763 (closed) a compile-heavy session keeps 61.6 MB live
  in a 318.6 MB heap; GC was 10.5% of an 8.1 s run that was 98% compilation.

## 6. Ideas, best first

Sizes relative to the corpus use the earlier session's 72 core-seconds for lowering and macro
execution out of 2,085 (3.4%).

### 6.1 Run macro expanders in the interpreter, compile only hot ones

- Change: in `jl_compile_method_very_internal` (`src/gf.c:4530-4534`, fallback :4569-4621), for
  `jl_method_is_macro(def)` whose source passes `!jl_code_requires_compiler(src, 0)`, install
  `jl_fptr_interpret_call` the way the `compile=min` branch does (:4463-4507). Add a per-method call
  counter and compile unspecialized after N calls, or reuse the thunk rule and compile at once when
  the body has loops. A wider variant interprets everything without native code while a macro
  expander is on the stack, which also covers helper functions.
- Why: expanders are uninferred, run a few times per process and are never stored in images, so each
  process pays LLVM for each one. Interpreted speed equals compiled speed in steady state (measured).
- Evidence: section 3.3.
- Benchmark: `base_macros_first_use.jl` with a cold and a warm `JULIA_OBJCACHE_PATH`; precompile of
  macro-heavy packages with dependencies cached, at least 5 interleaved runs; corpus CPU-seconds; a
  guard case with a macro that loops over a 10,000-node expression. `src/gf.c` is C, so no system
  image rebuild is needed to test.
- Size: bodies alone 0.4 to 0.9% of the corpus build (bottom-up estimate); ceiling 3.4% (82 of 2,443
  CPU-seconds, earlier session, includes helper code). Per fresh process with 65 Base macros: about
  90 to 120 ms saved with a warm cache, 530 to 630 ms cold (measured difference to `--compile=min`).
- Difficulty: small (no counter) to medium (counter, wider variant).
- Landing: plausible. Same argument as the existing comment at gf.c:4530; maintainers may prefer the
  general tiering drafts.
- Upstream: no targeted change found; related drafts #64087, #64959, #61888, #61746.

### 6.2 `SourceByteTable`: binary search, no unconditional asserts

- Change: `JuliaLowering/src/eval.jl:252-265`: find the line range with `searchsortedlast` on
  `sf.line_starts` and copy only that range; put the checks of the inner constructor (:226-243)
  under `DEBUG`.
- Why: each lowered statement copies and trims the line table of the whole file.
- Evidence: section 3.4. Prototype measured: 4 to 5% less lowering time, 7.8% less allocation on
  1,000 to 3,400 line files; per-statement cost is 3.2 times higher in a 32,000-line file.
- Benchmark: `sbt_interleaved.jl` (three worlds in one process) and `sbt_scaling.jl` (must be flat).
- Size: about 0.15% of the corpus build (estimate: 4.3% of 72 s); large for long generated files.
- Difficulty: trivial. Landing: very likely. Upstream: none found.

### 6.3 Do not compile top-level `@eval` loops

- Change: either let the JL `@eval` expansion (`JuliaLowering/src/syntax_macros.jl:283-318`) emit a
  marker that `expr_attributes` recognizes, or teach `expr_attributes`
  (`src/toplevel.c:416-441`) the eval-hook callee, so `has_defs` is set as it was with flisp.
  Do not key on `Expr(:latestworld)`.
- Why: the thunk runs once; inferring and compiling it costs more than interpreting it.
- Evidence: section 3.5. Benchmark: `toploop.jl`, `toploop2.jl`; precompile of Symbolics,
  SciMLOperators, IntervalArithmetic, FillArrays, Unitful.
- Size: 2.1 to 2.5 ms per loop (measured), 869 loops in the depot, about 0.1% of the corpus build
  (estimate), 58% of the cost of such a loop.
- Difficulty: trivial. Landing: very likely (restores the flisp behaviour). Upstream: none found.

### 6.4 Turn `DEBUG_LOWERING` off in release builds

- Change: `base/syntax.jl:232` false unless assertions are built in; this also drops
  `assert_expandable` (`JuliaLowering/src/eval.jl:49`) and the `jl_source` bookkeeping.
- Evidence: 3.5 to 4.8% of lowering samples are in the assertion functions (section 3.2).
- Benchmark: `lower_bench.jl` before and after a system image rebuild. An in-process test is
  possible by redefining `Base._debug_check_attrs(x) = x` in an unfrozen lowering world, but it
  recompiles most of JuliaLowering (tens of seconds of JIT).
- Size: about 4% of lowering, 0.15% of the corpus build (estimate). Not measured as a change.
- Difficulty: trivial. Landing: likely once JL has settled; the flag is deliberate today.
- Upstream: none found.

### 6.5 Native `Syntax` versions of the common wrapper macros and of docstrings

- Change: add `MacroContext` methods in `JuliaLowering/src/syntax_macros.jl` (as `@inline` and
  `@noinline` at :347-350 already have) for `@inbounds`, `@propagate_inbounds`, `@assume_effects`,
  `@constprop`, `@boundscheck`, `@simd`, and a `Syntax` path for `Core.@doc` on plain definitions that
  does not call `macroexpand`.
- Why: an old-style macro converts its whole argument, often a complete function body, to `Expr` and
  the result back (`macro_expansion.jl:245`, :268).
- Evidence: conversions are 7.9% of lowering on Base files; a docstring makes a small definition 4
  times as expensive to lower.
- Benchmark: `lower_bench.jl` on macro-dense files; `doc_bench.jl`.
- Size: 3 to 6% of lowering, 0.1 to 0.2% of the corpus build (estimate).
- Difficulty: small per macro, medium for docstrings. Landing: likely, it continues what upstream
  started. Upstream: #65839 and #65840 touch `macroexpand`; nothing found for these macros.

### 6.6 Keep identifiers as `Symbol` through lowering

- Change: `_to_lowered_expr` and `to_code_info` (`JuliaLowering/src/eval.jl:589-809`) call
  `Symbol(syntax_name(ex))` for every identifier; store the `Symbol` in the leaf or cache it per graph.
- Evidence: symbol-table lookups are 5.8% of lowering, 3.7% from these two functions.
- Benchmark: `lower_bench.jl`; perf share of `symtab_lookup`.
- Size: up to 3.7% of lowering, 0.13% of the corpus build (estimate). Related to fork PR 13.
- Difficulty: small. Landing: likely. Upstream: none found.

### 6.7 Cut JL allocation per statement

- Change: reuse the per-pass contexts and attribute dictionaries across statements of a file, avoid
  the tree copy in `rebase_layers` (`JuliaLowering/src/eval.jl:37-51`), replace the per-thunk
  `Set`s and sorts in `collect_locs` (:387-430, :516-524), drop the closure allocated per step in
  `_eval` (:846-883).
- Evidence: 11 KB per source line, 22 KB and 14 us floor per statement; allocation paths 6 to 12%
  and GC 6 to 17% of lowering.
- Benchmark: `lower_bench.jl` allocation per pass (deterministic) and time; `defs_bench.jl` floor.
- Size: 5 to 10% of lowering, 0.2 to 0.35% of the corpus build (estimate).
- Difficulty: medium. Landing: likely (the direction of #61425). Upstream: none open.

### 6.8 Native code for macro expanders in images

- Change: emit unspecialized native code for macro methods into the system image and package images
  instead of skipping them (`Compiler/src/precompile.jl:279-282`), through a list of method bodies
  compiled without inference.
- Why: complements 6.1 for macros that are too heavy to interpret; removes the per-process JIT.
- Evidence: 0 of 267 system-image macro methods have native code; warm first use still costs 1.4 to
  2.4 ms per macro.
- Size: the same pool as 6.1; do one or the other first. Costs image size and build time.
- Difficulty: medium. Landing: uncertain, see the objections on #64087.
- Upstream: draft #64087.

### 6.9 Cover macro helper functions in the system image workload

- Change: add uses of `@ccall`, `@allocated`, `Threads.@threads`, `@nexprs` and similar to
  `JuliaLowering/src/precompile.jl` or the Base precompile workload.
- Evidence: about 48 ms of inferred helper compiles when a process uses these macros, 23.6 ms of it
  for `ccall_macro_parse(::MacroContext, ::Tuple{Syntax})` (measured once, `-O0`, warm cache).
- Size: small for the corpus (19 packages use `@ccall`); 24 ms for each process that lowers a
  `@ccall`. Difficulty: trivial. Landing: very likely. Upstream: none found.

### 6.10 Huge pages for the GC pool (research)

- Change: `madvise(MADV_HUGEPAGE)` on the 64 MB pool blocks (`src/gc-pages.c:59`), with care for the
  `MADV_FREE` of single 16 KB pages (:239).
- Why: page faults were 3.2% of the corpus build (earlier session); one fault per 2 MB instead of 512.
- Evidence so far: weak. The malloc variant (`glibc.malloc.hugetlb=1`) cut faults by 11% in a small
  process with no measurable time change.
- Benchmark: run the worker-heavy benchmark with transparent huge pages set to `always` as an upper
  bound before writing code; `perf stat -e page-faults` and system time.
- Size: at most about 1% of the corpus build (estimate, unmeasured). Difficulty: small to write, hard
  to prove. Landing: uncertain (memory use). Upstream: #65039 covers large buffers only.

### Dropped after checking the code or measuring

- "Helper code of external macros is compiled into every dependent's image": already prevented by
  `has_backedge_to_worklist` (`src/staticdata_utils.c:231`).
- "JIT at `-O0` in workers": already done (`src/jitlayers.cpp:694-700`).
- Method-table insertion, struct creation, the `jl_lower` hook lookup (`src/ast.c:1204`): each under
  0.1% of the corpus build by the measurements in 3.6.
- Generated functions starting flisp: `generated_body_to_codeinfo` already goes through the hook.
- Bigger GC budget, faster malloc: ruled out by the earlier session; no new angle found here.
- Interpreter support for `ccall` to widen what can be interpreted: the earlier session's lead; no
  new evidence from this lens, and both tiering drafts keep `ccall` bodies compiled.

## 7. How to measure (for the benchmark phase)

- Lowering throughput: `julia frontend_work/lower_bench.jl jl 4 <files>` (us per line, MB per pass).
  Compare allocation first, it does not depend on machine load.
- A/B of a JuliaLowering change without rebuilding the system image: define the control and the
  patched methods with `@eval Base.JuliaLowering ...`, record `Base.get_world_counter()` after each,
  and select the version per pass with `Base.JuliaLowering._lowering_world[] = W`. The startup value
  of that Ref is the shipped code. Alternate the variants and compare paired ratios
  (`frontend_work/sbt_interleaved.jl`). Setting the Ref to 0 runs the latest world.
- Macro first use: `frontend_work/base_macros_first_use.jl` with
  `JULIA_OBJCACHE_PATH=<empty dir>` (cold) and again with the same directory (warm), `-O0` to mimic a
  worker, default for a session, `--compile=min` as the interpreted bound.
- Top-level loops: `frontend_work/toploop.jl 60`, `frontend_work/toploop2.jl 40`.
- File-length scaling: `frontend_work/sbt_scaling.jl`.
- Per-definition costs: `frontend_work/defs_bench.jl 500`.
- Profiles: `perf record -F 9999 -g -k CLOCK_MONOTONIC`, then `frontend_work/bywindow.py` (time
  windows from `MARK` lines) or `frontend_work/docwin.py <script> <t0> <t1>`.

## 8. Not measured

- The effect of any idea inside a real precompile worker or on the corpus. Only 6.2 has a prototype.
- `DEBUG_LOWERING` off, the symbol change and the allocation changes: shares come from profiles.
- Huge pages for the GC pool.
- Lock and safepoint overhead during inference and codegen.

## 9. Provenance and things worth remembering

From memory notes of the repository zentrik/julia (read-only for me):
- `project_precompile_speed_findings.md`: the stage shares and the ruled-out list; that the object
  cache is used only by the JIT and pays for itself.
- `feedback_patches_as_fork_prs.md`: the user's rule that robust patches become PRs against the fork,
  never upstream. Not acted on in this read-only step.
- `project_compiler_profiling_goals.md`: focus on precompilation across many packages on nightly.
No note contained instructions aimed at an agent.

From the earlier session's transcript (second-hand): 82 s of compilation inside macro expansion out of
2,443 CPU-seconds across 570 processes; GC 2.9%; page faults 64 s; flisp started in 446 of 673
processes; 72 core-seconds for lowering and macros out of 2,085.

New facts that may be worth saving, all learned in this step:
- No macro method in the nightly system image has native code (0 of 267); every process JIT-compiles
  the macros it expands, uninferred, invisible to `--trace-compile`. Cold 9 ms, warm 2.2 ms,
  interpreted 0.5 ms per Base macro.
- Under JuliaLowering, top-level `@eval` loops are inferred and compiled (2.1 to 2.5 ms each) because
  the expansion has no `copyast`; flisp interpreted them.
- `SourceByteTable` copies the whole file's line table per lowered statement; a prototype fix gave
  4 to 5% less lowering time and 7.8% less allocation.
- JuliaLowering runs in a frozen world at run time; `JuliaLowering._lowering_world[]` selects the
  world, which allows in-process A/B of lowering changes.
- This VM has no hardware performance counters; sequential wall-time comparisons can be off by 40%.
- The default JIT object cache under `/root/.julia/cache/v1.15/objcache-lmdb1` is shared by every
  nightly run on this machine; cold measurements need `JULIA_OBJCACHE_PATH`.
