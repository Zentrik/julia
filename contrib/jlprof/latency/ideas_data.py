# Data for ideas.py: one idea(key, area, title, win, ease, land, proof, size, status, what, refs) per idea.
# Numbers are from a 4-core Linux VM with Julia nightly 1.15.0-DEV.1444 (fde6b21ac) unless a source is named.
# "fork PR n" = pull request n on zentrik/julia; "upstream PR n" = pull request n on JuliaLang/julia.

# ---- startup --------------------------------------------------------------------------------------------------------
idea("membarrier", "startup", "Register for `membarrier` before the first thread starts", 4, 5, 5, "A",
     "`julia -e 0` 41.0 -> 21.9 ms (-47%) with default threads; about 16-20 ms off every process exit",
     "fork PR 15, all checks green",
     "Since upstream PR 65692 (2026-12-22) the first `membarrier` call happens at exit with threads alive, where the kernel "
     "waits for an RCU grace period (15 ms measured). Registering while the process is single-threaded costs 0.02 ms.",
     "src/init.c, src/signals-unix.c")

idea("lazy-codegen", "startup", "Load libjulia-codegen and libLLVM on first use", 3, 2, 3, "A",
     "`julia -e 0` 19.4 -> 14.3 ms (-26%), `println` script 19.8 -> 14.5 ms; `-E 1+1` and a script that compiles get 4-5% slower (15 paired runs)",
     "prototype built and timed; no tests run, not reviewed",
     "Every process maps and initializes 132 MB of LLVM even when it runs only code from images. A resolver in the loader's trampolines can load the library at the first call that needs real code generation.",
     "cli/loader_lib.c, src/codegen-stubs.c; builds on upstream PR 62555")

idea("init-costs", "startup", "Trim small fixed costs of process start", 2, 4, 4, "A",
     "Every process start 5-6% faster: `julia -e 0` 19.4 -> 18.3 ms (15 paired runs)",
     "prototype built and timed; report unfinished, no tests run, not reviewed",
     "A set of independent small fixes, each 0.2-0.8 ms. Upstream will want instruction counts for each.",
     "src/processor.cpp, src/init.c, cli/loader_lib.c")

idea("sysimg-prefault", "startup", "Fault in the written part of the system image in one call; skip the unused slides bitmap", 2, 4, 4, "A",
     "`julia -e 0` 29 -> 25 ms (-15%) with the front of the image heap read into huge pages and the slides bitmap skipped; skipping the bitmap alone -6% (screening, 40 paired runs)",
     "prototype with switches, screened once; follow-up run did not happen",
     "Startup writes the native CodeInstances at the front of the image heap one page fault at a time, and reads a 1.6 MB relocation bitmap that is not needed when the image lands at its preferred address.",
     "src/staticdata.c")

idea("fewer-relocs", "startup", "Store function pointers of the system image as offsets", 2, 3, 3, "D",
     "Estimate 1-3 ms per start (117,109 dynamic relocations in sys.so today)",
     "idea",
     "`fvar_ptrs` and `clone_ptrs` are absolute pointers, so the dynamic linker relocates each one at every start.",
     "src/processor.h, src/staticdata.c")

idea("clean-ci-pages", "startup", "Keep CodeInstance pages clean at startup", 2, 2, 2, "D",
     "Estimate 3-5 ms per start and about 5 MB less private memory per process",
     "idea; the thunk part was tried and closed upstream (PR 63070)",
     "Entry-point thunks plus a side table for code pointers, so that loading an image does not write into every CodeInstance.",
     "src/staticdata.c")

# ---- REPL -----------------------------------------------------------------------------------------------------------
idea("repl-precompile", "REPL", "Close the precompile gaps of the REPL", 4, 4, 5, "C",
     "Compile time that would go away: first help query 75 ms, first Float64 matrix 130 ms, first error 190 ms, 3-18 ms before the first prompt",
     "prototype in progress",
     "The scripted session that produces the REPL's image does not cover these actions, so each session compiles them again.",
     "stdlib/REPL/src/precompile.jl, contrib/generate_precompile.jl")

idea("repl-blink", "REPL", "Do not make the next key wait for the prompt blink", 4, 5, 5, "C",
     "A key typed after a beep (backspace on an empty line, failed completion) waits up to 0.25 s: 0.372 s against 0.155 s measured",
     "prototype in progress",
     "`cancel_beep` polls with `sleep(.05)` until the 0.2 s blink is over. The wait can be woken instead.",
     "stdlib/REPL/src/LineEdit.jl")

idea("stacktrace-lookup", "REPL", "First stack trace: skip C frames early, read symbol tables only when needed", 4, 4, 4, "A",
     "First error at the REPL 235 -> 191 ms (-19%, 7 paired runs); resolving the first 22-frame backtrace 100 -> 48 ms",
     "fork PR 19; static analysis and tests pass, independent review cut off",
     "`stacktrace` looked up every C frame (loading the debug info of libjulia) and then dropped it, and the first lookup in an image read its whole symbol table although the name comes from the debug info. What remains is decompressing the debug sections of the system image (about 29 ms) and the line-table lookups.",
     "src/debuginfo.cpp, base/stacktraces.jl")

idea("repl-in-sysimage", "REPL", "Put the REPL stack into the system image", 4, 4, 2, "D",
     "Estimate about 100 ms off the time to a responsive prompt (130-170 ms today), for +0.5-1 ms on `-e 0` and 25-45 MB of image",
     "idea; a build setting (`INCLUDE_STDLIBS`), but it reverses the move to upgradable standard libraries",
     "The prompt is drawn early, then REPL, StyledStrings, Markdown and others load from their own images (104-111 ms).",
     "upstream issue 56268; upstream chose the early prompt (PR 64946) instead")

idea("pkg-mode", "REPL", "Shorten the first `]`", 3, 3, 2, "B",
     "Loading Pkg on the first `]` takes 195 ms (one run); a background preload hides it at the cost of 70 MB of mapped images",
     "idea",
     "Preload Pkg when the prompt is idle. Upstream declined background loading of the REPL itself.", "")

idea("edge-walk", "REPL", "Skip edge verification for an image whose dependencies are the whole session", 3, 3, 3, "D",
     "Estimate 8-12 ms at REPL start (21% of the REPL image load)",
     "idea",
     "When nothing but an image's own dependency closure is loaded, no method can have been added that invalidates its edges.",
     "src/staticdata_utils.c; upstream PR 65011 works nearby")

idea("sysimg-dirty-pages", "REPL", "Stop package loads from writing all over the system image", 3, 3, 3, "D",
     "Estimate 5-15 ms at REPL start and about 20 MB less private memory (the REPL stack dirties 33 MB of sys.so.ji)",
     "idea",
     "Cluster the objects that loading writes (method tables, backedge arrays, locks) or give backedge arrays spare capacity.",
     "src/staticdata.c, src/gf.c")

# ---- load -----------------------------------------------------------------------------------------------------------
idea("pkgimage-cow", "load", "No copy-on-write fault per pointer page of a package image", 2, 4, 3, "A",
     "Screening: heaps read into anonymous huge pages load Makie 3.5% and ODE 3% faster; Plots and DataFrames unchanged (6-9 paired runs)",
     "prototype with switches, screened once; follow-up run did not happen",
     "A package image is mapped privately from its file and relocated in place, so every page with a pointer is faulted and copied. Upstream had a read-into-huge-pages path (PR 63871) that the new image format (PR 64840) removed.",
     "src/staticdata.c")

idea("upstream-65931", "load", "Follow upstream's method activation and edge validation rework", 5, 2, 1, "B",
     "Upstream: -45% wall on a 665-package load; a reviewer expects about -17% on their TTFX suite once a JIT pitfall is fixed",
     "upstream draft PR 65931, pieces are merging; do not duplicate",
     "Benchmark it on `load.*` when it lands and port nothing.", "")

idea("upstream-65571", "load", "Follow upstream's backedges stored in the image", 3, 3, 1, "B",
     "Upstream: -6 to -12% load time, cache files +9%",
     "upstream draft PR 65571; its author doubts it is worth the complexity", "", "")

idea("load-gc", "load", "Fewer GC cycles during a top-level `using`", 3, 4, 3, "D",
     "Estimate 3-8% of load wall time",
     "idea; overlaps one commit of upstream PR 65931",
     "Loading allocates a lot of long-lived data; collections during the load find little garbage.", "base/loading.jl, src/gc-stock.c")

idea("load-prefetch", "load", "Prefetch dependency images on a cold page cache", 3, 4, 3, "D",
     "Estimate 20-50% of the I/O wait of the first load after boot; nothing warm",
     "idea",
     "The loader knows the whole list of images before it maps the first one; `posix_fadvise`/`readahead` can overlap the reads.",
     "base/loading.jl")

idea("load-io", "load", "Cache-file I/O hygiene", 1, 4, 3, "B",
     "Warm: under 0.5% of a load. Cold: estimate 25-250 ms for 257 images and 18 MB less to read",
     "idea",
     "No walk over the stored source text, one header read instead of three, seeks inside the buffer.", "base/loading.jl")

idea("load-memo", "load", "Memoize `entry_point_and_project_file` in the loading cache", 1, 5, 4, "B",
     "0.7 ms per `using Pkg` on Linux (367 of 747 `stat` calls repeat); several times that on Windows and macOS (estimate)",
     "idea", "", "base/loading.jl")

idea("load-thread", "load", "Map and relocate upcoming images on a helper thread", 3, 2, 2, "D",
     "Estimate 40-60 ms of wall time per large load on 2+ cores",
     "idea", "Listed as possible future work by the author of the new image format.", "src/staticdata.c")

idea("jll-lazy", "load", "Lazy library loading in JLL wrappers", 2, 3, 3, "D",
     "Estimate tens of ms on JLL-heavy stacks", "idea; lives in JLLWrappers.jl, not in Julia",
     "The standard library JLLs already load their libraries on first use.", "")

# ---- first call (TTFX) ----------------------------------------------------------------------------------------------
idea("macro-interp", "first call", "Run macro expanders in the interpreter", 4, 4, 3, "A",
     "First expansion of 200 new macros 3.90 -> 0.26 s (-93%), of about 90 Base macros 2.03 -> 0.70 s (-66%, -9% with a warm cache); a first script using `Test` 15% faster; a macro that loops 10,000 times 11-13% slower",
     "prototype built and timed with several workloads; no tests run, not reviewed",
     "No macro has native code in any image, so every process compiles each expander it uses with LLVM, uninferred. A compiled expander is not faster in steady state.",
     "src/gf.c")

idea("optnone-uninferred", "first call", "No LLVM optimization for uninferred code and big top-level thunks", 3, 4, 3, "A",
     "A test set with a loop over 120 `@test` lines runs in 0.77 s against 1.34 s (-42%, 5 paired runs); a first script using `Test` 6% faster, other first calls within noise (3 paired runs)",
     "prototype built and timed; stress tests cut off, not reviewed",
     "Code generated from uninferred source is all dynamic calls on boxed values; optimizing it buys nothing and usually it runs once. The pass that expands `julia.atomicmodify` has to become a required pass, or `optnone` code using `@atomic x += y` aborts.",
     "src/codegen.cpp")

idea("eval-loops", "first call", "Interpret top-level `for ... @eval ... end` loops again", 2, 5, 5, "C",
     "2.1-2.5 ms per loop; 869 such loops in 129 of 461 packages of the depot: about 2 s per depot build, 70-120 ms in the heaviest packages",
     "prototype in progress",
     "The new lowering marks these loops for compilation; the old one interpreted them. A regression fix.",
     "src/toplevel.c or JuliaLowering/src/syntax_macros.jl")

idea("print-one-io", "first call", "Compile printing once, not once per IO type", 4, 3, 2, "A",
     "Overlay prototype: same output over an 8.8 MB sweep, which ran in 110 s against 132 s, but printing a container to a file takes 1.1-5x as long per call once compiled",
     "prototype measured; the run-time cost has to be solved first",
     "Render arrays, types and collections through one buffer-backed IO type inside the big `show` methods (as `showerror` for MethodError does since upstream PR 64604) and put that family into the system image.",
     "base/arrayshow.jl, base/show.jl, contrib/generate_precompile.jl")

idea("jit-fixed-cost", "first call", "Cut the fixed cost of compiling one small function", 4, 3, 3, "C",
     "About 2.9 ms per small function with the cache off and 0.64 ms with a warm cache in a profiled run; hashing the cache key is 18% of the warm case",
     "profiled; four patches written (compression context, cache-writer wakeup, TLS read, shared invoke wrapper), never built",
     "Emission dominates: two LLVM functions per CodeInstance, pass managers, object copy and re-parse, debug objects, linking.",
     "src/jitlayers.cpp, src/codegen.cpp, src/debuginfo.cpp")

idea("inference-cache", "first call", "Follow upstream's cross-session cache of inferred code", 5, 1, 1, "B",
     "Upstream: -73% warm run on their TTFX suite. Here, with a warm object cache, inference is 85-90% of what is left of a first call",
     "upstream draft PR 65829, tracking issue 66035; merges into the nightly without conflicts, not built here",
     "Test it on `ttfx.*@warm` when it is ready.",
     "")

idea("objcache-lines", "first call", "Object-cache key independent of line numbers and checkout path", 4, 3, 4, "B",
     "Upstream issue: DataFrames tests take 8 s with all hits, 13 s after a one-line edit, 20 s from another folder",
     "prototype written, not built; upstream issue 65790 open, no PR",
     "A comment added at the top of a file shifts every debug location below it and misses the cache.",
     "src/objcache.cpp, src/codegen.cpp")

idea("small-code-model", "first call", "Small code model for the x86-64 JIT", 3, 5, 4, "B",
     "Earlier session: JIT CPU -7% in package builds, calls into session-compiled code 17-32% faster",
     "fork PR 11; ported to the nightly for first-call timing, not built",
     "",
     "src/jitlayers.cpp")

idea("objcache-compress", "first call", "Compress object-cache values", 2, 4, 4, "C",
     "4.1-4.8x more code fits in the 512 MiB limit (zlib level 1 over four caches); an upstream issue reports a 650 MB application recompiling for 2,000 s",
     "idea", "", "src/objcache.cpp; upstream issue 65791")

idea("trace-uninferred", "first call", "Show uninferred compiles in `--trace-compile`", 1, 5, 4, "D",
     "No speedup; makes macro expanders and top-level thunks visible in the existing tooling",
     "idea", "Print them as comments so that replayed trace files stay valid.", "src/gf.c")

idea("concrete-eval-interp", "compiler", "Concrete evaluation without compiling the callee", 3, 3, 3, "C",
     "Nested JIT compilation is 8.5-8.8% of one inference entry with a warm object cache (sampled)",
     "idea",
     "Inference compiles a callee with LLVM only to run it once on constant arguments; the interpreter with a step budget could do that.",
     "Compiler/src/abstractinterpretation.jl")

idea("tiering", "first call", "Interpret first, compile when hot (tiered execution)", 5, 1, 2, "B",
     "No upstream numbers. Stand-ins here: a trivial function 19 us interpreted against 2361 us compiled; a printing toy 38 ms against 356 ms",
     "upstream drafts PR 64959, 64960, 61888; the design is contested", "", "")

idea("link-cached", "first call", "Link cached native code without regenerating its IR", 4, 2, 1, "B",
     "Upstream prototype: whole-process time with a warm cache -8% to -43%",
     "upstream PR 66025 closed, on the list of tracking issue 66035", "", "")

# ---- precompile -----------------------------------------------------------------------------------------------------
idea("opt-builds", "precompile", "PGO + LTO + BOLT builds by default, trained on package builds", 4, 3, 3, "B",
     "Official 1.14.0-rc1 `+opt` binaries build 224 packages 17% faster (3 rounds); upstream's suite: precompile -12.6%, cold run -16%, load -8%",
     "exists upstream as an experimental build flavour; no `+opt` nightly to download",
     "The compiler itself runs faster. The training workload today is the system image build only.", "contrib/optimized")

idea("image-objcache", "precompile", "Object cache for package-image code", 5, 2, 2, "B",
     "Fork PR 18: an unchanged rebuild takes 26-43% less wall time and 57-72% less CPU; cold builds not slower",
     "fork PRs 17 and 18 (other sessions, experimental); upstream draft PR 64480 overlaps",
     "Earlier session: with symbol counters normalized, 82-100% of the instructions of a package are in functions whose IR is unchanged after a typical edit or a dependency bump.",
     "src/aotcompile.cpp")

idea("only-what-ran", "precompile", "Native code in an image only for what the workload ran", 5, 3, 2, "C",
     "Toy workload: the code that was only inferred costs as much LLVM time (1.12 s) as the code that ran (about 1.1 s). If that held, 10-25% of precompile CPU",
     "to be measured on real packages",
     "An image gets native code for everything that was inferred. The rest could keep its IR and compile on first use "
     "(the persistent object cache then keeps the result). Upstream chose the opposite so far.",
     "Compiler/src/precompile.jl")

idea("image-early", "precompile", "Compile the image while the workload still runs", 4, 2, 2, "B",
     "Single packages 27% faster to build (38% with TPDE as the JIT); 265 packages on 4 cores 1.5% (noise), 10% with TPDE; images 8-19% larger",
     "fork PR 10, rewritten (other session)",
     "",
     "src/aotcompile.cpp")

idea("chain-priority", "precompile", "Give the critical chain of packages the CPU, not only the slot", 3, 3, 3, "C",
     "The same Parsers build takes 11.6 s in a small environment and 31.5 s in a large one. Estimate 3-7% wall on 4 cores",
     "idea; pre-test with fewer worker slots is free",
     "Per-environment builds are bound by one chain of 2-9 packages (90-99% of wall time) while 4 other workers share the cores.",
     "base/precompilation.jl, src/aotcompile.cpp")

idea("share-identical", "precompile", "Share identical code between versions of a method", 3, 3, 3, "B",
     "LLVM instructions per package -2 to -14% (MathOptInterface -14%, TiffImages -12%, DataFrames -2%); total build time falls by about half as much",
     "fork PR 16 (other session); the wrong-backtrace case is fixed with a table of calls (0.9% of the system image)",
     "",
     "src/aotcompile.cpp")

idea("compile-once", "precompile", "Compile once: reuse what the workload compiled for the image", 1, 1, 1, "B",
     "Sharing the JIT's IR with the image was built and is not faster; using its machine code is estimated to make one package a third slower",
     "tested in fork PR 10 (other session): not worth pursuing",
     "A package's precompile workload is compiled at `-O0`, run once and thrown away; then the image compiles the same functions at `-O2`. The prototype keeps the module the JIT emits and compiles it at `-O2` on background threads into the image, so IR is emitted once.",
     "src/jitlayers.cpp, src/aotcompile.cpp")

idea("optlevel-images", "precompile", "Honour `@optlevel` in package images", 2, 3, 3, "D",
     "Estimate 2-3% wall for packages that ask for a lower level (Plots, GR, PrettyTables, Revise, JET, every JLL)",
     "upper bound being measured",
     "The documented per-module level reaches the JIT only; image shards all use the session level.", "src/aotcompile.cpp")

idea("spec-signatures", "precompile", "Stop inferring compilation signatures speculatively", 2, 4, 2, "B",
     "Upstream: 1 in 20 of those signatures is ever compiled in a session; -1.3 to -4.3% on their run metrics. In a precompile worker each one is also compiled into the image: estimate 1-4% of precompile CPU",
     "upstream PR 65322 and 65321 open; the precompile side is unmeasured",
     "", "Compiler/src/types.jl")

idea("dup-specializations", "precompile", "Precompile widely shared Base specializations once", 3, 3, 4, "B",
     "Earlier session: 13% of compile time in a 299-package build is a signature that another package compiled too; the share owned by Base is unknown (estimate 3-6% of CPU)",
     "idea; needs the owner breakdown first",
     "A specialization of a Base method for Base types is stored only in the images of the packages that call it.", "contrib/generate_precompile.jl")

idea("serial-overlap", "precompile", "Overlap the serial steps of image output", 2, 3, 3, "D",
     "Estimate 2-4% of the wall time of a chain-bound build",
     "idea", "Module split and bitcode writing can start on a helper thread while the heap is serialized.", "src/aotcompile.cpp, Compiler/src/precompile.jl")

idea("jobserver-wait", "precompile", "Blocking waits instead of polling in the jobserver", 1, 4, 4, "D",
     "Estimate 0.5-1.5% wall on builds that keep all cores busy", "idea",
     "`uv_sleep(100)` and a 5-100 ms backoff wait for tokens today.", "src/aotcompile.cpp, base/precompilation.jl")

idea("objcache-key", "precompile", "Cheaper object-cache key in the JIT", 1, 4, 4, "B",
     "The key costs 0.9% of build CPU, nearly all in writing bitcode just to hash it", "idea", "", "src/objcache.cpp")

idea("throw-optnone", "precompile", "No optimization for specializations that always throw", 1, 4, 3, "D",
     "Estimate 0.5-1% of build CPU (4.5% of the specializations in the system image return `Union{}`)", "idea", "", "src/codegen.cpp")

idea("tpde", "precompile", "TPDE as a fast back end", 4, 1, 1, "B",
     "Earlier session: a 299-package build 25% faster, but image code about 2x slower and no line tables",
     "fork PRs 1, 2, 9; ported to the nightly for first-call timing, not built",
     "",
     "")

idea("small-fixes", "precompile", "Small wastes found in the build profile", 2, 5, 4, "B",
     "0.2-1.1% of build CPU each: IR verifier at emit and at shard read-back, flisp start, dedup rehash, worker launch compiles, preferences recompile, pre-save collections, symbol cache, single-target multiversioning",
     "fork PRs 3-8 and 12-14; all nine apply to the nightly, not yet built or timed together; PR 12 duplicates upstream PR 65222",
     "",
     "")

idea("gc-first-touch", "compiler", "Commit GC pages in batches", 2, 4, 3, "C",
     "First write to a fresh 16 KB page costs 3.1 us; 0.8-1.1 us with huge pages populated ahead (kernel microbenchmark only)",
     "patch written and microbenchmarked, not timed in Julia",
     "Pre-fault pool pages in larger steps (`MADV_POPULATE_WRITE`) instead of one fault per page.",
     "src/gc-pages.c")

idea("inference-micro", "compiler", "Cheaper bookkeeping in inlining and source decoding", 1, 4, 4, "C",
     "Inlining is 15-17% of an inference entry, decoding method source 3.6%; estimate 2-5% of inference time, under 1% of a build",
     "idea", "Keep one inflated copy per callee and per method in the interpreter instead of decoding per frame.",
     "Compiler/src/ssair/inlining.jl, Compiler/src/utilities.jl")

# ---- front end ------------------------------------------------------------------------------------------------------
idea("source-byte-table", "front end", "Binary search in `SourceByteTable` instead of a copy per statement", 1, 5, 5, "A",
     "Lowering three Base files: -4.0 to -4.6% time, -7.8% allocation (research prototype, 7 paired rounds); far more for long generated files",
     "small patch written by a research agent; to be finished",
     "The line table of the file is copied for every statement that is lowered.", "JuliaSyntax/JuliaLowering")

idea("lowering-micro", "front end", "Lowering: assertions off in release, Symbols kept, fewer allocations, native macros for wrappers", 1, 3, 3, "D",
     "Each 3-10% of lowering time, which is 3.4% of a package build", "ideas", "", "JuliaLowering")


# ---- state of each idea: pr (open on the fork), measured (patch measured, PR to follow), proto (prototype being built),
# upstream (upstream's own work to follow and test); everything else is an idea ---------------------------------------
STATE = {k: v for v, ks in {
    "pr": "membarrier small-code-model image-early share-identical tpde small-fixes stacktrace-lookup image-objcache",
    "measured": "source-byte-table optnone-uninferred lazy-codegen init-costs sysimg-prefault pkgimage-cow macro-interp print-one-io compile-once",
    "proto": "repl-precompile repl-blink gc-first-touch objcache-lines "
             "eval-loops jit-fixed-cost optlevel-images chain-priority only-what-ran concrete-eval-interp",
    "upstream": "upstream-65931 upstream-65571 inference-cache tiering link-cached spec-signatures opt-builds",
}.items() for k in ks.split()}

META = dict(
    line="Julia 1.15.0-DEV.1444 (fde6b21ac, 2026-12-24) · Linux x86-64, 4 cores · list updated 2026-12-25",
    lede="Ideas for making Julia start, load packages, run first calls and precompile faster, ranked by the size of the win "
         "and by how easy each is to write and to land. Sizes are tagged with where the number comes from. Robust patches are "
         "open as pull requests on the fork zentrik/julia, none upstream.")

# What the earlier profiling session measured (precompilation of many packages), for the page. Same table shape as baseline.py.
PRIOR = dict(
    note="From the earlier session (2026-12-24): the 299 most-downloaded packages in one environment, 673 package images, "
         "built with `Pkg.precompile()` on 4 cores with nightly 1.15.0-DEV.1421 and profiled with jlprof. Each profile is one "
         "run, and on that machine timed differences under about 8% are not evidence. Its open leads (PGO and LTO builds, "
         "sharing identical code, compiling once, a fast back end for throwaway code) are in the ranked list.",
    groups=[
        dict(title="Where a 299-package precompile spends its time",
             note="Source build with fork PRs 3 to 8: 521 s wall, 1,974 CPU-seconds, the 4 cores 95% busy. The official "
                  "nightly had nearly the same shares in 660 s.",
             cols=["Stage", "Core time", "What it is"], num=[False, True, False],
             rows=[["LLVM compiling the package images", "52.3%", "machine code 530 core-seconds, IR optimization 492, splitting into parts 52; no single pass above 14%"],
                   ["Type inference and Julia's optimizer", "14.5%", ""],
                   ["JIT for the packages' own workloads", "11.1%", "compiled at `-O0`, run once, thrown away"],
                   ["Loading dependencies", "4.7%", "1.7% of the build re-validates methods and backedges"],
                   ["Lowering and macros", "3.4%", "macro code is compiled again in every build"],
                   ["Writing the image", "2.6%", ""],
                   ["Running code", "2.4%", ""],
                   ["Process start and exit", "2.1%", "about 100 ms per image"],
                   ["Emitting LLVM IR for the image", "1.8%", ""],
                   ["Idle cores", "about 5%", ""]]),
        dict(title="How the cost is spread", wrap=True, cols=["Fact", "Number"], num=[False, False],
             rows=[["Concentration", "15 of 673 images take half of all CPU; the top 10% take 85%; 564 images cost under 1.5 s each"],
                   ["One package built alone", "57 to 78% of its wall time runs on one core: its workload (inference and the `-O0` JIT) must finish before image code generation starts"],
                   ["More cores (replay of the scheduler, simulated)", "530 / 295 / 213 / 150 / 145 s at 4 / 8 / 16 / 32 / 64 cores; from 16 cores one chain of dependent packages sets the time"],
                   ["Same signature compiled in several package builds", "160 s, 13% of traced compile time"],
                   ["Duplicate code entering LLVM", "7.65% of IR instructions over 17 packages (0 to 20.9%) duplicate another version of the same method"]]),
        dict(title="What it led to on the fork", note="All open; none reviewed or merged yet.", wrap=True,
             cols=["Pull request", "Change", "Measured"], num=[False, False, False],
             rows=[["fork PR 3", "Skip LLVM's IR verifier when emitting images in release builds", "1.14% of the build's CPU (profile share)"],
                   ["fork PRs 4, 5, 6 and 7", "Fixed costs of every image build: worker launch, starting flisp, hashing when deduplicating, a preferences lookup that packages invalidate", "four small packages build 7 to 25% faster; about 1% of a 33-package build, inside the noise"],
                   ["fork PR 8", "Skip the collections before writing an image when they cannot matter", "0.9% (profile share, not an A/B)"],
                   ["fork PR 11", "Small code model for the x86-64 JIT", "JIT -6.6%, about 0.8% of the build; calls made by session-compiled code 17 to 32% faster at run time"],
                   ["fork PRs 12, 13 and 14", "No verifier when image parts are read back; a small cache in front of the symbol table; no multiversioning annotation with one CPU target", "about 0.6%, 0.3% and 0.2% of the build"],
                   ["fork PRs 2 and 9", "TPDE back-end experiments, on top of fork PR 1", "for the throwaway JIT code only: -7% wall; for images too: -25% wall, but code about 2x slower on one test and images 12.9% larger"],
                   ["fork PR 10", "Experiment: compile the image while the package's workload still runs", "rewritten since: single packages -27% wall (-38% with TPDE); 265 packages on 4 cores -1.5% (noise), -10% with TPDE"],
                   ["fork PR 16", "Share identical code between versions of a method", "LLVM work -2.3 to -13.7% per package (instruction counts); the wrong-backtrace case is fixed with a 279 KB table"],
                   ["fork PR 17", "Emit an image's code in the same order in every build", "needed before image code can be reused from the object cache; build time unchanged"],
                   ["fork PR 18", "Compile package images as units that the object cache can reuse (experimental)", "unchanged rebuild -26 to -43% wall, -57 to -72% CPU; cold builds not slower"],
                   ["fork PR 19", "Skip C frames when resolving a stack trace", "first error at the REPL -19%; first stack trace 100 -> 48 ms"]]),
        dict(title="Tested and ruled out", wrap=True, cols=["Idea", "Result"], num=[False, False],
             rows=[["A faster malloc (mimalloc, jemalloc)", "no difference over three rounds"],
                   ["Helper threads for the JIT", "nightly emits each batch as one module, so there is nothing to share out"],
                   ["Turning off Loop Strength Reduction", "up to 63% of back-end time for one package, but a 3D stencil ran 52% slower; belongs in LLVM"],
                   ["Backedge arrays when images load", "at most 0.3%"],
                   ["A larger GC budget in precompile workers", "0 to 3% for 300 MB more memory per worker"],
                   ["More scheduler slots, priorities for code generation threads", "no gain in the replay"],
                   ["Skipping passes on `jfptr` wrappers, merging the wrappers, separating the IRCE cleanup, a cheaper dependency check", "no gain"],
                   ["Removing duplicate versions before LLVM", "under 1 to 2% (estimate): which versions are duplicates is only known after inference"]]),
    ])
