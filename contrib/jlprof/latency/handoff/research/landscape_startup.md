# Landscape: process startup and time to first REPL prompt

Lens: from `exec` of the `julia` binary to `julia -e 0` finishing, and to an interactive REPL prompt that responds.
Source read: `/opt/jl/src` at `fde6b21ac` (nightly 1.15.0-DEV.1444, 2026-12-24). Binary inspected: `/opt/jl/nt/bin/julia` (same commit).
Written 2026-12-25.

## 0. Headlines

1. **Fresh regression, trivial fix, measured.** Since #65692 (2f2e0992, merged 2026-12-22/23) every Julia process on Linux makes its first `membarrier(MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED)` call at exit, when it already has several threads. The kernel then runs `synchronize_rcu()`. Here that call takes 8-24 ms. Registering while the process is still single-threaded takes 0.06 ms. Simulating the fix with an `LD_PRELOAD` shim on the unmodified nightly took `julia --startup-file=no -e 0` from 43.7 ± 4.0 ms to 27.7 ± 2.8 ms (30 runs each). No upstream issue found.
2. **`libjulia-codegen` + `libLLVM` are loaded and initialized eagerly and cost about a third of what is left.** With `JULIA_LOAD_CODEGEN_LIB=0` and the membarrier shim, `-e 0` takes 20.8 ± 7.3 ms against 30.9 ± 8.3 ms with the shim alone (40 runs each).
3. **An interactive prompt that answers costs about 100 ms more than `-e 0`, and almost all of it is loading nine stdlib package images.** Measured here: InteractiveUtils and its dependencies 42 ms, REPL 55-73 ms. About 40% of that is edge verification and backedge insertion, about 55% is the C-side restore. Loading them dirties 33.4 MB of the system image heap (8,342 pages) and takes 15.6k minor faults.
4. **First-use gaps in the REPL are precompile coverage gaps.** Four methods are JIT-compiled before the first prompt (3.4-18 ms). First `?sin` compiles about 75 ms of code, first `Matrix{Float64}` display about 130 ms, first error with a backtrace about 190 ms. First `]` loads Pkg in 195 ms.
5. After items 1 and 2, what remains of `-e 0` is mostly page faults: 3,902 minor faults per start, 42% on `sys.so.ji`, 17% on libLLVM, 16% on `sys.so`.

All timings in this report come from a 4-vCPU VM that was running a Julia source build at the same time (load average 1.5-4.5). They are indicative. The orchestrator's suite should re-measure everything. Sections 7 to 9 give the recipes, the limits and the scripts.

## 1. How it works today

### 1.1 Launcher and dynamic loading

| Step | Where | Notes |
|---|---|---|
| `main` calls `jl_load_repl` | `cli/loader_exe.c` (140 lines), `cli/loader_lib.c:495-512` | |
| `libjulia.so` constructor `jl_load_libjulia_internal` | `cli/loader_lib.c:295-492` | Blocks signals, walks `dep_libs` (line 24), `dlopen`s each with `RTLD_NOW` (`load_library`, 49-128) |
| libstdc++ probe | `cli/loader_lib.c:283-290`, `cli/loader_library_probe.c:137-214` | No fork since ac4ee59e (#60254) |
| `libjulia-internal` | loaded in the same loop | Statically links mimalloc (`Make.inc:1485-1503`) and libstdc++ pieces (#60248) |
| `libjulia-codegen`, which pulls in `libLLVM` | `cli/loader_lib.c:413-418` | Eager unless `JULIA_LOAD_CODEGEN_LIB` is false (efbb50fd, #62555, added to test the stubs in `src/codegen-stubs.c`) |
| `dlsym` of every exported runtime and codegen function into trampoline slots | `cli/loader_lib.c:444-463` | Not measured separately |

File probing in one traced start (`strace_e0.txt`): 70 `openat` calls, 28 of them failed. `/etc/ld.so.cache` is opened 7 times (glibc drops its mapping after each `dlopen`). libstdc++ is opened 4 times after 6 failed candidates. 9 failed `glibc-hwcaps` probes. 20 `readlink` calls from three walks over the same path components.

Relocation work done by `ld.so`, counted with `readelf -r` on the nightly:

| Library | Size | `R_X86_64_RELATIVE` | Symbolic (GLOB_DAT + 64 + JUMP_SLOT) | Flags |
|---|---|---|---|---|
| `libLLVM.so.23.1jl` | 132.8 MB | 72,811 | 5,792 | no `-Bsymbolic`, no DT_RELR, 41,278 dynsyms |
| `libjulia-codegen.so` | 6.2 MB | 1,500 | 1,503 | BIND_NOW |
| `libjulia-internal.so` | 5.2 MB | 5,863 | 617 | BIND_NOW |
| `sys.so` | 89.1 MB | 117,109 | 128 | 2.8 MB `.rela.dyn`; relocations dirty 236 pages |
| `libstdc++.so.6.0.34` | | 1,913 | 4,332 | |

The 117,109 relocations in `sys.so` exist because `fvar_ptrs` and `clone_ptrs` are stored as absolute pointers (`src/processor.h:60-164`); `gvar_offsets` in the same struct are 32-bit offsets and need none.

### 1.2 `jl_repl_entrypoint` and `jl_init_`

`src/jlapi.c:1166-1240`: `uv_setup_args` (1176), `libsupport_init` (1181, calls `setlocale`), `jl_parse_opts` (1188), `jl_resolve_sysimg_location` and `jl_preload_sysimg` (1204-1208), `jl_init_` (1210), `true_main` (1222), `jl_atexit_hook` (1237).

`jl_preload_sysimg` (`src/staticdata.c:3817-3850`) `dlopen`s `sys.so`. `jl_image_get_split_ji` (4085) finds `sys.so.ji`, and `jl_image_read_ji` (3925-3981) maps the heap with `MAP_PRIVATE` at the preferred base, then `malloc`s and reads the loader metadata. In the trace the first 32 KB of the `.ji` are read three times before the 141.5 MB `mmap`, and the metadata arrives in one 2,080,560-byte `read` that takes 1.0 ms.

`jl_init_` (`src/init.c:715-834`): libunwind init (739), `jl_safepoint_init` (743), libuv and stdio (750-753), `jl_install_default_signal_handlers` (808, creates the first extra thread), `jl_gc_init` (810), `jl_adopt_image_constants` (823), `jl_init_root_task` (829), `jl_init_box_caches` (830), then `_finish_jl_init_` (833).

`_finish_jl_init_` (`src/init.c:589-662`): `jl_check_cpu_target` (599), `jl_load_sysimg` (602, `load_sysimg_target` in `src/processor.cpp:37-229`), **`jl_init_codegen` (604)**, `jl_restore_system_image` (607), `jl_init_serializer` (620), threads (640-642), then every module `__init__` (646-657).

### 1.3 System image restore

Format from e584da7e (#64840), now `format_version` 19. Parsed from the nightly's `sys.so.ji` with `ji_parse.py` (section 9):

| Item | Value |
|---|---|
| File | 143,609,520 bytes |
| Heap | 141,528,576 bytes (34,553 pages); pointer-containing part 102,110,080 bytes (24,929 pages) |
| `preferred_base` | `0x400000000180` (`h.preferred_base = !worklist ? 0x400000000000 + payload_start : 0`, `src/staticdata.c:3758`) |
| Loader metadata | 2,080,555 bytes, read with one `read()` and freed after load |
| of which `slides` | 1,595,472 bytes (bitmap, 7,480,210 relocations). **Not used when the image lands at its preferred base** (`jl_apply_slides` returns at once, `src/staticdata.c:2466`) but still read |
| of which `fptrs` | 363,760 bytes: 45,470 entries for 23,503 native CodeInstances on 1,094 heap pages |
| of which `binds` | 15,139 bytes (gap list): 13,539 binds on 1,047 pages, all in the first sixteenth of the heap |
| Imports | 88 (87 `IMPORT_FUNCTION`, 1 `IMPORT_SPECIAL`) |

**13,451 of the 13,539 binds (99.4%) point at two runtime functions**: 11,830 at `jl_fptr_const_return` (`JL_INVOKE_CONST = 2`) and 1,621 at `jl_fptr_args` (`JL_INVOKE_ARGS = 1`). The mapping is `jl_resolve_import` (`src/staticdata.c:2372-2379`) and `jl_invoke_api_callptr` (`src/julia_internal.h:427-431, 484-488`). They cannot be slides because `libjulia-internal` is at a randomized address.

884 of the 1,047 bind pages are also written by `jl_update_all_fptrs` (`src/staticdata.c:2507-2559`), which stores `specptr.fptr` / `invoke` and flags into each native CodeInstance. Union of both: 1,257 pages. That is close to the 1,384 written pages upstream reports for the pointer-containing part of the heap in `-e ''` (section 2.1).

Phases inside `jl_restore_system_image_from_stream_` (`src/staticdata.c:4323-4637`): resolve imports (4353-4365), provisional types and bindings (4368-4401), `jl_apply_slides` and `jl_apply_binds` (4406-4407), specials and `export_jl_sysimg_globals` (4409-4433), type cache finalization under `typecache_lock` (4438-4495), external MethodInstances via `jl_specializations_get_linfo` (4498-4503), fixups (4518-4580), `jl_update_all_gvars` and `jl_update_all_fptrs` (4588-4590).

**Package images have `preferred_base == 0`** (same line 3758), so every package image is always slid. They are placed in a reserved 64 GB range (`pkgimage_range_alloc`, `src/staticdata.c:137-177`, from #65529) for the GC's address check, not to avoid relocation.

### 1.4 Base and stdlib initialization

`Base.__init__` (`base/Base.jl:622-657`): `reinit_stdio`, `init_depot_path`, `init_load_path`, `init_active_project`, `start_profile_listener`, `start_sigint_listener` (594-620, spawns listener tasks), `init_frontend` (`base/client.jl:854-861`, turns on JuliaSyntax and JuliaLowering).

`Base._start` (`base/client.jl:869-938`) calls `Core.set_edition(Main, edition_for_active_project(LATEST_EDITION))`. That is `base/loading.jl:1092`: four `statx` calls and a TOML parse of the active `Project.toml` on every start.

The system image contains Base plus FileWatching, Libdl, Artifacts, SHA, Sockets, LinearAlgebra, Random (`base/sysimg.jl:84-99`). `Base.BuildSettings.INCLUDE_STDLIBS` overrides the list (`base/sysimg.jl:79-81`, set through `--buildsettings`, `base/Base_compiler.jl:387-393`). BLAS libraries are not opened at startup (strace).

flisp is no longer started at init (`src/ast.c:205-213`, 07edee4e #63067). `-e 0` and `-e 1+1` take the same time (51.7 ± 6.6 against 52.6 ± 8.2 ms, 25 runs each).

### 1.5 Exit

`jl_atexit_hook` (`src/init.c:248-369`): `Base._atexit`, finalizers (309), libuv teardown (311-355), **`jl_safepoint_suspend_all_threads` (357)**, `jl_teardown_codegen` (365).

`jl_safepoint_suspend_all_threads` (`src/threading.c:594`) calls `jl_safepoint_suspend_thread` for each other thread, and that calls `jl_membarrier()` (`src/safepoint.c:432`, added by #65692). The first call runs `jl_init_membarrier` (`src/signals-unix.c:1905-1928`), which registers with the kernel.

### 1.6 REPL

`run_main_repl` (`base/client.jl:739-761`):

1. `show_early_prompt` (`base/client.jl:686-706`, #64946) prints the banner and a placeholder `julia> ` in raw mode. Skipped on Windows, on a non-TTY, with `TERM=dumb`, or when `atreplinit` hooks exist.
2. `load_InteractiveUtils()` and `load_REPL()` (`base/client.jl:517-541`) go through `require_stdlib` (`base/loading.jl:3639-3646`). These are package images, not part of the system image.
3. `REPL.run_repl` (`stdlib/REPL/src/REPL.jl:781-808`), `run_frontend` (1804-1832), `setup_interface` (1373), `LineEdit.query_colors` (`stdlib/REPL/src/LineEdit.jl:195-216`, sends 18 OSC queries and does not wait for the answers), then the real prompt.

Files opened between the early and the real prompt, in order (strace): Base64, StyledStrings, JuliaSyntaxHighlighting, Markdown, InteractiveUtils, Printf, Dates, Unicode, REPL, then the history file and `libpcre2`. The banner also opens the JIT object cache (`objcache_notice`, `base/client.jl:669`, LMDB files under `~/.julia/cache/v1.15/objcache-lmdb1/`).

Pkg mode is a dummy prompt until `]` is pressed; then `load_pkg()` runs on another thread (`stdlib/REPL/src/REPL.jl:1557-1558`).

Each package image is two files. The `.so` is opened with `RTLD_LAZY` (`jl_dlopen_pkgimage`, `src/staticdata.c:4814-4826`; macOS uses its own Mach-O mapper since #65219). The `.ji` heap is mapped privately inside the reserved 64 GB range and then relocated in place.

REPL precompilation is a scripted session on a fake pty (`stdlib/REPL/src/precompile.jl:73-98`). System image precompile statements are in `contrib/generate_precompile.jl:23-108`.

Loading a package image, Julia side: `_include_from_serialized` (`base/loading.jl:1575`) calls `jl_restore_package_image_from_file`, then `ReinferUtils.insert_backedges_typeinf` (1621) which runs `insert_backedges` (`Compiler/src/reinfer.jl:123-140`), `scan_new_code!` (142-161), `verify_method` (235), and `store_backedges` (`Compiler/src/typeinfer.jl:1032`).

## 2. Where time goes: `julia --startup-file=no -e 0`

### 2.1 Upstream's breakdown (commit message of e584da7e, #64840)

Medians of 60 runs on "a reasonably fast Linux machine", warm caches. These predate the membarrier regression.

| Phase | Old format (ms) | New format (ms) | New format, forced slide (ms) |
|---|---|---|---|
| Process start, libraries | 11.6 | 11.7 | 12.6 |
| Open the image | 0.7 | 2.0 | 2.1 |
| Runtime, GC, codegen setup | 3.3 | 3.3 | 3.6 |
| Relocation | 104.3 | 3.6 | 66.0 |
| Symbols | 6.6 | 0.0 | 0.0 |
| Types, gvars, fptrs | 0.9 | 1.5 | 1.4 |
| Threads, flisp, `__init__`s | 2.4 | 3.3 | 2.6 |
| `-e ''` and exit hooks | 1.2 | 2.2 | 1.3 |
| Process exit | 13.2 | 5.0 | 12.3 |
| Total | 144.1 | 32.6 | 101.6 |

4 KiB pages of the system image touched by `julia -e ''`, from the same commit message:

| | Image pages | Written | Read only | Faults |
|---|---|---|---|---|
| Old format | 35,926 | 24,500 | 2,321 | 51,260 |
| New format | 34,444 | 1,388 | 740 | 3,302 |
| of which the pointer-containing heap | 24,749 | 1,384 | 626 | 3,182 |

In the new format there are still more faults than touched pages. A written page usually faults twice: once to map it and once to copy it.

Other upstream numbers:

- levy, closing #63065: `julia -e nothing` went from 68 ms and 28,112 faults (1.14.0-beta2) to 12 ms and 4,845 faults (1.15.0-DEV.1290), x86_64 Linux.
- Ian Butterworth, #64946, M5 Pro, medians of 12 interleaved pty runs: `julia -e ''` 24 ms; `julia>` shown at 32 ms; `1+1` answered at 96 ms. Python 3 shows its prompt at 51 ms.

### 2.2 This machine, by time (hyperfine `-N`, warm cache)

| Configuration | Mean ± σ (ms) | Min (ms) | Runs |
|---|---|---|---|
| default | 43.7 ± 4.0 | 39.3 | 30 |
| membarrier registered early (`LD_PRELOAD` shim) | 27.7 ± 2.8 | 23.7 | 30 |
| default (second session) | 54.1 ± 7.3 | 39.7 | 40 |
| membarrier shim | 30.9 ± 8.3 | 21.7 | 40 |
| `JULIA_LOAD_CODEGEN_LIB=0` | 47.7 ± 13.0 | 27.5 | 40 |
| shim and `JULIA_LOAD_CODEGEN_LIB=0` | 20.8 ± 7.3 | 14.6 | 40 |
| default, earlier session | 47.9 ± 6.1 | 39.6 | 25 |
| `JULIA_LOAD_CODEGEN_LIB=0`, earlier session | 35.6 ± 3.6 | 31.0 | 25 |

Thread settings make no visible difference: default 42.5 ± 4.9, `-t4` 41.4 ± 4.1, `-t4,1 --gcthreads=4,1` 44.1 ± 3.9 (20 runs each).

CPU time (user + system, from the same hyperfine output) separates the two effects:

| Configuration | Wall (ms) | CPU (ms) |
|---|---|---|
| default (30-run session) | 43.7 | 30.9 |
| membarrier shim (30-run session) | 27.7 | 28.2 |
| default (25-run session) | 47.9 | 31.8 |
| `JULIA_LOAD_CODEGEN_LIB=0` (25-run session) | 35.6 | 22.5 |
| shim and `JULIA_LOAD_CODEGEN_LIB=0` (40-run session) | 20.8 | 19.1 |

The membarrier wait is off-CPU: the default run has 13-16 ms of wall time that is not CPU, and the shim removes it. That is why CPU profiles do not show it. The codegen library and LLVM cost about 9 ms of CPU.

### 2.3 This machine, by CPU phase

`perf record -e cpu-clock -F 20000 -g`, 8 runs summed, classified by stack with `phases_e0.py`. Sampling inflates CPU by about 40% (43.2 ms sampled against about 31 ms unsampled), so read the percentages.

| Phase | Share of CPU samples | Notes |
|---|---|---|
| Loading and initializing `libjulia-codegen` + `libLLVM` | about 30% | 17.0% relocation in `ld.so` (difference against the `JULIA_LOAD_CODEGEN_LIB=0` profile), 11.2% static constructors and faults inside libLLVM, 1.5% `jl_init_codegen` |
| System image restore | 19.5% | `jl_apply_binds` 10.3% (90% of it page faults); `export_jl_sysimg_globals` 2.4%; fptr updates and the rest 6.7% |
| Other `dlopen`s in the loader constructor | 8.4% | libjulia-internal and the other `dep_libs` |
| Open and read the image | 4.5% plus about 3.3% | `dlopen` of `sys.so`; the 2 MB metadata `read()` shows as kernel copy and page zeroing |
| Module `__init__`s | 4.5% | `Sys.__init__` (`__init_build`) 0.8%, `reinit_stdio` 0.6% |
| `Base._start` | 4.2% | parse of `"0"` 1.2-1.6%, `edition_for_active_project` 1.0% |
| `jl_load_sysimg` | 4.1% | includes a `std::sort` of the clone table, 1.3% (`src/processor.cpp:198-203`) |
| `ld.so` initial link | 3.5% | |
| Other `jl_init_` and `_finish_jl_init_` | 5.9% | `jl_symbol` 1.6%, permanent allocations 1.0%, `jl_init_serializer` 1.1%, `jl_init_common_symbols` 0.6% |
| CPU feature detection | 1.9% | `tp::compute_features_on_current_core`; CPUID traps in a VM |
| Exit hooks | 1.3% | |

The rows overlap slightly and do not sum to 100%. The classifier left 12.8% of samples without a phase (stacks that do not reach a known frame); the CPU feature and kernel `read` rows come from those, by leaf symbol.

One oddity, not investigated: with `JULIA_LOAD_CODEGEN_LIB=0` the exit hook costs more CPU (2.56 ms sampled per run against 0.54 ms). The A/B wall times in 2.2 already include it.

### 2.4 This machine, by page fault

`perf record -e page-faults -c 1 -d`, one run: 3,902 minor faults.

| Mapping | Faults | Share |
|---|---|---|
| `sys.so.ji` | 1,646 | 42.2% |
| `libLLVM.so` | 657 | 16.8% |
| `sys.so` | 619 | 15.9% |
| anonymous memory | 377 | 9.7% |
| `[heap]` | 151 | 3.9% |
| unresolved | 141 | 3.6% |
| `libjulia-internal.so` | 92 | 2.4% |
| everything else | 219 | 5.6% |

`/usr/bin/time`, 5 runs: about 3,900 minor faults and about 87 MB maximum RSS each.

My 1,646 faults on `sys.so.ji` are fewer than upstream's 3,302. The likely reason is fault-around on this kernel, which maps neighbouring pages on a read fault; the roughly 1,257 copy-on-write faults remain either way.

### 2.5 Cold page cache

Not measured. I did not evict the nightly's files, because that would have disturbed the orchestrator's baseline run. What can be said from the warm numbers:

- A start touches four large files through `mmap`: `sys.so.ji` (143.6 MB), `libLLVM` (132.8 MB), `sys.so` (89.1 MB) and the two runtime libraries (11.3 MB). Nothing large is `read()` except the 2.08 MB of loader metadata.
- With a cold cache every file-backed fault becomes a disk read with read-around. `read_ahead_kb` is 128 on this VM, so the 657 faults on libLLVM, 619 on `sys.so` and the read faults on `sys.so.ji` each pull in up to 128 KB. That is an upper bound of roughly 80 MB for each of libLLVM and `sys.so`; the true figure depends on how the touched pages cluster.
- `sys.so.ji` is the best placed of the three: #64840 moved what startup writes to the front, so those pages are one contiguous 5 MB run. Upstream counts another 740 read-only pages elsewhere in the image.
- libLLVM is the worst placed: startup touches it only for relocation and static constructors, spread over the file. Idea 3 (lazy load) would remove those reads from processes that never compile. This may be the largest cold-start effect on the list, and it is the least certain.
- `sys.so` is touched for 117,109 relocations (236 pages) and for the code that startup runs, spread over 66.5 MB of `.text` with four clone targets.

Measure with `startup.e0.cold` and `repl.prompt.cold`; count major faults with `/usr/bin/time -v` and read bytes with `/proc/self/io` or `iostat`.

### 2.6 The membarrier finding in detail

- Call chain: `jl_atexit_hook` (`src/init.c:357`) → `jl_safepoint_suspend_all_threads` → `jl_safepoint_suspend_thread` (`src/safepoint.c:432`) → `jl_membarrier` → `jl_init_membarrier` (`src/signals-unix.c:1905`) → `membarrier(MEMBARRIER_CMD_REGISTER_PRIVATE_EXPEDITED)`.
- Kernel behaviour: `sync_runqueues_membarrier_state` only issues `smp_mb()` when `mm_users == 1`, and otherwise calls `synchronize_rcu()`. This is from my memory of `kernel/sched/membarrier.c`. The measurements below agree with it.
- `strace -T`, 6 runs: the REGISTER call took 11.4, 11.3, 11.3, 19.2, 8.3, 19.2 ms. A seventh traced run (`strace_e0.txt`) shows 19.9 ms. The `MEMBARRIER_CMD_PRIVATE_EXPEDITED` call that follows took 35-59 µs in the three runs I checked.
- `jl_init_membarrier` is `static` and only reachable through `jl_membarrier()` (`src/signals-unix.c:1930-1934`). The first thread is created by `jl_install_default_signal_handlers()` at `src/init.c:807-808` (`pthread_create` at `src/signals-unix.c:1636`). A `jl_membarrier()` call placed before that line registers while single-threaded.
- At exit there is one `jl_membarrier()` per other thread (`src/threading.c:594-603`), so a process with many threads also pays one expedited barrier (about 50 µs here) per thread. Small, but it could be one barrier for all.
- In-process, 3 runs: first `ccall(:jl_membarrier, ...)` took 21.9, 13.1, 24.3 ms.
- Python `ctypes` test, 3 rounds: 0.056-0.058 ms single-threaded; 7.96, 11.95, 10.15 ms with a second thread alive.
- Kernel here: 6.18.44, `CONFIG_HZ=250`, `CONFIG_PREEMPT_NONE`. A grace period is shorter with `HZ=1000`, so the cost is smaller on typical desktop kernels. Not measured.
- Scope: every Julia process exit on Linux, so also every precompile worker and every test subprocess. The same first-use cost hits the first `^C` (`src/signal-handling.c:713`) and `Threads.atomic_fence_heavy()` (`base/atomics.jl:402`).
- Upstream: nothing at HEAD (`git log -S jl_init_membarrier` shows only #60311). Web search on 2026-12-25 found no issue. The PR page for #65692 has no comment about cost.

## 3. Where time goes: interactive REPL

### 3.1 Timeline (pty harness `repl_trace.py`, one run each)

| Event | Time |
|---|---|
| Early prompt (banner and placeholder) | 22.5 ms (with `--trace-compile`); 38.3 ms in the first run of the session |
| Real prompt | 132.5 ms; 172 ms under a light strace; 213 ms in the first run of the session |
| `40+2` answered | 11.8 ms after the keys were sent |
| Tab completion of `printl` | 7.9 ms |
| `?sin` | 97.6 ms |
| `]` (Pkg mode) | `load_pkg()` 194.8 ms, measured separately |

### 3.2 Stdlib loads before the real prompt (`Base.TIMING_IMPORTS`, two runs)

| Package image | Load (ms) | `.ji` size | `.so` size |
|---|---|---|---|
| Base64 | 1.6 / 1.6 | 0.15 MB | 0.02 MB |
| StyledStrings | 27.7 / 25.3 | 3.91 MB | 2.43 MB |
| JuliaSyntaxHighlighting | 2.6 / 2.3 | 0.61 MB | 0.23 MB |
| Markdown | 8.6 / 8.3 | 2.71 MB | 1.21 MB |
| InteractiveUtils | 1.7 / 1.6 | 0.82 MB | 0.07 MB |
| Printf | 0.3 / 0.4 | 0.20 MB | none |
| Dates | 6.9 / 6.6 | 2.17 MB | 0.26 MB |
| Unicode | 0.2 / 0.2 | 0.09 MB | none |
| REPL | 54.6 / 64.7 | 14.66 MB | 14.27 MB |
| Total | 104.2 / 111.0 | 25.3 MB | 18.5 MB |

Every `__init__` reports 0.0-0.1 ms. A separate run timed the two entry points directly: `load_InteractiveUtils()` 41.7 ms, `load_REPL()` 62.1 ms. Rule of thumb from this table and from Pkg (132.9 ms, 41.4 MB): about 3.2 ms per MB of `.ji`, with StyledStrings the outlier at 7 ms per MB.

Order matters. The first image that specializes widely used Base methods pays for first touches of system image pages. Dates takes 11.3 ms when loaded before the InteractiveUtils chain and 7.2 ms after it. StyledStrings is the first large image in the default order, which is why it costs twice the rule of thumb.

Dependencies, from the stdlib `Project.toml` files: Markdown needs Base64, StyledStrings and JuliaSyntaxHighlighting; InteractiveUtils needs Markdown; Dates needs Printf; REPL needs all of the others (Printf only indirectly, through Dates) plus FileWatching and Sockets, which are in the system image.

### 3.3 What a stdlib load does to the system image (`smaps_probe2.jl`)

| Package | Minor faults | `sys.so.ji` RSS growth | `sys.so.ji` Private_Dirty growth |
|---|---|---|---|
| Base64 | 792 | 5.6 MB | 0.9 MB |
| StyledStrings | 4,646 | 27.8 MB | 12.7 MB |
| JuliaSyntaxHighlighting | 444 | 1.0 MB | 1.1 MB |
| Markdown | 1,093 | 4.8 MB | 2.1 MB |
| InteractiveUtils | 221 | 0.3 MB | 0.3 MB |
| Dates | 617 | 1.3 MB | 0.7 MB |
| REPL | 6,275 | 7.1 MB | 14.2 MB |

Whole stack, from `smaps_probe.jl` (one run):

| Mapping | Before | After InteractiveUtils | After REPL |
|---|---|---|---|
| `sys.so.ji` Private_Dirty | 6.6 MB | 25.1 MB | 39.9 MB |
| `sys.so.ji` RSS | 63.9 MB | 114.7 MB | 122.8 MB |
| Process Private_Dirty | 27.4 MB | | 107.8 MB |
| Anonymous memory (dirty) | 12.2 MB | | 44.2 MB |
| Minor faults | 7,020 so far | +8,614 | +7,008 |

So the loads dirty 33.4 MB of the system image (8,342 pages). That is 2.7 times what they dirty in their own heaps: the package images' `.ji` mappings end with 7.4 MB (REPL), 2.0 MB (StyledStrings), 1.4 MB (Markdown) and 1.4 MB (Dates) dirty. The REPL figure equals its whole pointer-containing region (1,846 pages), so relocation writes every pointer page of a package image. I did not attribute the 32 MB of new anonymous memory.

Loading StyledStrings records zero invalidations (`jl_debug_method_invalidation`), so the writes are ordinary bookkeeping.

Page-fault stacks while loading Base64 and StyledStrings (`perf record -e page-faults -c 1 -g`; 10,143 faults in the process, 6,070 under `require_stdlib`; counts are inclusive and overlap) name the writers:

- `jl_specializations_get_linfo_`: 1,738 faults. It inserts external MethodInstances into system image Methods. Inside it: `smallintset_insert_` 644, and `_jl_mutex_wait` 889 process-wide. Taking a Method's `writelock` writes to the Method object, so the lock alone dirties a page.
- `store_backedges`: 1,576 faults, of which `jl_method_instance_add_backedge` 1,340. Most land in `jl_array_grow_end` (1,482 process-wide) and in the write barrier (`jl_gc_queue_root`, 1,390 self). My reading of these stacks, not checked against the array code: the backedge array of a system image MethodInstance has no spare capacity, so the first push reallocates its storage and the barrier then writes the header of the array object, which lives in the image.
- `jl_apply_binds` 1,121 and `jl_apply_slides` 523, on the package image's own pages.
- Type cache lookup and insertion 576; `jl_append_method_roots` 343.
- `dlopen` of the image's `.so`: 838.

Rough cost per fault, an estimate: the CPU profile of section 3.4 spends 30% of the process in `exc_page_fault` (`do_wp_page` alone 11.6%), about 78 ms of sampled CPU for about 22.6k faults, so about 3.5 µs sampled and perhaps 2.5 µs unsampled per fault. On that basis page faults are about 40% of the StyledStrings load (4,646 faults in 27 ms).

### 3.4 CPU phases of the stdlib loads

`perf` cpu-clock 20 kHz, one run of `Base.load_InteractiveUtils(); Base.load_REPL()`, classified with `phases.py`.

| Phase | REPL | InteractiveUtils and dependencies |
|---|---|---|
| `store_backedges` | 22.0% (41% of it in page faults) | 18.7% (49%) |
| Edge verification excluding the store | 21.0% | 17.0% |
| MethodInstance lookup and insertion | 14.6% | 21.8% |
| Method activation | 12.1% | 7.1% |
| Type uniquing | 7.2% | 9.6% |
| Other C restore | 7.1% | 5.8% |
| `jl_apply_slides` | 6.3% (86% faults) | 3.7% |
| Symbols | 3.6% | 5.1% |
| `jl_apply_binds` | 2.6% | 1.9% |
| Julia-side loading logic | 1.5% | 4.3% |
| `dlopen` of the `.so` | 0.7% | 1.4% |

Inside three of those phases, both chains together (`verify_leaf.py` on the same profile):

- **Edge verification (806 samples).** The per-edge fast paths already work: only 0.7% of the samples reach `ml_matches`. `verify_call` (`Compiler/src/reinfer.jl:781`) accepts an edge when the expected method dominates its signature (808), when every method that could match was already present when the image was built (`sig_contributors_world`, 815-833), or through interference sets (834-894). What is left is the walk itself: self time of `verify_method` 40.4% and `verify_call` 11.3%, `IdDict` operations (`jl_eqtable_*`) about 10%, `jl_sig_contributors_world` with `foreach_top_nth_typename` about 8-13%, `jl_promote_cis_to_current` 5.1%, `jl_mi_cache_insert` 4.0%. Only 5% of these samples are in page faults.
- **`store_backedges` (862 samples).** Write barrier on image objects 28.7% (83% of it page faults), mutex lock and unlock 25.5%, array growth 23.8%, self 13.5%.
- **Method activation (413 samples).** `jl_type_intersection_env_s` 26.2%, `jl_object_id` 10.4%, typemap insertion 6.5%.

What the REPL image asks the loader to do (`ji_parse.py` on its `.ji`): resolve 34,479 imports (22,699 pointers into other images, 4,824 external MethodInstances, 3,807 types, 2,300 symbols, 826 code pointers), apply 316,084 binds and 241,626 slides, and run 15,395 object fixups and 4,109 type fixups. It holds 1,901 native CodeInstances.

Upstream issue #56268 ("Regression in startup time to full REPL", open since 2024-10) reached the same split: about 58% in edge verification at the time, and Tim Holy's comment that baking code into the system image avoids these checks.

### 3.5 Compilation during a REPL session (`--trace-compile-timing`)

| When | Compile time | Main methods |
|---|---|---|
| Before the first prompt | 3.4 ms (18.0 ms in the first run) | `print(::IOContext{TTY}, ::String)`, `println(::IOContext{TTY})`, `getindex(::RefValue{Any})`, a StyledStrings `getface` reducer |
| Tab completion and `?sin` | 74.7 ms | `mapfoldl_impl(identity, merge, _, ::Vector{Face})` 27.6 ms, `TypeEgal{Markdown.MD}` 12.9 ms, `setindex!(::Vector{Module}, ...)` 9.8 ms |
| `[1.5 2.5; 3.5 4.5]` | 129.1 ms | `show(::IOContext{REPL.LimitIO{TTY}}, ::MIME"text/plain", ::Matrix{Float64})` 53.2 ms, `hvcat` 36.3 ms, `alignment` 16.0 ms |
| `sqrt(-1)` | 189.2 ms | `showerror` kwcall for `DomainError` 65.5 ms, `print(::IOContext{TTY}, ::LazyString)` 38.5 ms, `print(..., ::String, ::Float64)` 29.1 ms |

The REPL workload covers `display([1 2; 3 4])`, `? reinterpret`, a `BoundsError` and a `MethodError`, but not `Float64` matrices, `DomainError`, or the banner path on a real `IOContext{TTY}`.

## 4. Upstream changes since 2025-06

| Commit | PR | Date | What changed | Effect |
|---|---|---|---|---|
| e584da7e | #64840 | 2026-12-11 | New image format: preferred base address, slides and binds, import table, loader metadata freed after load | `-e ''` 144.1 → 32.6 ms (their machine); pages written 24,500 → 1,388 |
| 2f2e0992 | #65692 | 2026-12-22 | `jl_membarrier()` after publishing a thread suspension | Correctness fix. Adds 8-24 ms to every process exit on this machine |
| fc15447d | #64946 | 2026-11-16 | Banner and placeholder prompt before the REPL stdlib loads | Prompt shown at 32 ms instead of 93 ms (M5 Pro); `1+1` still answered at 96 ms |
| 8f603333 | #63890 | 2026-11-23 | JuliaLowering is the default front end | Together with #63067: `-e 0` and `-e 1+1` cost the same here, so simple evaluation does not pay for flisp |
| 07edee4e | #63067 | 2026-09-09 | flisp context built on first use | `-e ''` 76.4 → 66.2 ms (min of 15, one core) |
| ceca355e | #64064 | 2026-11-25 | Relocation positions as bitmaps | `-e nothing` 61.5 → 57.2 ms; 369M → 184M instructions |
| ad844508 | #61649 | 2026-08-06 | Split images: heap in `.ji`, code in `.so` | Makes mapping the heap possible |
| cf93ea6d | #61459 | 2026-04-09 | System image CRC stored at build time | No checksum pass at startup |
| 55cff6d8 | #64012 | 2026-10-23 | No checksum of split package images at load | One less full read of both files per load |
| af622845 | #65219 | 2026-12-18 | Package images mapped without dyld on macOS | `using CairoMakie` 1376 → 1110 ms (M4 Pro) |
| 482c797e | #65529 | 2026-12-08 | Package image heaps in one reserved 64 GB range | GC skips header loads; explains `pkgimage_range_alloc` |
| c0763cba | #61474 | 2026-05-21 | Image objects permanently marked; `image_remset` | GC never walks the image |
| efbb50fd | #62555 | 2026-07-29 | `JULIA_LOAD_CODEGEN_LIB` to skip `libjulia-codegen` | Test hook for the codegen stubs; the basis for a lazy load |
| f36882f7, ac4ee59e | #60248, #60254 | 2025-11/12 | `libjulia-internal` without libstdc++; libstdc++ probe without `fork` | Cheaper, more hermetic loader |
| 69a336ca | #65092 | 2026-11-20 | Launcher is a PIE with full RELRO (`-z now`) | Security; all PLT slots bound at load |

Also relevant: d93b1a32 (#65190, no shared library for package images without code), e70d2051 (#65863, binary search for image frames), 8bc7df26 (#63871, package image object sections in huge pages; superseded in part by #64840), 7a242333 (#64061), 10318849 (#59362), cbea8cf2 (#59227, optional zstd images), 6aa7e639 (#64208, REPL type instabilities that caused invalidations), 76ffa8c2 (#62780, REPL history search modes on demand), d3d0b4ba (#65319).

## 5. In flight or proposed upstream

- **#63065** (levy, closed 2026-12-15): "The system image restore writes almost every page of the image at every start". Resolved by #64840. https://github.com/JuliaLang/julia/issues/63065
- **#63069** pre-relocated ("prelinked") images and **#63070** thunks for runtime entry points (levy): closed as superseded. #63070 reported 25,831 residual pointers → 3, and 15.8 → 7.9 ms on a 365 MB pre-relocated image. https://github.com/JuliaLang/julia/pull/63070
- Discourse, "Compiled application startup time under 10ms for 368MB sysimage" (same author, 2026-09-09), with a companion thread on incremental system images; no core-developer replies when I read them: https://discourse.julialang.org/t/compiled-application-startup-time-under-10ms-for-368mb-sysimage/139313 and https://discourse.julialang.org/t/building-an-incremental-sysimage-in-seconds-instead-of-minutes/139352
- **#64213** "Combined TTFX-improving PRs" (KristofferC, integration branch, closed unmerged): #64840, #65011 (defer image binding backedge scans; 2-10% fewer instructions when loading packages), #64635, #64998, #64732, #62658, #63890. PRs #64958, #64959 and #64960 were left out because each adds 1-2% to startup (my paraphrase). That shows how closely upstream watches startup. https://github.com/JuliaLang/julia/pull/64213
- Upstream runs TTFX benchmarks on PRs and on master, with `startup`, `startup_load` and `load` sub-scores: https://perf.julialang.org/ttfx . #64840 scored `startup` 0.39. The membarrier regression should be visible there from 2026-12-23. I could not read the charts (the page needs JavaScript).
- **#64946** discussion: Ian Butterworth chose not to load the REPL on a background thread. Draft #65026 (christiangnrd) shows only the banner early. https://github.com/JuliaLang/julia/pull/64946
- **#56268** (open): REPL startup regression since the REPL left the system image; no plan recorded. https://github.com/JuliaLang/julia/issues/56268
- The commit message of #64840 names possible follow-ups: relocations applied lazily "like dyld's lazy fixups", and a format that "should make it easier to parallelize relocation".
- Julia 1.13 highlights: startup about 20% faster than 1.12 (69 → 57 ms). https://julialang.org/blog/2026/09/julia-1.13-highlights/
- Official builds and PGO: a search-result summary, which I did not check against the thread itself, says Keno wrote in an October 2026 forum post that the team may soon build official binaries with PGO. The thread it most likely refers to: https://discourse.julialang.org/t/performance-gain-of-building-julia-from-source/139894
- juliaup's launcher sits in front of most `julia` invocations and adds its own start cost. I found no measured figure. Related thread: https://discourse.julialang.org/t/start-julia-interpreter-directly-skipping-juliaup/127923
- Not found: any issue or PR about the membarrier cost at exit, about loading `libjulia-codegen` lazily, or about moving the REPL back into the system image.

## 6. Ideas

Ordered by size of win times ease. "Estimate" marks anything not measured. Benchmark names are from `/home/user/julia/contrib/jlprof/latency/suite.py`.

### 1. Register for `membarrier` while the process is single-threaded

- **Change:** in `jl_init_` (`src/init.c`), call `jl_membarrier()` once before `jl_install_default_signal_handlers()` at line 807-808, which creates the first thread. That runs the lazy `jl_init_membarrier()` (`src/signals-unix.c:1905-1934`) while the process has one thread. It is one line, or a small `jl_membarrier_init()` if the extra barrier syscall is unwanted. Linux and FreeBSD only; Windows and macOS have their own `jl_membarrier` with no registration step.
- **Why:** with one mm user the kernel does a memory barrier; with more it waits for an RCU grace period.
- **Win:** measured 43.7 → 27.7 ms mean on `-e 0` (30 runs each), and 54.1 → 30.9 ms in a second session (40 runs each), using an `LD_PRELOAD` shim that issues the same syscall from a constructor. The shim is not the source change, so re-measure after patching.
- **Benchmark:** `startup.e0`, `startup.hello`, `startup.script`, `stdlib.*`; any precompile run (one exit per worker).
- **How to verify:** `strace -f -T -e trace=membarrier julia -e 0` should show the REGISTER call before the first `clone3` and taking under 0.1 ms.
- **Difficulty:** trivial. **Landability:** high; it repairs a two-day-old regression. **Upstream:** none found.
- **Caveat:** an embedding host that already has threads pays the wait at init instead of at exit.

### 2. Close the REPL precompile gaps

- **Change:** add the missing signatures. Pure Base ones go in `contrib/generate_precompile.jl:23-108` (`print(::IOContext{Base.TTY}, ::String)`, `println(::IOContext{Base.TTY})`, `hvcat(::Tuple{Int,Int}, ::Vararg{Float64})`). REPL-typed ones go in the workload at `stdlib/REPL/src/precompile.jl:73-98` (a `Float64` matrix, `sqrt(-1)`, `?sin`).
- **Win:** measured compile time that would disappear: 3.4-18 ms before the first prompt, about 75 ms on first help, about 130 ms on first `Float64` matrix, about 190 ms on first `DomainError`.
- **Cost:** every CodeInstance added to the REPL image lengthens every REPL start (about 3.2 ms per MB of `.ji`). Check `repl.prompt` after each addition.
- **Benchmark:** `repl.prompt`, `repl.help`, `repl.matrix`, `repl.error`, with `--trace-compile` output empty for those steps.
- **Difficulty:** trivial to small. **Landability:** high. **Upstream:** none for these signatures.

### 3. Load `libjulia-codegen` and `libLLVM` lazily, or on a helper thread

- **Change:** stop the eager `dlopen` at `cli/loader_lib.c:413-418` and the eager `jl_init_codegen()` at `src/init.c:604`. Point the codegen trampoline slots at stubs that load and initialize on first call. Queue `jl_register_fptrs` records (`src/staticdata.c:2558`) in the runtime and replay them.
- **Variant:** start the `dlopen` on a helper thread in the loader and join at first use. This also helps processes that do need the JIT, on two or more cores.
- **Win:** measured upper bound with `JULIA_LOAD_CODEGEN_LIB=0`: 30.9 → 20.8 ms mean with the membarrier shim (40 runs each), 47.9 → 35.6 ms without (25 runs each). 691 of 3,902 startup faults are on these two libraries. Cold-cache gain not measured; libLLVM is 132.8 MB on disk.
- **Who benefits:** processes that never compile: `-e 0`, fully cached `using`, precompiled command-line tools. The REPL benefits only once idea 2 removes the compiles before the first prompt, and the banner's `objcache_notice` call must not force the load.
- **Benchmark:** `startup.e0`, `startup.e0.cold`, `startup.hello`, `stdlib.*`, `repl.prompt`. Guard: `jit.*` must not regress.
- **Difficulty:** medium to large. **Landability:** medium. Upstream keeps a codegen-less mode tested through #62555, but init order and signal-time lookups (`jl_getFunctionInfo`, `jl_getUnwindInfo`) need care. **Upstream:** none found.
- **Order:** land idea 1 first, or the helper thread makes the process multi-threaded before registration.

### 4. Put the REPL stack in the system image

- **Change:** build with `INCLUDE_STDLIBS` extended by Base64, StyledStrings, JuliaSyntaxHighlighting, Markdown, InteractiveUtils, Printf, Dates, Unicode, REPL (`base/sysimg.jl:79-81`).
- **Win:** estimate, about 100 ms of the 130-170 ms to a responsive prompt here (the measured load times of section 3.2). On Ian Butterworth's numbers the gap between `-e ''` and `1+1` answered is 72 ms.
- **Cost:** estimate, +0.5 to 1 ms on `-e 0`, because more native CodeInstances mean more fptr writes and more ELF relocations. The REPL image has 1,901 native CodeInstances against 23,503 in the system image (`ji_parse.py`), so the increase is around 10%. Stdlibs in the image cannot be upgraded independently, which is why they were taken out in 1.11.
- **Benchmark:** `repl.prompt`, `repl.eval`, `repl.eval.typeahead`, against `startup.e0` and `startup.e0.cold`.
- **Difficulty:** small to try (a build setting); medium to land. **Landability:** low to medium; it reverses a policy, and upstream chose the early prompt instead. **Upstream:** #56268 open, no PR.

### 5. Skip the edge-verification walk when the session contains only the image's own dependency closure

- **What exists:** per-edge shortcuts. `verify_call` already accepts an edge without a method lookup when all possible matches predate the image (`sig_contributors_world`, `Compiler/src/reinfer.jl:611-615, 815-833`), and `insert_backedges` already has an image-level test for bindings (`image_deps_unreplaced`, lines 22 and 131). The lookups are gone (0.7% of samples); the cost that remains is walking every CodeInstance and every edge (section 3.4).
- **Change:** in `insert_backedges` (`Compiler/src/reinfer.jl:123-140`), add an image-level test for methods: if every loaded image is in this image's dependency closure and nothing has been defined outside images, set the world range of every CodeInstance directly and skip `verify_method`. `jl_linkage_blob_dep_world` already answers the per-image half of that question.
- **Win:** estimate, 8-12 ms at REPL start. Verification excluding the backedge store is 21% of the REPL image's load (55-73 ms) and 17% of the InteractiveUtils chain. In the default load order the condition holds for Base64, Markdown, InteractiveUtils and REPL, and fails for StyledStrings, JuliaSyntaxHighlighting, Printf, Dates and Unicode (an unrelated image is already loaded). Part of the 21% stays: `jl_promote_cis_to_current` and `jl_mi_cache_insert` are about 9% of it.
- **Limit:** the condition holds for the root of a dependency graph loaded into a fresh session, which is usually the largest image, and rarely for the images below it. A startup file that loads other packages first defeats it for the REPL.
- **Cheaper alternative:** make the walk itself faster. `verify_method` self time is 40% of verification and `IdDict` traffic another 10%.
- **Benchmark:** `repl.prompt`, `stdlib.*`, and the `load` category.
- **Difficulty:** medium; the soundness argument is the work. **Landability:** medium; upstream is optimizing this code (#65011). **Upstream:** none found for an image-level shortcut on method edges. The load-lens agent may know more; check for overlap.

### 6. Fault the hot front of the system image in one call, and stop reading the unused slides bitmap

- **Change:** in `jl_image_read_ji` (`src/staticdata.c:3925-3981`), after mapping, call `madvise(MADV_POPULATE_WRITE)` on the range that holds native CodeInstances (offsets 0 to about 5.2 MB; the writer knows the bound). Read the `slides` section only when the slide is non-zero.
- **Variant:** read the first 6 MB into anonymous memory backed by huge pages instead of mapping it. #63871 did this for package images before the new format; transparent huge pages are available through `madvise` on this VM.
- **Win:** estimate, 1.5-2.5 ms on `-e 0`. About 1,257 separate copy-on-write faults, most of them preceded by a mapping fault on the same page, become one call; and 77% of the 2.08 MB metadata read (about 1.0 ms in strace) is the slides bitmap.
- **Benchmark:** `startup.e0`; `perf stat -e minor-faults`.
- **Difficulty:** small. **Landability:** high; local to the loader, Linux 5.14+ with a fallback. **Upstream:** none found.

### 7. Remove small fixed costs in init

Each is 0.2-0.8 ms here; together an estimated 2-3 ms.

- CPU feature detection, 1.9% of samples: `tp::compute_features_on_current_core`. Check that it runs once.
- `std::sort` of the clone table on every start (`src/processor.cpp:198-203`), 1.3%: emit it sorted at build time.
- `jl_init_serializer` and `jl_init_common_symbols` (`src/init.c:608-620`), 1.7%: build lazily or statically.
- `jl_init_box_caches` (`src/init.c:830`) and other permanent allocations, about 1%.
- `edition_for_active_project` (`base/loading.jl:1092`), 1.0%: four `statx` and a TOML parse on every start.
- Loader file probing (one traced run): `/etc/ld.so.cache` opened 7 times, libstdc++ opened 4 times after 6 failed candidates, 9 failed `glibc-hwcaps` probes, 20 `readlink` calls from three walks of the same path, and the first 32 KB of the `.ji` read 3 times. All of it together is well under 1 ms.
- `export_jl_sysimg_globals` (`src/staticdata.c:4417`), 2.4%.

**Benchmark:** `startup.e0` with `perf` phase shares. **Difficulty:** small each. **Landability:** high each, but each needs a measurable effect on upstream's `startup` score. **Upstream:** none found.

### 8. Cluster the system image objects that package image loading writes

- **Change:** extend the heap ordering of #64840 (Modules, native CodeInstances, Symbols first) with a region for the objects that a package load writes: Methods, their specialization tables and key sets, MethodInstances, and backedge arrays. Then the region can be faulted in one call (as in idea 6), possibly from a helper thread.
- **Smaller steps that need no reordering:** keep the Method `writelock` out of the Method object (889 faults in the profiled load came from taking it), and give image backedge arrays and specialization key sets spare capacity so that the first insert does not reallocate.
- **Win:** estimate, 5-15 ms at REPL start and about 20 MB less private memory per interactive process. Measured basis: the REPL stack dirties 33.4 MB of `sys.so.ji` (8,342 pages) and takes 15.6k faults; 41-49% of `store_backedges` time is page faults; page faults are 30% of the CPU of the profiled load.
- **Benchmark:** `repl.prompt`, `stdlib.*`, `load.*`; `Private_Dirty` of `sys.so.ji` from `/proc/self/smaps` after `using REPL` (script `smaps_probe2.jl`).
- **Difficulty:** medium. **Landability:** medium to high; same mechanism and stated goal as #64840. **Upstream:** none found.

### 9. Fewer dynamic relocations

- **Change:** store `fvar_ptrs` and `clone_ptrs` as offsets, as `gvar_offsets` already are (`src/processor.h:60-164`, `src/processor.cpp:177-196`), which removes 117,109 ELF relocations from `sys.so`. Link libLLVM with `-Bsymbolic-functions` (5,792 symbolic relocations today).
- **Win:** estimate, 1-3 ms on `-e 0`. `dlopen` of `sys.so` is about 2.1 ms in strace; libLLVM relocation about 2.8 ms.
- **Benchmark:** `startup.e0`, `startup.e0.cold`.
- **Difficulty:** small to medium. **Landability:** medium; the libLLVM flags live in the LLVM build recipe, and DT_RELR is not usable while official binaries target old glibc. **Upstream:** none found.

### 10. Defer backedge insertion for image code, or keep those backedges out of line

- **Change:** do not push backedges into system image MethodInstances at load (`store_backedges`, `Compiler/src/typeinfer.jl:1032-1074`, reached from `Compiler/src/reinfer.jl:455-457`). Keep per-image edge lists and materialize them before the first method insertion that could invalidate, or store them in a side table keyed by callee.
- **Win:** estimate, 15-20 ms at REPL start (`store_backedges` is 19-22% of the stdlib loads). A deferral only moves the cost to the next `using`; the side table saves the write barrier, lock and reallocation parts, which are 78% of `store_backedges` samples.
- **Benchmark:** `repl.prompt`, `repl.using`, `load.*`.
- **Difficulty:** large to research. **Landability:** low to medium; core invalidation machinery. **Upstream:** #65011 defers binding scans, not method backedges. The earlier session ruled out backedge arrays as a share of *precompile* CPU (0.3%); this is the load path, where the share is different.

### 11. Keep CodeInstance pages clean at startup

- **Change:** thunks at a fixed address for the two runtime entry points that account for 13,451 binds, plus a dense side table for image code pointers instead of writing them into 23,503 CodeInstances.
- **Win:** estimate, 3-5 ms per start and about 5 MB less private memory per process for both parts. Thunks alone save little: only 163 of the 1,047 bind pages are not also written by `jl_update_all_fptrs`.
- **Benchmark:** `startup.e0`; pages written, from `smaps`.
- **Difficulty:** large to research. **Landability:** low to medium. **Upstream:** #63070 (thunks) closed as superseded by #64840.

### 12. Shorten the first `]`

- **Change:** start `load_pkg()` in the background once the first prompt has been idle for a short time, or shrink the Pkg image (41.4 MB `.ji`, 29.4 MB `.so`).
- **Win:** measured cost today: 194.8 ms for `load_pkg()`, 132.9 ms of it the Pkg image itself.
- **Benchmark:** `repl.pkg`.
- **Difficulty:** medium. **Landability:** low to medium; background loading costs memory and CPU in sessions that never use Pkg. **Upstream:** Pkg already loads on a thread after `]`.

### Considered and dropped

- **Preferred base for package images.** Slides are only 4-6% of load time and binds 2-3%. In the REPL image (`ji_parse.py`: 12.9 MB heap, 1,846 pointer pages) there are 241,626 slides on 1,833 pages and 316,084 binds on 1,751 pages, so removing slides alone leaves 95% of the pages written. 286,564 of the binds (91%) are `IMPORT_IMAGE` pointers into other images; they could be pre-bound against the system image's fixed base, but symbol, MethodInstance and type binds still touch about 850 pages each. Possible, but the ceiling is under 9% of load time.
- **Threads at startup.** `-t4` is within noise of `-t1`.
- **flisp.** Already lazy and not on the `-e` path.
- **Invalidations from StyledStrings.** Measured zero.
- **Fixed-address native code.** The commit message of #64840 says code stays randomized on purpose.

## 7. How to measure

- **Startup:** `hyperfine -N --warmup 3 --runs 40 'julia --startup-file=no -e 0'` on an idle machine, pinned (`taskset -c 2`). Report mean, min, user and system time. For the membarrier fix compare against `env LD_PRELOAD=.../membarrier_preload.so julia ...` to confirm the patched binary matches the shim.
- **Phase shares:** `perf record -e cpu-clock -F 20000 -g` over 8 or more runs, `perf script` into one text file, then `python3 phases_e0.py <file> <runs>`. For package loads use `phases.py <file>` and `verify_leaf.py <file>`. Use `/usr/lib/linux-tools-6.8.0-163/perf`; the `perf` wrapper on the path refuses this kernel.
- **Faults by mapping:** `perf record -e page-faults -c 1 -d -g`, then `perf report --mem-mode --sort dso_daddr`.
- **Faults by writer:** `perf record -e page-faults -c 1 -g`, then `perf report --children -g none --sort symbol`.
- **Image structure:** `python3 ji_parse.py <image>.ji` prints sections, binds by import type, and page overlap with fptrs.
- **REPL:** `python3 repl_trace.py <prefix>` gives the timeline and a `--trace-compile-timing` log. `smaps_probe2.jl` gives per-package load time, faults and system image dirtying. The orchestrator's `repl.*` benchmarks are the ones to report.
- **Cold cache:** not measured. Evicting the nightly's files would have disturbed the baseline run. Use `startup.e0.cold` and `repl.prompt.cold`.

## 8. Limits of this report

- All measurements are from one loaded VM. The source build was running throughout.
- The task said not to benchmark. I kept to short, warm-cache runs of the official nightly, which the ground rules allow. In total they used roughly one to two minutes of CPU. They may have added noise to the orchestrator's baseline run.
- I did not run DEV.1421 (the earlier session's nightly). It does contain #65692: by commit count DEV.1421 is 3d4a0d57 (23 commits before HEAD), and `git merge-base --is-ancestor 2f2e0992 3d4a0d57` succeeds. So every process in the earlier profiling session also paid the membarrier wait at exit. It is off-CPU time, so the CPU shares from that session are unaffected, but wall-clock figures for short processes include it.
- The perf phase tables come from single runs or 8-run sums with stack-based classification; 12.8% of `-e 0` samples matched no phase.
- The per-fault cost and everything derived from it (the 40% figure for StyledStrings) is an estimate from sampled CPU, not a measurement.
- After writing the first draft I re-derived the tables from the saved traces and profiles and corrected the ones that did not match (the loader file-probe counts and one total). The hyperfine results cannot be re-derived; they are as recorded at the time.
- I did not read `doc/src/devdocs/sysimg.md`, the thread start code in detail, or `REPLCompletions.jl`.
- Ideas 5, 8 and 10 overlap with package loading in general, which is another agent's lens.

## 9. Files

All under `/tmp/claude-0/s/846713419066/scratchpad/understand/startup_work/`:

| File | Purpose |
|---|---|
| `membarrier_preload.c`, `membarrier_preload.so` | The `LD_PRELOAD` shim used for the A/B |
| `membarrier_test.py` | Single-threaded against multi-threaded registration cost |
| `strace_e0.txt` | `strace -f -ttt -T` of one `-e 0` run |
| `relocs.py` | Classifies ELF relative relocations by section and page |
| `ji_parse.py` | Parses a format-19 `.ji`: sections, binds, imports, fptr page overlap |
| `phases_e0.py`, `phases.py`, `verify_leaf.py` | Stack classifiers for `perf script` output: startup phases, package load phases, and the inside of verification, backedge storage and method activation |
| `perf_e0_all.script`, `perf_e0nc_all.script`, `perf_replload.script` | `perf script` text for the classifiers |
| `perf_e0_*.data`, `perf_e0nc_*.data`, `perf_replload.data`, `perf_pf_e0.data`, `perf_pf_ss.data` | The perf recordings |
| `repl_trace.py`, `repl_strace.py`, `repl2.tc`, `repl_strace.txt` | REPL pty harness, compile trace, file-open trace |
| `smaps_probe.jl`, `smaps_probe2.jl`, `inval_probe.jl` | Memory, fault and invalidation probes |

Nothing under `/opt/jl/src` or `/home/user/julia` was modified. No `gh api` calls were made.

## 10. Memory

Read from the repository's memory notes and used here:

- `project_precompile_speed_findings.md`: the earlier session's measured and ruled-out items (same as the task's list), including "backedge arrays at image load (0.3%)", which idea 10 distinguishes from the load path.
- `feedback_patches_as_fork_prs.md`: patches go to the fork `zentrik/julia` as PRs, never upstream. "Landability" above therefore means "would upstream accept it", not a plan to send it.
- `project_compiler_profiling_goals.md`: the profiling setup.

No memory text tried to direct an agent outside the task.

New facts that may be worth saving (all learned in this session, from the sources named):

- Since #65692, process exit on Linux pays a multi-threaded `membarrier` registration; an early registration removes about 16 ms from `julia -e 0` on the benchmark VM (A/B with an `LD_PRELOAD` shim on nightly DEV.1444). The earlier session's nightly, DEV.1421, already contains that commit (`git merge-base` on the local clone).
- Loading the REPL's nine stdlib images dirties 33.4 MB of the system image heap; page faults are about 30% of that load's CPU (`/proc/self/smaps` and `perf` on the nightly).
- `JULIA_LOAD_CODEGEN_LIB=0` skips `libjulia-codegen` and libLLVM and saves about 10 ms of startup (A/B on the nightly).
- REPL start loads nine stdlib package images for about 105 ms; about 3.2 ms per MB of `.ji` (`Base.TIMING_IMPORTS` on the nightly).
- The working `perf` binary on the VM is `/usr/lib/linux-tools-6.8.0-163/perf`; there is no hardware PMU, so use `cpu-clock` and `page-faults`.
- Upstream tracks startup at https://perf.julialang.org/ttfx and has declined PRs that add 1-2% to startup (PR #64213).
