# initcosts: small fixed costs of every process start

DRAFT (results sections are filled in as measurements finish)

Base: Julia `fde6b21ac` (1.15.0-DEV.1444), variant `mb` = base + `membarrier-early.diff`.
Variant `initcosts` = `mb` + the patches below (C/C++ only, base system image, caches of `/opt/jl/pc/base`).
Machine: shared 4-core Firecracker VM (`emeraldrapids`, kernel 6.18), no hardware counters.

## 1. Profile first: where a start spends its time

### 1.1 Method

* `jlprof` at 1999 Hz over 400 starts of `mb` (`julia --startup-file=no -e 0`), ingested into DuckDB and
  classified by my own script (`tools/classify.py`): time per phase and per marker function, as CPU ms per start
  (= samples / Hz / 400).  The profiler inflates kernel paths (page faults, system calls): a start costs 33.2 ms
  of CPU under it and about 21.5 ms without.  For user-mode code the profile agrees with untraced uprobe timings
  (see 1.3), so the numbers of the candidates below can be read as real milliseconds.
* Exact system call counts and time in system calls from the same jlprof run (`tools/sys_sum.py`), and one
  `strace -f -ttt -T` for the order of events.
* bpftrace uprobes (entry/return) on the functions of interest, 200 starts, under the machine lock
  (`tools/uprobe_times.py`): untraced time of single functions.  Each probe pair adds roughly 20 us to the
  function it times.
* A harness that counts CPUID instructions in the cpufeatures library (`cpuf/`).

Commands:

    tools/prof_mb.sh /opt/jl/wt/mb/usr/bin/julia prof/mb_e0 400 1999 0 -e 0   # jlprof -F 1999 over 400 starts
    python3 /opt/jl/jlprof/ingest.py prof/mb_e0.duckdb prof/mb_e0
    python3 tools/classify.py prof/mb_e0.duckdb                       # phases and marker functions
    python3 tools/classify.py prof/mb_e0.duckdb --under jl_load_sysimg 6
    python3 tools/sys_sum.py prof/mb_e0                               # system calls per start
    /opt/jl/bin/excl tools/upt_mb.sh /opt/jl/wt/mb/usr 200 -e 0       # uprobe timings

### 1.2 Phases of `julia -e 0` (mb, jlprof, CPU ms per start, n = 400 starts)

| phase | ms | share |
|---|---:|---:|
| loader constructor: dlopen of the dependencies, libjulia-internal, libjulia-codegen/LLVM | 9.16 | 27.5% |
| restore system image | 6.08 | 18.3% |
| kernel: process exit (address space teardown) | 3.77 | 11.3% |
| preload system image (dlopen sys.so 1.27, read of the 2 MB metadata 1.02) | 2.44 | 7.4% |
| jl_init_codegen | 1.65 | 5.0% |
| jl_load_sysimg (target match, function tables, clones) | 1.44 | 4.3% |
| module `__init__`s | 1.35 | 4.1% |
| ld.so initial link | 1.04 | 3.1% |
| true_main (`Base._start`, `-e 0`) | 0.95 | 2.9% |
| jl_init_ other (GC, libuv, signals, root task) | 0.72 | 2.2% |
| jl_check_cpu_target | 0.63 | 1.9% |
| Julia tasks, other threads | 0.94 | 2.8% |
| exit(): destructors | 0.45 | 1.3% |
| jl_atexit_hook | 0.38 | 1.1% |
| jl_init_serializer | 0.37 | 1.1% |
| jl_init_box_caches | 0.35 | 1.1% |
| jl_init_common_symbols | 0.16 | 0.5% |
| libsupport_init | 0.11 | 0.3% |
| total | 33.24 | |

Page faults are 11.8 ms (35.5%) of this, inclusive, and `dlopen` 10.1 ms.

### 1.3 The fixed costs named in the task, ranked by measured time

"profile" = jlprof CPU ms per start (n = 400); "uprobe" = untraced wall time of the function, mean of 200 starts
under the lock, including about 0.02 ms of probe overhead.

| # | cost | profile ms | uprobe ms | what it is | decision |
|---|---|---:|---:|---|---|
| 1 | relocation of sys.so (117,013 `R_X86_64_RELATIVE`) | 1.18 | | 0.55 page faults for the copy-on-write of 126 pages of `.data.rel.ro`, 0.54 walking the 2.8 MB `.rela.dyn` | assessed, not prototyped (section 6) |
| 2 | `jl_init_serializer` + `jl_init_common_symbols` | 0.53 | 0.57 | 460 `jl_symbol` lookups, each a walk of about 17 nodes of the image's symbol tree (1.2 us each) | not fixable in C without a new image; idea in section 7 |
| 3 | `export_jl_sysimg_globals` | 0.58 | 0.58 | 157 `jl_dlsym(..., search_deps = 0)`: `dladdr` (`_dl_addr` scans the symbol table, 0.46) + `dlopen(RTLD_NOLOAD)` + `dlclose` per symbol; the lookup itself is 0.05 | fixed: `initcosts-export-globals.diff` |
| 4 | CPU feature detection (`jl_check_cpu_target`) | 0.63 | 0.61 | 70 CPUID instructions, each a VM exit of 5.4 us here; `compute_features_on_current_core` runs once but reads leaf 7 again for every table entry | fixed: `initcosts-cpuid-once.diff` |
| 5 | `std::sort` of the clone table (in `jl_load_sysimg`) | 0.50 | (1.35 for all of `jl_load_sysimg`) | sorts the clones of 104 shards by function index at every start | fixed: `initcosts-clone-order.diff` |
| 6 | temporary tables in `jl_load_sysimg` | 0.39 | | `fvars` vector zero-filled then copied (0.23), clone list grown 104 times (0.16) | fixed: `initcosts-sysimg-tables.diff` |
| 7 | `jl_init_box_caches` | 0.35 | 0.36 | 8,832 permanent allocations, each with a mutex lock/unlock | fixed: `initcosts-box-caches.diff` |
| 8 | `edition_for_active_project` | 0.26 | | Julia side | left (needs a full build) |
| 9 | libstdc++ probe in the loader | 0.25 | | `strcmp` scan of all 6,293 dynamic symbols of the system libstdc++ (0.13), ld.so.cache search 0.02, open/mmap/munmap 0.05 | fixed: `initcosts-libstdcxx-probe.diff` |
| 10 | `jl_init_root_task` | 0.22 | 0.27 | first GC page (0.17), stack allocation | left: needed work |
| 11 | mimalloc process init | 0.20 | | prebuilt library; NUMA node probing is only 0.03 of it | left |
| 12 | loader `dlsym` loop over the exported functions | 0.13 | | about 600 `dlsym` | left: small |
| 13 | `uv_default_loop` 0.11, `setlocale` 0.09, `jl_gc_init` 0.07 (uprobe 0.10), `jl_init_threading` 0.07 | | | | left: small |
| 14 | repeated file probing in the loader | about 0.1 | | all 62 `openat` of a start (21 fail) take 0.24 ms in the kernel, `/etc/ld.so.cache` is opened 5 times (glibc unmaps it after every `dlopen`), 26 `readlink` 0.03, three realpath walks 0.06 | left: too small for the risk to embedders |
| 15 | first 32 KB of the .ji read three times | 0.02 | | | left (imgfaults' file, and negligible) |
| - | glibc's own `init_cpu_features` at exec | 0.59 | | CPUID in ld.so (cache info: 0.44) | not ours |

Answers to the questions in the task:

* `tp::compute_features_on_current_core` runs once per process (once more per core only on hybrid CPUs).  The
  cost is not a second run but repeated CPUID instructions inside one run: 70 CPUIDs for 9 distinct leaves
  (`cpuid(7, 0)` is executed for every leaf-7 table entry to check the subleaf count, the local cache holds 8
  entries, and `cpuid_max_leaf` is asked again and again).  Measured in a harness that links the library:
  70 CPUIDs, 450-600 us for `tp::get_host_features()`; CPUID costs 5.4 us per instruction in this VM (it traps to
  the hypervisor), so this cost is specific to virtual machines.
* `/etc/ld.so.cache` is opened 5 times per start here, not 7; system calls of all file probing together are
  about 0.1-0.2 ms.
* `jl_compress_ir`/`jl_uncompress_ir` (the only users of the serializer tables) are called 0 times in `-e 0`,
  2+6 times in `-E 1+1`, 0+9 in `println("hello")`, 16+83 in the script: a lazy `jl_init_serializer` would
  help only `-e 0`, so it was not done.

System calls of one start (jlprof counters, n = 400): 715 calls; outside the blocking ones, 3.0 ms in the kernel:
`read` 39 calls 1.17 ms (the 2 MB metadata read), `mmap` 121 calls 0.52, `openat` 62 calls 0.24, `execve` 0.21,
`mprotect` 38 calls 0.20, `munmap` 12 calls 0.19, `clone3` 0.09, `brk` 0.06, `close` 0.04, `readlink` 0.03.

## 2. The patches

TBD
