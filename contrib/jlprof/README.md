# jlprof: system-wide profiling of Julia compiler workloads

An eBPF collector, a workload suite, a DuckDB loader and a Perfetto exporter for finding out where
compile time goes, on and off CPU, across all threads and all precompile worker processes.

    apt-get install clang libbpf-dev libdw-dev libelf-dev linux-tools-generic llvm
    pip install duckdb pandas perfetto
    make
    ./build/jlprof -o out -- julia -e '...'          # needs root; profiles the command and all descendants
    python3 ingest.py runs.duckdb out                # symbolize (with inlining) and load
    python3 analyze.py runs.duckdb                   # text summary, incl. precompile critical path
    python3 to_perfetto.py runs.duckdb out t.pftrace # open in https://ui.perfetto.dev

    python3 run.py RUNDIR [regex]                    # the whole suite, one workload at a time

The precompile corpus: `build_corpus.jl` installs the top N packages of a ranked list into one environment
(rank by `request_addrs` for user clients, status 200 or 302, from the public
`julialang-logs` `package_requests_by_date.csv.gz`), `run.py RUNDIR precompile_top` profiles it in parallel and one
package at a time, and `precompile_stats.py` computes per-package statistics and what-if schedules.

`run.py` expects a Julia at `$JULIA_BIN` and package environments in `$JLPROF_WORK/envs/<name>`
(see `ENVS`), installed into `$JLPROF_WORK/depot`. `loadcold_*` and `startup_cold` drop the page cache.
`X@serial` / `X@par` and `X@tN` are the same work with different parallelism.

## Why not `perf -g` / bpftrace / Parca?
libLLVM and most of libjulia-internal are built without frame pointers, so frame-pointer unwinders lose
the stacks that matter. `perf --call-graph dwarf` copies at most 64 KiB of stack. Here BPF copies the
registers and up to 256 KiB of stack, and userspace unwinds immediately with `.eh_frame`, falling back to
frame pointers in JIT code, so no raw stacks are stored.

## What is collected
| table | contents |
|---|---|
| `samples` | on-CPU stacks at 499 Hz per CPU (`kind='cpu'`), and every 32nd user page fault (`'fault'`) |
| `offcpu` | a stack for every voluntary sleep, with its duration, run-queue delay and waker |
| `switches` | every switch-in: off-CPU time, time spent runnable but waiting, waker, CPU |
| `lifecycle`, `procs` | fork/exec/exit, command lines, block I/O completions |
| `metrics` | RSS, threads and I/O counters per process every 25 ms |
| `syscalls` | count, time, bytes and errors per process and syscall |
| `stacks` | symbolized frames, leaf first, with a compiler `phase` (rules in `phases.py`) |

Times are ns since the start of the run. JIT frames are shown as `[jit]`.

## Caveats
* Codegen workloads set `JULIA_OBJCACHE=0`, otherwise the persistent object cache hides the cost.
* No hardware counters are used, so there is no IPC or cache-miss data.
* The phase is that of the leaf-most frame matching a rule; GC during inference counts as GC.

## Parallelism of package builds

- `alone.py OUT ENVDIR DEPOT PACKAGE...` builds single packages whose dependencies are ready, and shows how much of
  each build keeps one core or more busy, and what it does while only one is.
- `separate_installs.py images.csv ENVDIR [PACKAGE...]` simulates installing each package of an environment on its own.
- `workloads/loop_kernels.jl` times small loops, to check that a cheaper compiler setting (for example
  `JULIA_LLVM_ARGS=-disable-lsr`) does not make code slower.
- `breakdown.py DB wall|passes|tree|who` shows where the time of a recorded run goes: by stage and by how many cores are
  busy, by LLVM pass, as a call tree, or for any function with its callers and the packages it runs for.
- `replay_scheduler.jl images.csv CORES SCALE` runs the real precompile scheduler with builds that only sleep, as if the
  machine had CORES cores. Replaying a run for the 4 cores it was measured on gave 530 s, against 500 s in reality.
