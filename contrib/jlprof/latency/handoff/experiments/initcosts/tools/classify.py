#!/usr/bin/env python3
"""Rank the fixed costs of a start from a jlprof database of N starts.
usage: classify.py DB [N_STARTS] [--under FUNC [DEPTH]] [--leaf FUNC]
Prints ms of CPU per start (samples / hz / N) by phase and by marker function (inclusive)."""
import sys, collections, duckdb
db = duckdb.connect(sys.argv[1], read_only=True)
hz = db.execute("select hz from runs").fetchone()[0]
N = db.execute("select count(*) from procs where cmd like '%/bin/julia %' or cmd like '%/tools/jl_%'").fetchone()[0]
args = sys.argv[2:]
if args and args[0].isdigit(): N = int(args[0]); args = args[1:]
rows = db.execute("""select s.tid = s.pid as main, st.funcs, st.dsos, count(*) n
  from samples s join stacks st using (run, stack_id) where s.comm not in ('sh','seq','jlprof') group by all""").fetchall()
tot = sum(r[3] for r in rows)
ms = lambda n: n / hz / N * 1e3
# phases: the first marker found walking from the root (outermost) decides
PH = [  # (marker function, phase name)
 ("jl_load_libjulia_internal", "loader: dlopen deps + libjulia-internal + codegen/LLVM"),
 ("ijl_preload_sysimg", "preload sysimage (dlopen sys.so, read .ji)"),
 ("ijl_restore_system_image", "restore sysimage"),
 ("jl_init_codegen_impl", "jl_init_codegen"),
 ("jl_load_sysimg", "jl_load_sysimg (target match, fvars, clones)"),
 ("jl_check_cpu_target", "jl_check_cpu_target"),
 ("jl_module_run_initializer", "module __init__s"),
 ("jl_init_serializer", "jl_init_serializer"),
 ("jl_init_common_symbols", "jl_init_common_symbols"),
 ("jl_init_box_caches", "jl_init_box_caches"),
 ("jl_start_threads", "start threads"),
 ("_finish_jl_init_", "_finish_jl_init_ other"),
 ("ijl_init_", "jl_init_ other (gc, uv, signals, root task, ...)"),
 ("true_main", "true_main (Base._start, -e 0)"),
 ("ijl_atexit_hook", "jl_atexit_hook"),
 ("libsupport_init", "libsupport_init"),
 ("ijl_parse_opts", "jl_parse_opts"),
 ("jl_repl_entrypoint", "jl_repl_entrypoint other"),
 ("__run_exit_handlers", "exit(): destructors, _dl_fini"),
 ("exit", "exit(): destructors, _dl_fini"),
 ("_dl_init", "other constructors (_dl_init)"),
 ("dl_main", "ld.so initial link"), ("_dl_start", "ld.so initial link"), ("_dl_sysdep_start", "ld.so initial link"),
 ("__x64_sys_execve", "kernel: execve"), ("do_group_exit", "kernel: process exit (teardown)"), ("__x64_sys_exit_group", "kernel: process exit (teardown)"),
 ("jl_threadfun", "other threads: julia tasks"), ("start_task", "julia tasks (start_task)"), ("signal_listener", "signal listener thread"),
]
def phase(funcs):
    fs = set(funcs)
    for m, p in PH:  # the list is ordered from the most specific marker to the least
        if m in fs: return p
    return "unattributed: " + (funcs[-1] if funcs else "?")
if "--under" in args:
    i = args.index("--under"); f0 = args[i + 1]; depth = int(args[i + 2]) if len(args) > i + 2 and args[i + 2].isdigit() else 3
    c = collections.Counter(); t = 0
    for main, funcs, dsos, n in rows:
        if f0 in funcs:
            k = len(funcs) - 1 - funcs[::-1].index(f0)  # outermost occurrence
            sub = funcs[max(0, k - depth):k][::-1]
            c[" > ".join(sub) if sub else "(self)"] += n; t += n
    print(f"under {f0}: {ms(t):.3f} ms/start ({t} samples)")
    for k, v in c.most_common(60): print(f"  {ms(v):7.3f} ms {v / t * 100:5.1f}%  {k[:230]}")
    sys.exit()
if "--leaf" in args:
    f0 = args[args.index("--leaf") + 1]
    c = collections.Counter(); t = 0
    for main, funcs, dsos, n in rows:
        if f0 in funcs:
            k = funcs.index(f0); c[" < ".join(funcs[:k + 1][:8])] += n; t += n
    print(f"leaf side of {f0}: {ms(t):.3f} ms/start ({t} samples)")
    for k, v in c.most_common(50): print(f"  {ms(v):7.3f} ms {v / t * 100:5.1f}%  {k[:230]}")
    sys.exit()
c = collections.Counter(); cm = collections.Counter()
for main, funcs, dsos, n in rows:
    p = phase(funcs); c[p] += n
print(f"{N} starts, {hz} Hz, {tot} samples: {ms(tot):.2f} ms CPU per start under the profiler")
print(f"{'phase':62s} {'ms/start':>9s} {'share':>6s}")
for k, v in c.most_common(45): print(f"{k[:62]:62s} {ms(v):9.3f} {v / tot * 100:5.1f}%")
# inclusive time of marker functions anywhere in the stack
MARK = """export_jl_sysimg_globals jl_apply_binds jl_update_all_fptrs jl_update_all_gvars jl_register_fptrs_impl jl_symbol ijl_symbol ijl_symbol_n
 jl_gc_permobj jl_gc_perm_alloc jl_init_box_caches jl_init_serializer jl_init_common_symbols jl_check_cpu_target jl_load_sysimg
 tp::get_host_features tp::detect_host_features tp::resolve_targets_for_llvm tp::deserialize_targets tp::get_host_cpu_name compute_features_on_current_core
 jl_find_dynamic_library_by_addr ijl_dlsym jl_dlsym dlsym dladdr dlopen dlclose _dl_relocate_object _dl_map_object _dl_lookup_symbol_x do_lookup_x
 jl_loader_probe_system_library libstdcxxprobe lookup_symbol load_library mi_process_init _mi_auto_process_init _mi_prim_numa_node_count
 jl_image_get_split_ji jl_image_read_ji ijl_set_sysimg_so get_image_buf jl_dlopen_e uv_fs_realpath realpath jl_resolve_sysimg_location
 jl_init_root_task jl_gc_init uv_default_loop jl_init_threading restore_signals jl_install_default_signal_handlers jl_init_uv
 exc_page_fault asm_exc_page_fault do_syscall_64 __x64_sys_futex __x64_sys_mmap __x64_sys_munmap __x64_sys_read __x64_sys_openat __x64_sys_mprotect __x64_sys_brk
 init_cpu_features dl_init_cacheinfo cpuid jl_cpuid setlocale jl_init_flisp jl_start_threads jl_start_gc_threads
 edition_for_active_project _start exec_options __init__ init_load_path init_depot_path jl_atexit_hook _atexit jl_gc_run_all_finalizers jl_teardown_codegen_impl
 jl_init_llvm init_llvm llvm::InitializeNativeTarget jl_restore_system_image_from_stream_ jl_read_symbols jl_read_reloclist""".split()
inc = collections.Counter()
for main, funcs, dsos, n in rows:
    for f in set(funcs):
        if f in MARK or f.startswith("std::sort") or f.startswith("std::__introsort") or "sort<" in f[:40]: inc[f] += n
print(f"\n{'function (inclusive, anywhere in the stack)':62s} {'ms/start':>9s} {'share':>6s}")
for k, v in inc.most_common(80): print(f"{k[:62]:62s} {ms(v):9.3f} {v / tot * 100:5.1f}%")
