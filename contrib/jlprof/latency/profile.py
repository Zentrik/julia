#!/usr/bin/env python3
"""Where the time of profiled latency benchmarks goes (runs recorded with `bench.py run ... --jlprof DIR --reps 1`).

usage: profile.py ingest DIR/<variant>                       symbolize every run in it -> DIR/<variant>.duckdb
       profile.py report DB RESULTS.jsonl OUTDIR [REGEX]     one text report per benchmark, plus OUTDIR/summary.tsv
       profile.py phases DB RESULTS.jsonl [REGEX]            only the table: benchmark, section, phase, CPU seconds

Each CPU sample gets
  a phase   the leaf-most frame that names a compiler or runtime activity (PHASES below),
  a parent  the next different activity above it (inference that runs for the JIT, type operations that run for inference),
  a cost    what the leaf itself is doing: page fault, system call, malloc/free, memcpy, GC allocation, or its own code,
  a section the part of the benchmark it falls in, from the timestamps that bench.py records (startup, load, first, ...).
"""
import collections, json, os, re, subprocess, sys
import duckdb

HERE = os.path.dirname(os.path.abspath(__file__))
J = r"(?:#\d+#|#+)?"  # closures and keyword bodies of Julia functions carry such prefixes
PHASES = [(p, re.compile(r)) for p, r in [
    ("gc", r"^(_?jl_gc_collect|gc_mark_\w+|gc_sweep_\w+|jl_(parallel|concurrent)_gc_\w+|gc_drain\w*|jl_gc_\w*sweep\w*|gc_\w+|jl_gc_run_\w+|run_finalizer\w*)$"),
    ("objcache", r"ObjCache|^mdb_|jl_codegen_hash|hashModule|StructuralHash|llvm::xxh|llvm::SHA1"),
    ("jit link", r"llvm::jitlink::|llvm::orc::(ObjectLinkingLayer|JITDylib|ExecutionSession|LinkGraphLinkingLayer)|JLJITLinkMemoryManager|JITLink|RTDyld|llvm::RuntimeDyld"),
    ("jit debuginfo", r"JITDebugInfoRegistry|jl_register_\w*object|registerJITObject|JLDebuginfoPlugin|llvm::DWARF\w+|jl_add_code_in_flfl|llvm::object::"),
    ("tpde", r"tpde::|tpde_llvm::|emitTPDE"),
    ("llvm machine codegen", r"llvm::(MachineFunctionPass::runOnFunction|SelectionDAGISel|MachineFunctionPassManager|AsmPrinter|FPPassManager::runOnFunction|legacy::PassManager|orc::SimpleCompiler|MCStreamer|MCAssembler|FastISel)|CompilerT::operator"),
    ("llvm opt", r"^llvm::(PassManager<|detail::PassModel<|ModuleToFunctionPassAdaptor|FunctionToLoopPassAdaptor|CGSCC\w+)|^NewPM::run|optimizeModule|add_output_impl.*opt|OptimizerT::operator|JuliaOJIT::OptimizerT"),
    ("llvm module split/IO", r"^llvm::(CloneModule|WriteBitcode\w*|parseBitcodeFile|getLazyBitcodeModule|Linker::|IRMover|GlobalDCE|lto::)|multiversioning|materializePreserved|serializeModule"),
    ("ir emission", r"^(jl_emit_(code|codeinst|native|codedecls)\w*|emit_function|emit_\w*|jl_get_llvmf_defn\w*|jl_cgval_t|julia_type_to_llvm\w*|_julia_type_to_llvm|julia_struct_to_llvm|jl_codegen_params_t\w*|get_specsig_di|jl_emit_\w+)(\(|$)"),
    ("jit driver", r"^(jl_compile_method_internal|i?jl_compile_codeinst\w*|jl_generate_fptr\w*|_jl_compile_codeinst|JuliaOJIT::\w+|jl_compile_\w+|JLMaterializationUnit\w*|jl_jit_\w+|jl_add_to_ee|jl_compile_extern_c\w*)(\(|$)"),
    ("image write", r"^(jl_create_system_image\w*|jl_save_system_image\w*|jl_write_compiler_output|jl_dump_native\w*|jl_write_values|jl_serialize_\w+|jl_prepare_serialization\w*)"),
    ("ir (de)compress", r"^(i?jl_(un)?compress_ir\w*|jl_(en|de)code_value\w*|i?jl_uncompress_\w+|i?jl_ir_\w+|jl_copy_ast|i?jl_copy_code_info)$"),
    ("type system", r"^(i?jl_subtype\w*|forall_exists_\w+|exists_subtype|subtype\w*|local_forall_exists_subtype|i?jl_type_intersection\w*|intersect\w*|jl_has_empty_intersection|i?jl_types_equal|i?jl_type_morespecific\w*|type_morespecific_|i?jl_instantiate_\w+|inst_\w+|i?jl_apply_type\w*|i?jl_apply_tuple_type\w*|jl_inst_\w+|i?jl_type_union\w*|simple_union|simple_meet|lookup_type\w*|jl_lookup_cache_type_|jl_cache_type_|typekey_\w+|type_hash|i?jl_type_hash|i?jl_has_free_typevars|i?jl_has_typevar\w*|jl_new_datatype|i?jl_wrap_\w+|i?jl_isa|jl_obviously_unequal|i?jl_unwrap_\w+|i?jl_rewrap_unionall\w*|i?jl_tupletype_\w+|jl_normalize_\w+|i?jl_egal\w*|jl_egal__\w+|jl_compute_field_offsets|i?jl_new_typevar|i?jl_type_unionall|jl_typeintersect\w*|var_\w+|with_tvar|i?jl_substitute_var\w*|jl_find_free_typevars|has_free_typevars|bitmix|i?jl_object_id\w*|jl_types_egal|egal_types)$"),
    ("method lookup", r"^(ml_matches\w*|i?jl_matching_methods|ml_mtable_visitor|jl_typemap_\w+|jl_mt_assoc_by_type|i?jl_method_lookup\w*|jl_lookup_generic_\w*|i?jl_gf_invoke_lookup\w*|i?jl_get_specialization1|i?jl_specializations_\w+|jl_mi_cache_\w+|i?jl_rettype_inferred\w*|cache_method|i?jl_method_match\w*|get_intersect_\w+|sort_mlmatches|morespec_\w+|ml_\w+|jl_mt_\w+|i?jl_get_method_inferred|i?jl_normalize_to_compilable_\w+|jl_compilation_sig|i?jl_isa_compileable_sig|i?jl_method_instance_add_backedge|i?jl_mi_\w+|i?jl_get_ci_\w+)$"),
    ("bindings/globals", r"^(i?jl_get_binding\w*|jl_binding_\w+|i?jl_declare_\w+|i?jl_checked_\w+|i?jl_get_global\w*|i?jl_set_global\w*|jl_walk_binding\w*|jl_invalidate_binding\w*|jl_update_loaded_bpart|i?jl_get_module_binding|jl_bpart_\w+|i?jl_boundp|i?jl_eval_global_var|i?jl_get_binding_partition\w*|jl_replace_binding\w*|jl_resolve_\w+|i?jl_module_\w+|i?jl_new_module\w*|jl_import\w*|i?jl_module_using|jl_check_binding\w*)$"),
    ("image load", r"^(jl_restore_\w+|_?jl_restore_incremental\w*|ijl_restore_\w+|jl_load_sysimg\w*|jl_preload_\w+|jl_image_\w+|jl_apply_binds|jl_set_sysimg\w*|jl_read_\w+|jl_copy_roots|jl_recache_\w+|jl_finalize_deserializer|jl_update_all_\w+|jl_reinit_\w+|jl_load_and_lookup\w*|ijl_load_and_lookup|jl_lookup_\w*sysimg\w*|parse_sysimg|jl_init_processor_\w+|sysimg_init_\w+|jl_reloc\w*)"),
    ("dlopen/reloc", r"^(_?dl_open\w*|_dl_relocate_object|_dl_map_object\w*|_dl_start\w*|dl_main|i?jl_dlopen\w*|i?jl_load_dynamic_library|_dl_\w+|do_lookup_x|elf_\w+|i?jl_dlsym\w*|dlopen\w*|dlsym\w*|__libc_dlopen\w*)"),
    ("backedges/method insert", r"^" + J + r"(i?jl_method_table_\w+|jl_insert_(backedges|methods|method_instance)|jl_activate_methods\w*|i?jl_invalidate_\w+|insert_backedges\w*|verify_method\w*|verify_call|verify_invokesig|store_backedges|scan_new_code\w*!?|_?jl_method_def\w*|i?jl_method_def|_jl_invalidate\w*|invalidate_\w+|jl_add_\w*backedge\w*|i?jl_mt_add_backedge|scan_new_method\w*!?|scan_edge_list|gen_staged_sig)(#.*)?$"),
    ("julia optimizer", r"^" + J + r"(optimize|run_passes\w*|ssa_inlining_pass!|ipo_dataflow_analysis!|adce_pass!|sroa_pass!|compact!|slot2reg|convert_to_ircode|finish!?opt\w*|construct_ssa!|construct_domtree|type_lift_pass!|cfg_simplify!|batch_inline!|assemble_inline_todo!|ir_to_codeinf!|refine_effects!|scan!|analyze_escapes|domsort_ssa!|renumber_ir_elements!|getfield_elim_pass!|inline_\w+!?|resolve_todo|early_inline_\w+|process_simple!|handle_\w+_call!?|compute_\w+_cases|ssa_substitute\w*!?|ir_inline_\w+!?|finish|complete|iterate_compact|process_node!|simple_dce!|non_dce_finish!|kill_edge!|strip_trailing_junk!|make_ssa!|scan_ssa_use!)(!|#.*)?$"),
    ("inference", r"^" + J + r"(typeinf\w*|abstract_\w+|_typeinf\w*|typeinf_ext\w*|finish\w*nfer\w*|inlining_policy|const_prop_\w+|semi_concrete_\w+|concrete_eval_\w+|builtin_tfunction|tmerge\w*|tmeet\w*|widenconst|return_type_tfunc|ir_abstract_\w+|collect_\w*argtypes\w*|matching_cache_argtypes|cache_lookup|resolve_call_cycle!|edge_from_callee\w*|find_method_matches|find_simple_method_matches|find_union_split_method_matches|bail_out_\w+|update_bestguess!|propagate_to_error_handler!|record_ssa_assign!|ci_meets_requirement|code_cache|transform_result_for_cache|cache_result!|finishinfer!|compute_edges!|store_backedges|promote_typeinf_result!|InferenceState|retrieve_code_info|most_general_argtypes|specialize_method|scan_specified_\w+|merge_call_chain!|add_edges\w*!?|stupdate\w*!?|smerge|schanged|update_exc_bestguess!|tuple_tfunc|getfield_tfunc|apply_type_tfunc|fieldtype_tfunc|isa_tfunc|typeof_tfunc|instanceof_tfunc|_getfield_tfunc|_fieldtype_tfunc|check_inconsistentcy!|merge_effects!?|infer_\w+)(!|#.*)?$"),
    ("flisp (lowering, macro hygiene)", r"^(fl_\w+|apply_cl|_applyn|fl_applyn|do_trycatch|jl_fl_\w+|fl_load_\w+|i?jl_expand\w*|i?jl_lower\w*|jl_call_scm_on_ast\w*|scm_to_julia\w*|julia_to_scm\w*|i?jl_macroexpand\w*|jl_expand_macros|cvalue_\w+|alloc_words|mk_\w+|symbol_?\w*lookup|fl_gc|gc|relocate|trycatch|i?jl_fl_lower)(\(|$)"),
    ("macro call", r"^jl_invoke_julia_macro$"),
    ("parser (JuliaSyntax)", r"^" + J + r"(parse_\w+|parse!|parseall|parsestmt|_parse|core_parser_hook|_core_parser_hook|bump\w*|peek\w*|next_token|_next_token|lex_\w+|build_tree|node_to_expr|fixup_Expr_child|to_expr\w*|_to_expr|parse_stmts|emit_diagnostic|_buffer_lookahead_tokens|_lookahead_index|i?jl_parse\w*|i?jl_fl_parse\w*|_internal_node_to_Expr\w*|untokenize|peek_token|peek_behind\w*|bump_trivia|ParseStream|kind)(!|#.*)?$"),
    ("JuliaLowering", r"JuliaLowering|^" + J + r"(expand_forms_\w+|lower_step|resolve_scopes\w*|convert_closures|linearize_ir|ensure_attributes|to_lowered_expr|expand_macro\w*|to_code_info|compile_\w+_ex)(!|#.*)?$"),
    ("interpreter", r"^(eval_body|eval_stmt_value|eval_value\w*|do_call|do_invoke|i?jl_interpret_\w+|jl_fptr_interpret_call|eval_phi|eval_methoddef|eval_\w+|jl_interpret_opaque_closure)$"),
    ("toplevel eval", r"^(i?jl_toplevel_eval\w*|jl_toplevel_\w+|i?jl_eval_thunk|jl_eval_module_expr|i?jl_method_def\w*|i?jl_generic_function_def|i?jl_new_struct\w*type|jl_eval_structtype|body_attributes|jl_code_requires_compiler|i?jl_load\w*|i?jl_parse_eval_all|i?jl_eval_string)$"),
    ("package loading (Julia)", r"^" + J + r"(_?_?require\w*|_include_from_serialized|stale_cachefile|_tryrequire_from_serialized|locate_package\w*|identify_package\w*|run_module_init|_require_search_from_serialized|_require_from_serialized|register_restored_modules|run_package_callbacks|run_extension_callbacks|insert_extension_triggers|manifest_deps_get|explicit_manifest_\w+|explicit_project_\w+|env_project_file|project_deps_get|project_file_\w+|parsed_toml|get_updated_dict|find_all_in_cache_path|isfile_casesensitive|isvalid_cache_header|parse_cache_header|read_dependency_src|isprecompiled|compilecache_path|cache_file_entry|entry_point_and_project_file\w*|implicit_\w+|load_path\w*|active_project|get_preferences\w*|collect_preferences|recursive_prefs_merge|maybe_cachefile_lock|_concrete_dependencies|include_dependency|start_loading|end_loading|register_root_module|root_module\w*|maybe_root_module|package_locks|loaded_modules_order|restore_depmods|_crc32c|isvalid_file_crc|isvalid_pkgimage_crc|read_module_list|read_verify_mod_list|get_pkgversion_from_path|PkgId|uuid5|dummy_uuid|tryparse_toml|TOML\.\w+|parse_toml|reparse|parse_array|parse_value|parse_table|parse_string\w*|parse_number\w*|parse_key\w*|parse_entry|toplevel_keyvalue|accept_batch\w*|accept|eat_char|peek|skip_ws\w*|take_substring|point_to_line|maybe_loaded_precompile|compilecache|create_expr_cache|include_package_for_output|check_package_module_loaded\w*|__init__)(!|#.*)?$"),
    ("task/scheduler", r"^(jl_task_get_next|i?jl_switch\w*|ctx_switch|i?jl_process_events|uv_run|uv__io_poll|i?jl_task_\w+|jl_safepoint_\w+|i?jl_wakeup_thread|jl_threadfun|i?jl_gc_safepoint\w*|jl_start_fiber\w*|jl_set_fiber|jl_swap_fiber|jl_finish_task|i?jl_new_task|start_task|wait|poptask|try_yieldto|yield\w*|schedule|enq_work|task_done_hook|jl_parallel_\w+|i?jl_enter_threaded_region|i?jl_exit_threaded_region|jl_init_\w*thread\w*|scheduler_\w+|uv_\w+|uv__\w+)$"),
    ("exit", r"^(i?jl_atexit_hook|exit|__run_exit_handlers|_atexit|i?jl_exit|jl_exit_thread\w*|i?jl_gc_run_all_finalizers|jl_write_coverage_data|jl_write_malloc_log|__libc_start_call_main_exit)$"),
    ("kernel exec/exit/fork", r"^(do_exit|do_group_exit|__x64_sys_execve|bprm_execve|load_elf_binary|__do_sys_clone\w*|kernel_clone|__x64_sys_exit_group|exit_mmap|mmput|exec_mmap|begin_new_exec)$"),
    ("runtime init", r"^(_finish_jl_init_|i?jl_init_\w*|jl_init_\w+|julia_init|i?jl_init|jl_install_\w+|jl_resolve_sysimg_location|init_stdio\w*|post_boot_hooks|jl_start_threads|jl_init_threading|i?jl_gc_init|libsupport_init|jl_load_libjulia_internal|jl_load_repl|jl_repl_entrypoint|true_main|exec_options|exec_program|load_julia_startup|process_options|__init_build_id|init_load_path|init_depot_path|init_active_project|__init__!?)$"),
    ("generic dispatch", r"^(i?jl_apply_generic\w*|jl_apply|_jl_invoke|i?jl_invoke\w*|jl_f_\w+|i?jl_call\w*|jl_fptr_\w+|i?jl_f__apply\w*|do_apply|jl_f__call_latest|i?jl_invoke_oc)$"),
]]
COSTS = [(p, re.compile(r)) for p, r in [
    ("page fault", r"^(asm_)?exc_page_fault$"),
    ("syscall", r"^(do_syscall_64|entry_SYSCALL_64\w*|__x64_sys_\w+|x64_sys_call)$"),
    ("interrupt/kernel", r"^(asm_sysvec_\w+|sysvec_\w+|asm_common_interrupt|ret_from_fork\w*|irqentry_\w+)$"),
]]
LEAF_COSTS = [(p, re.compile(r)) for p, r in [
    ("malloc/free", r"^(_int_malloc|_int_free\w*|malloc|free|cfree|realloc|calloc|__libc_(malloc|free|realloc|calloc|memalign)|malloc_consolidate|operator new\w*|operator delete\w*|_int_realloc|sysmalloc|unlink_chunk\w*|tcache_\w+|__default_morecore|_int_memalign|posix_memalign|aligned_alloc|mi_\w+|_mi_\w+)(\(|$|@)"),
    ("memcpy/memset/str", r"^__(mem(move|cpy|set|cmp|chr|rchr)|str(len|cmp|chr|ncmp|nlen|cpy)|rawmemchr|wmem\w+)_\w+|^(memcpy|memset|memmove|memcmp|strlen)(@.*)?$"),
    ("gc allocation", r"^(i?jl_gc_(small_|big_|pool_|managed_)?alloc\w*|jl_gc_alloc_?\w*|i?jl_gc_alloc_typed|jl_gc_perm_alloc\w*|gc_alloc_\w+|i?jl_alloc_\w+|i?jl_gc_counted_\w+|jl_gc_big_alloc\w*|i?jl_gc_managed_\w+|jl_gc_try_alloc_pages\w*|i?jl_new_\w*array\w*|i?jl_genericmemory_\w+|i?jl_gc_pool_alloc\w*)$"),
    ("locks", r"^(__lll_lock_wa\w+|pthread_mutex_\w+|___pthread_mutex_\w+|__pthread_mutex_\w+|pthread_rwlock_\w+|__GI___pthread_\w+|jl_mutex_\w+|i?jl_lock_\w+|uv_mutex_\w+|futex_\w+|__futex_\w+|pthread_cond_\w+|___pthread_cond_\w+)$"),
]]
_memo = {}

def _match(fn):
    r = _memo.get(fn, 0)
    if r == 0: r = _memo[fn] = next((p for p, rx in PHASES if rx.search(fn)), None)
    return r

def classify(funcs, dsos):
    """-> (phase, parent, cost)"""
    cost = None
    for f, d in zip(funcs[:40], dsos[:40]):
        if d == "[kernel]":
            c = next((p for p, rx in COSTS if rx.search(f)), None)
            if c: cost = c; break
        else: break
    if cost is None and funcs:
        if dsos[0] == "[kernel]": cost = "interrupt/kernel"
        else:
            for f in funcs[:3]:  # allocators call helpers
                cost = next((p for p, rx in LEAF_COSTS if rx.search(f)), None)
                if cost: break
    phase = parent = None
    for f in funcs:
        p = _match(f)
        if not p: continue
        if phase is None: phase = p
        elif p != phase and p != "generic dispatch": parent = p; break
    if phase is None:
        d = next((d for d in dsos if d != "[kernel]"), "?")
        if d == "[jit]": phase = "jit code"
        elif d.startswith("libjulia"): phase = "runtime (libjulia), other"
        elif d.startswith("libLLVM"): phase = "llvm, other"
        elif d.endswith(".so") and not d.startswith("lib"): phase = "julia code (image)"
        else: phase = f"other: {d}"
    return phase, parent or "-", cost or "own code"


def ingest(d):
    runs = sorted(os.path.join(d, x) for x in os.listdir(d) if os.path.exists(os.path.join(d, x, "meta.json")))
    out = d.rstrip("/") + ".duckdb"
    subprocess.run([sys.executable, os.path.join(HERE, "..", "ingest.py"), out, *runs], check=True)
    print("wrote", out)


def sections_of(r, t0):
    """[(name, start_ns, end_ns)] relative to the profile's clock"""
    if "marks_ns" in r:
        m = [x - t0 for x in r["marks_ns"]]; names = list(r["sections"])
        return [("startup", -1e18, m[0])] + [(n, m[i], m[i + 1]) for i, n in enumerate(names)] + [("exit", m[-1], 1e18)]
    if "marks" in r:
        m = [(n, x - t0) for n, x in r["marks"]]; out = []; prev = ("spawn", -1e18)
        for n, x in m[1:]:
            if n == "prompt": out.append(("to prompt", prev[1], x))
            elif n.endswith(".send"): out.append(("idle", prev[1], x))
            elif n.endswith(".done"): out.append((n[:-5], prev[1], x))
            prev = (n, x)
        out.append(("exit", prev[1], 1e18)); return out
    return [("all", -1e18, 1e18)]


def analyze(db, runs, res):
    """Merge the recordings of one benchmark (`name#rep`). Stack ids are per recording, so keys are (run, stack_id)."""
    st, cls, S, wall, secs_all = {}, {}, [], 0.0, []
    for run in runs:
        r = res.get(run); hz, t0, w_ = db.execute("SELECT hz, t0, wall_s FROM runs WHERE run=?", [run]).fetchone(); wall += w_
        secs = sections_of(r, t0) if r else [("all", -1e18, 1e18)]
        for n, _, _ in secs:
            if n not in secs_all: secs_all.append(n)
        for i, f, d in db.execute("SELECT stack_id, funcs, dsos FROM stacks WHERE run=?", [run]).fetchall():
            st[(run, i)] = (f, d); cls[(run, i)] = classify(f, d)
        for ts, pid, tid, comm, sid in db.execute("SELECT ts, pid, tid, comm, stack_id FROM samples WHERE run=? AND kind='cpu'", [run]).fetchall():
            name = next((n for n, a, b in secs if a <= ts < b), secs[-1][0])
            S.append((name, pid, tid, comm, (run, sid)))
    return hz, wall, [(n, 0, 0) for n in secs_all], st, cls, S


def report(db, bench, runs, res, out):
    hz, wall, secs, st, cls, S = analyze(db, runs, res)
    run, r = bench, res.get(runs[0]); k_ = len(runs)
    inlist = "(" + ",".join("'" + x.replace("'", "''") + "'" for x in runs) + ")"
    w = lambda s="": out.write(s + "\n")
    n = len(S); w(f"=== {run}: {k_} recording(s) merged; all numbers below are sums over them. wall {wall:.3f}s, on-CPU {n / hz:.3f}s in {len({x[1] for x in S})} process(es), {len({x[2] for x in S})} thread(s)")
    if r:
        if "sections" in r: w("first recording, timed sections (s): startup=%.3f " % r["startup"] + " ".join(f"{k}={x['wall']:.3f} (compile {x['compile']:.3f}, gc {x['gc']:.3f})" for k, x in r["sections"].items()) + " exit=%.3f" % r["exit"])
        if "steps" in r: w("first recording, timed steps (s): prompt=%.3f " % r.get("prompt", -1) + " ".join(f"{k}={x:.3f}" for k, x in r["steps"].items()) + " exit=%.3f" % r["exit"])
    by = collections.Counter((s, cls[sid][0]) for s, _, _, _, sid in S); tot = collections.Counter(s for s, *_ in S)
    summary = []
    w("\n-- CPU seconds by section and phase (phase = leaf-most frame that names an activity)")
    for name, _, _ in secs:
        if not tot[name]: continue
        w(f"  [{name}] {tot[name] / hz:.3f}s")
        for (s, p), c in sorted(by.items(), key=lambda x: -x[1]):
            if s != name: continue
            summary.append((run, name, p, c / hz))
            if c / tot[name] >= 0.01 or c / hz >= 0.02: w(f"      {c / hz:8.3f}s {100 * c / tot[name]:5.1f}%  {p}")
    pp = collections.Counter((cls[sid][0], cls[sid][1]) for *_, sid in S)
    w("\n-- phase under parent activity (CPU s), whole run")
    for (p, q), c in pp.most_common(28):
        if c / n >= 0.004: w(f"  {c / hz:8.3f}s {100 * c / n:5.1f}%  {p:34s} <- {q}")
    cc = collections.Counter(cls[sid][2] for *_, sid in S)
    w("\n-- what the leaf is doing (CPU s), whole run: " + ", ".join(f"{k} {v / hz:.3f}s ({100 * v / n:.1f}%)" for k, v in cc.most_common()))
    cp = collections.Counter((cls[sid][2], cls[sid][0]) for *_, sid in S if cls[sid][2] != "own code")
    for (c_, p), v in cp.most_common(14):
        if v / n >= 0.004: w(f"  {v / hz:8.3f}s {100 * v / n:5.1f}%  {c_:18s} in {p}")
    th = collections.Counter((comm, pid) for _, pid, _, comm, _ in S)
    w("\n-- CPU by process and thread name: " + ", ".join(f"{k[0]}[{k[1]}] {v / hz:.3f}s" for k, v in th.most_common(8)))
    def top(name, k, filt=lambda s: True):
        c = collections.Counter(); m = 0
        for s, _, _, _, sid in S:
            if not filt(s): continue
            f, d = st[sid]; m += 1
            if f: c[(f[0][:110], d[0])] += 1
        w(f"\n-- top self functions{name} ({m / hz:.3f}s)")
        for (f, d), v in c.most_common(k): w(f"  {v / hz:8.3f}s {100 * v / max(m, 1):5.1f}%  {f}  [{d}]")
    top("", 30)
    heavy = [x for x, _ in tot.most_common(3) if x not in ("all",)]
    for h in heavy[:2]:
        if tot[h] / max(n, 1) > 0.1 and len(tot) > 1: top(f" in section [{h}]", 18, lambda s, h=h: s == h)
    def incl(name, k, filt=lambda s: True, dso=lambda d: True):
        c = collections.Counter(); m = 0
        for s, _, _, _, sid in S:
            if not filt(s): continue
            f, d = st[sid]; m += 1
            for x in {(a[:110], b) for a, b in zip(f, d) if dso(b)}: c[x] += 1
        w(f"\n-- top inclusive frames{name} ({m / hz:.3f}s)")
        for (f, d), v in c.most_common(k): w(f"  {v / hz:8.3f}s {100 * v / max(m, 1):5.1f}%  {f}  [{d}]")
    notllvm = lambda d: not d.startswith(("libLLVM", "[kernel]", "libc.", "libstdc++", "ld-linux"))
    incl(" outside LLVM, libc and the kernel", 60, dso=notllvm)
    for h in heavy[:2]:
        if tot[h] / max(n, 1) > 0.1 and len(tot) > 1: incl(f" in section [{h}] outside LLVM, libc and the kernel", 45, lambda s, h=h: s == h, notllvm)
    off = db.execute("""SELECT list_filter(list_zip(funcs, dsos), lambda x: x[2] NOT IN ('[kernel]','libc.so.6','ld-linux-x86-64.so.2'))[1][1] waiter, comm, count(*) n, sum(off_ns)/1e9 s, sum(runq_ns)/1e9 runq
        FROM offcpu JOIN stacks USING(run,stack_id) WHERE run IN """ + inlist + """ AND off_ns>2e5 GROUP BY 1,2 ORDER BY 4 DESC LIMIT 14""").fetchall()
    w("\n-- off-CPU waits > 0.2 ms by first frame outside the kernel and libc (thread, count, seconds, of which waiting for a CPU)")
    for wt, comm, k, s, rq in off: w(f"  {s:8.3f}s n={k:<6d} runq={rq or 0:.3f}s  {comm:16s} {str(wt)[:100]}")
    fl = db.execute("SELECT (run, stack_id), count(*) FROM samples WHERE run IN " + inlist + " AND kind='fault' GROUP BY 1").fetchall()
    fl = [((a["run"], a["stack_id"]) if isinstance(a, dict) else tuple(a), k) for a, k in fl]
    per = db.execute("SELECT fault_period FROM runs WHERE run=?", [runs[0]]).fetchone()[0]
    fc = collections.Counter()
    for sid, k in fl:
        if sid in cls: fc[cls[sid][0]] += k
    w("\n-- user page faults by phase (estimated MB touched): " + ", ".join(f"{p} {k * per * 4 / 1024:.0f}" for p, k in fc.most_common(10)))
    sc = db.execute("SELECT name, sum(count)::BIGINT n, sum(ns)/1e9 s FROM syscalls WHERE run IN " + inlist + " AND name NOT IN ('futex','epoll_wait','epoll_pwait','rt_sigtimedwait','wait4','poll','clock_nanosleep','rt_sigsuspend','select','pselect6','read','nanosleep') GROUP BY 1 ORDER BY 3 DESC LIMIT 12").fetchall()
    w("-- system calls by time (waits left out): " + ", ".join(f"{a} n={b} {c:.3f}s" for a, b, c in sc))
    rss = db.execute("SELECT max(rss_anon_kb)/1024, max(rss_file_kb)/1024 FROM metrics WHERE run IN " + inlist).fetchone()
    w(f"-- peak RSS of one process: anonymous {rss[0]:.0f} MB, file-backed {rss[1]:.0f} MB")
    return summary


def main():
    if len(sys.argv) < 3: sys.exit(__doc__)
    if sys.argv[1] == "ingest": return ingest(sys.argv[2])
    db = duckdb.connect(sys.argv[2], read_only=True); res = {}
    for l in open(sys.argv[3]):
        r = json.loads(l); res[f"{r['bench']}#{r['rep']}"] = r
    only_table = sys.argv[1] == "phases"; rest = sys.argv[4:] if only_table else sys.argv[5:]
    outdir = None if only_table else sys.argv[4]; rx = re.compile(rest[0] if rest else "")
    if outdir: os.makedirs(outdir, exist_ok=True)
    groups = collections.defaultdict(list)
    for (run,) in db.execute("SELECT run FROM runs ORDER BY run").fetchall():
        if rx.search(run): groups[run.rsplit("#", 1)[0]].append(run)
    allsum = []
    for bench, runs in sorted(groups.items()):
        if only_table:
            hz, wall, secs, st, cls, S = analyze(db, runs, res)
            for (s, p), c in sorted(collections.Counter((s, cls[sid][0]) for s, _, _, _, sid in S).items(), key=lambda x: -x[1]): allsum.append((bench, s, p, c / hz / len(runs)))
        else:
            with open(os.path.join(outdir, bench + ".txt"), "w") as f: allsum += [(a, b, c, d / len(runs)) for a, b, c, d in report(db, bench, runs, res, f)]
    if outdir:
        with open(os.path.join(outdir, "summary.tsv"), "w") as f:
            f.write("bench\tsection\tphase\tcpu_s_per_run\n")
            for a in allsum: f.write("%s\t%s\t%s\t%.4f\n" % a)
    else:
        for a in allsum: print("%s\t%s\t%s\t%.4f" % a)


if __name__ == "__main__":
    main()
