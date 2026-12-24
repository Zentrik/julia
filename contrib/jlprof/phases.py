"""Classify a stack (leaf first) into a compiler phase: the leaf-most matching frame wins."""
import re
RULES = [(p, re.compile(r)) for p, r in [
    ("gc", r"^(_?jl_gc_collect|gc_mark_\w+|gc_sweep_\w+|jl_(parallel|concurrent)_gc_\w+|gc_drain\w*)$"),
    ("objcache", r"ObjCache|^mdb_"),
    ("jit link", r"llvm::jitlink::|llvm::orc::(ObjectLinkingLayer|JITDylib|ExecutionSession)|JLJITLinkMemoryManager|JITLink"),
    ("tpde", r"tpde::|tpde_llvm::|emitTPDE"),
    ("llvm machine codegen", r"llvm::(MachineFunctionPass::runOnFunction|SelectionDAGISel|MachineFunctionPassManager|AsmPrinter|FPPassManager::runOnFunction|legacy::PassManager)"),
    ("llvm opt", r"^llvm::(PassManager<|detail::PassModel<|ModuleToFunctionPassAdaptor|FunctionToLoopPassAdaptor)|^NewPM::run|optimizeModule|add_output_impl.*opt"),
    ("llvm module split/IO", r"^llvm::(CloneModule|WriteBitcode\w*|parseBitcodeFile|getLazyBitcodeModule|Linker::|IRMover|GlobalDCE|lto::)|multiversioning|materializePreserved|serializeModule"),
    ("ir emission", r"^(jl_emit_(code|codeinst|native)\w*|emit_function|emit_\w*|jl_get_llvmf_defn\w*)(\(|$)"),
    ("image write", r"^(jl_create_system_image\w*|jl_save_system_image\w*|jl_write_compiler_output|jl_dump_native\w*|jl_write_values|jl_serialize_\w+|jl_prepare_serialization\w*)"),
    ("image load", r"^(jl_restore_\w+|_?jl_restore_incremental\w*|ijl_restore_\w+|jl_load_sysimg\w*|jl_preload_\w+|jl_image_\w+|jl_apply_binds|jl_set_sysimg\w*)"),
    ("dlopen/reloc", r"^(_?dl_open\w*|_dl_relocate_object|_dl_map_object\w*|_dl_start\w*|dl_main|jl_dlopen|jl_load_dynamic_library)"),
    ("julia optimizer", r"^#*(optimize|run_passes\w*|ssa_inlining_pass!|ipo_dataflow_analysis!|adce_pass!|sroa_pass!|compact!|slot2reg|convert_to_ircode|finish!?opt\w*)(#.*)?$"),
    ("inference", r"^#*(typeinf\w*|abstract_\w+|_typeinf\w*|typeinf_ext\w*|finish\w*nfer\w*|inlining_policy)(!|#.*)?$"),
    ("lowering/parsing", r"^(jl_(ijl_)?(expand|lower|parse)\w*|ijl_(expand|lower|parse)\w*|fl_applyn|apply_cl|parse_stmts\w*|expand_forms_\w+|core_parser_hook|_?parse!?|jl_fl_\w+)(\(|$|#)"),
    ("backedges/method insert", r"^(i?jl_method_table_\w+|jl_insert_(backedges|methods|method_instance)|jl_activate_methods\w*|i?jl_invalidate_\w+|insert_backedges|verify_method\w*|store_backedges|scan_new_code\w*!?|_?jl_method_def\w*|i?jl_method_def)$"),
    ("package loading (Julia)", r"^#*_?_?(require\w*|_include_from_serialized|stale_cachefile|_tryrequire_from_serialized|locate_package\w*|run_module_init|_require_search_from_serialized)$"),
    ("exit", r"^(i?jl_atexit_hook|exit|__run_exit_handlers)$"),
    ("kernel exec/exit/fork", r"^(do_exit|do_group_exit|__x64_sys_execve|bprm_execve|load_elf_binary|__do_sys_clone\w*|kernel_clone)$"),
    ("runtime init", r"^(_finish_jl_init_|i?jl_init_\w*|jl_init_\w+)$"),
    ("user/runtime code", r"^(jl_apply|i?jl_apply_generic|start_task)$"),
]]
_memo = {}
def _match(fn):
    r = _memo.get(fn, 0)
    if r == 0:
        r = _memo[fn] = next((p for p, rx in RULES if rx.search(fn)), None)
    return r
def phase(funcs):
    for f in funcs:
        if p := _match(f): return p
    return "other"

# Stage of a precompile worker, i.e. *why* the time is spent. Unlike phase(), the outermost structure decides.
_ANY = lambda rx: re.compile(rx).search
_CODEGEN = _ANY(r"add_output_impl|^jl_dump_native|add_output<|partitionModule|serializeModule")
_EMIT = _ANY(r"^(i?jl_create_native\w*|jl_emit_native\w*)$"); _OUT = _ANY(r"^(i?jl_)?write_compiler_output$")
_INNER = [(n, _ANY(r)) for n, r in [
    ("inference", r"^i?jl_type_infer$"),
    ("JIT", r"^JuliaOJIT::|^i?jl_compile_codeinst\w*$|^jl_generate_fptr\w*$|^jl_emit_codeinst"),
    ("load deps", r"^#?(__require\w*|_require\w*|_include_from_serialized)(#\d+)?$"),
    ("lowering+macros", r"^(expand_forms_\w+|expand_macro|lower_step|i?jl_(expand|lower|parse)\w*|fl_applyn|_?parse\w*!?)(#.*)?$")]]
STAGES = ["startup/exit", "load deps", "lowering+macros", "inference", "JIT", "run code", "image: emit IR", "image: serialize", "image: codegen", "objcache writer", "gc threads", "link"]
def stage(funcs):
    fs = set(funcs)
    if any(map(_CODEGEN, fs)): return "image: codegen"
    if any(map(_OUT, fs)) or any(map(_EMIT, fs)): return "image: emit IR" if any(map(_EMIT, fs)) else "image: serialize"
    if "ObjCache::writerThread()" in fs: return "objcache writer"
    if any(f.startswith(("jl_parallel_gc", "jl_concurrent_gc")) for f in fs): return "gc threads"
    if "include_package_for_output" in fs or "start_task" in fs:  # workloads often run in their own Tasks
        for f in funcs:  # leaf first
            for n, m in _INNER:
                if m(f): return n
        return "run code"
    return "startup/exit"
