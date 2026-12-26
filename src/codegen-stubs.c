// This file is a part of Julia. License is MIT: https://julialang.org/license

// This file provides a fallback implementation of the codegen plugin interface,
// used when libjulia-codegen is not available, and loads libjulia-codegen on
// first use where the loader left that to us.

#include "julia.h"
#include "julia_internal.h"
#include "processor.h"

#include "intrinsics.h"

#ifndef _OS_WINDOWS_
#include <dlfcn.h>
#endif

#define UNAVAILABLE { jl_errorf("%s: not available in this build of Julia", __func__); }

#ifdef JL_LIBRARY_STATIC
#include <jl_static_codegen_fallbacks.inc>
#endif

// --- loading libjulia-codegen on first use ---
//
// Where `jl_loader_codegen_is_lazy()`, the process starts without libjulia-codegen, and
// so without LLVM. A call to a codegen function that needs it gets to `jl_load_codegen`,
// through the resolver in the loader's trampolines. The functions listed in
// JL_CODEGEN_LAZY_FALLBACK_FUNCS stay at the fallbacks in this file until then.

#ifndef JL_LIBRARY_STATIC
static uv_once_t codegen_locks_once = UV_ONCE_INIT;
// serializes loading; managed threads wait for it GC-safe
static uv_mutex_t codegen_load_lock;
// protects what the fallbacks record; never held across a safepoint
static uv_mutex_t codegen_record_lock;
static _Atomic(int) codegen_ready = 0; // loaded and initialized
static int codegen_init_allowed = 0; // whether startup got to where it initializes codegen
static void *codegen_lib = NULL;
// the thread that holds `codegen_load_lock`, or 0
static _Atomic(uintptr_t) codegen_loading_thread = 0;

// the images registered so far (see `jl_register_fptrs`)
typedef struct _fptrs_record_t {
    struct _fptrs_record_t *next;
    uint64_t image_base;
    jl_image_fptrs_t fptrs;
    jl_code_instance_t **linfos;
    size_t n;
} fptrs_record_t;
static fptrs_record_t *fptrs_records = NULL;
typedef void (*register_fptrs_t)(uint64_t, const jl_image_fptrs_t*, jl_code_instance_t**, size_t) JL_NOTSAFEPOINT;
static register_fptrs_t register_fptrs_impl = NULL;
// the last argument of `jl_set_debuginfo_source_paths`, globally rooted
static jl_value_t *source_paths = NULL;
typedef void (*set_source_paths_t)(jl_value_t*) JL_NOTSAFEPOINT;
static set_source_paths_t set_source_paths_impl = NULL;

static void codegen_init_locks(void) JL_NOTSAFEPOINT
{
    uv_mutex_init(&codegen_load_lock);
    uv_mutex_init(&codegen_record_lock);
}

static void *codegen_impl(const char *name) JL_NOTSAFEPOINT
{
    void *addr = NULL;
    jl_dlsym(codegen_lib, name, &addr, 0, 0); // the loader found it
    return addr;
}

int jl_codegen_deferred(void) JL_NOTSAFEPOINT
{
    return jl_loader_codegen_is_lazy() && !jl_atomic_load_relaxed(&codegen_ready);
}

// Load the library and hand it what the fallbacks recorded.
static void codegen_load_locked(void) JL_NOTSAFEPOINT
{
    codegen_lib = jl_loader_load_codegen();
    uv_mutex_lock(&codegen_record_lock);
    register_fptrs_impl = (register_fptrs_t)codegen_impl("jl_register_fptrs_impl");
    set_source_paths_impl = (set_source_paths_t)codegen_impl("jl_set_debuginfo_source_paths_impl");
    while (fptrs_records != NULL) {
        fptrs_record_t *rec = fptrs_records;
        fptrs_records = rec->next;
        register_fptrs_impl(rec->image_base, &rec->fptrs, rec->linfos, rec->n);
        free(rec);
    }
    if (source_paths != NULL)
        set_source_paths_impl(source_paths);
    uv_mutex_unlock(&codegen_record_lock);
}

// Load libjulia-codegen and initialize it, unless that was done or is not to be done on
// first use. Before the runtime can initialize it, and on threads that the runtime does
// not manage, this only loads it. The caller may be in any GC state.
JL_DLLEXPORT void jl_load_codegen(void) JL_NO_SAFEPOINT_ANALYSIS
{
    if (!jl_loader_codegen_is_lazy() || jl_atomic_load_acquire(&codegen_ready))
        return;
    uv_once(&codegen_locks_once, codegen_init_locks);
    // The library calls itself through the loader while this thread initializes it.
    if (jl_atomic_load_relaxed(&codegen_loading_thread) == (uintptr_t)uv_thread_self())
        return;
    jl_task_t *ct = jl_get_current_task();
    int8_t gc_state = 0;
    if (ct != NULL)
        gc_state = jl_gc_safe_enter(ct->ptls);
    uv_mutex_lock(&codegen_load_lock);
    jl_atomic_store_relaxed(&codegen_loading_thread, (uintptr_t)uv_thread_self());
    if (codegen_lib == NULL)
        codegen_load_locked();
    if (ct != NULL) {
        // may wait for a collection, but no thread that the collector waits for wants the lock
        jl_gc_safe_leave(ct->ptls, gc_state);
        if (codegen_init_allowed && !jl_atomic_load_relaxed(&codegen_ready)) {
            gc_state = jl_gc_unsafe_enter(ct->ptls);
            int gc_was_enabled = jl_gc_enable(0); // as during startup
            ((void (*)(void))codegen_impl("jl_init_codegen_impl"))();
            jl_gc_enable(gc_was_enabled);
            jl_loader_publish_codegen();
            jl_atomic_store_release(&codegen_ready, 1);
            jl_gc_unsafe_leave(ct->ptls, gc_state);
        }
    }
    jl_atomic_store_relaxed(&codegen_loading_thread, 0);
    uv_mutex_unlock(&codegen_load_lock);
}

// Initialize codegen at startup, or leave that to its first use.
void jl_init_codegen_or_defer(void)
{
    if (!jl_loader_codegen_is_lazy()) {
        jl_init_codegen();
        return;
    }
    // `jl_init_codegen` sets these too, but `Base.CodegenParams()` reads them without it
    jl_default_debug_info_kind = jl_default_cgparams.debug_info_kind = 1; // DICompileUnit::DebugEmissionKind::FullDebug
    jl_default_cgparams.debug_info_level = (int)jl_options.debug_level;
#ifndef JL_NDEBUG
    jl_default_cgparams.debug_info_inline_scopes = 1;
#endif
    uv_once(&codegen_locks_once, codegen_init_locks);
    uv_mutex_lock(&codegen_load_lock);
    codegen_init_allowed = 1;
    int loaded = codegen_lib != NULL;
    uv_mutex_unlock(&codegen_load_lock);
    // LLVM reports bad options, and prints the help for them, when it is initialized
    if (loaded || jl_generating_output() || getenv("JULIA_LLVM_ARGS"))
        jl_load_codegen();
}
#else
int jl_codegen_deferred(void) JL_NOTSAFEPOINT
{
    return 0;
}

void jl_init_codegen_or_defer(void)
{
    jl_init_codegen();
}
#endif

JL_DLLEXPORT void jl_dump_native_fallback(void *native_code,
        const char *bc_fname, const char *unopt_bc_fname, const char *obj_fname, const char *asm_fname,
        ios_t *z, uint32_t checksum, const char *unpack_func,
        jl_emission_params_t *params) UNAVAILABLE
JL_DLLEXPORT void jl_get_llvm_gvs_fallback(void *native_code, size_t *num, void **gvs) UNAVAILABLE
JL_DLLEXPORT void jl_get_llvm_gv_inits_fallback(void *native_code, size_t *num, void **inits) UNAVAILABLE
JL_DLLEXPORT void jl_get_llvm_external_fns_fallback(void *native_code, size_t *num_els, jl_code_instance_t *fns) UNAVAILABLE
JL_DLLEXPORT void jl_get_llvm_cis_fallback(void *native_code, size_t *num_els, jl_code_instance_t **CIs) UNAVAILABLE

JL_DLLEXPORT jl_value_t *jl_dump_method_asm_fallback(jl_method_instance_t *linfo, size_t world,
        char emit_mc, char getwrapper, const char* asm_variant, const char *debuginfo, char binary) UNAVAILABLE
JL_DLLEXPORT jl_value_t *jl_dump_function_ir_fallback(jl_llvmf_dump_t *dump, char strip_ir_metadata, char dump_module, const char *debuginfo) UNAVAILABLE
JL_DLLEXPORT void jl_get_llvmf_defn_fallback(jl_llvmf_dump_t *dump, jl_method_instance_t *linfo, jl_code_info_t *src, char getwrapper, char optimize, const char *llvm_options, const jl_cgparams_t params) UNAVAILABLE

JL_DLLEXPORT void *jl_LLVMCreateDisasm_fallback(const char *TripleName, void *DisInfo, int TagType, void *GetOpInfo, void *SymbolLookUp) UNAVAILABLE
JL_DLLEXPORT size_t jl_LLVMDisasmInstruction_fallback(void *DC, uint8_t *Bytes, uint64_t BytesSize, uint64_t PC, char *OutString, size_t OutStringSize) UNAVAILABLE

JL_DLLEXPORT void jl_init_codegen_fallback(void) { }

JL_DLLEXPORT int jl_getFunctionInfo_fallback(jl_frame_t **frames, uintptr_t pointer, int skipC, int noInline)
{
    if (skipC)
        return 0;
    // without debug info, there is only what the dynamic linker knows
    jl_frame_t *frame = (jl_frame_t*)calloc_s(sizeof(jl_frame_t));
    frame->line = -1;
    frame->fromC = 1;
#ifndef _OS_WINDOWS_
    Dl_info dlinfo;
    if (dladdr((void*)pointer, &dlinfo) != 0) {
        if (dlinfo.dli_sname)
            frame->func_name = strdup(dlinfo.dli_sname);
        if (dlinfo.dli_fname)
            frame->file_name = strdup(dlinfo.dli_fname);
    }
#endif
    *frames = frame;
    return 1;
}

JL_DLLEXPORT void jl_register_fptrs_fallback(uint64_t image_base, const struct _jl_image_fptrs_t *fptrs,
                       jl_code_instance_t **linfos, size_t n)
{
#ifndef JL_LIBRARY_STATIC
    if (!jl_loader_codegen_is_lazy())
        return;
    uv_once(&codegen_locks_once, codegen_init_locks);
    uv_mutex_lock(&codegen_record_lock);
    if (register_fptrs_impl != NULL) {
        // it was loaded while we got here
        register_fptrs_impl(image_base, fptrs, linfos, n);
    }
    else {
        fptrs_record_t *rec = (fptrs_record_t*)malloc_s(sizeof(fptrs_record_t));
        *rec = (fptrs_record_t){fptrs_records, image_base, *fptrs, linfos, n};
        fptrs_records = rec;
    }
    uv_mutex_unlock(&codegen_record_lock);
#endif
}

JL_DLLEXPORT void jl_generate_fptr_for_unspecialized_fallback(jl_code_instance_t *unspec)
{
    jl_atomic_store_release(&unspec->invoke, &jl_fptr_interpret_call);
}

JL_DLLEXPORT int jl_compile_codeinst_fallback(jl_code_instance_t *unspec)
{
    // Do nothing. The caller will notice that we failed to provide an ->invoke and trigger
    // appropriate fallbacks.
    return 0;
}

JL_DLLEXPORT void jl_emit_codeinsts_to_jit_fallback(jl_code_instance_t **codeinsts, jl_code_info_t **srcs, int len)
{
    for (int i = 0; i < len; ++i) {
        jl_code_instance_t *codeinst = codeinsts[i];
        jl_code_info_t *src = srcs[i];
        jl_value_t *inferred = jl_atomic_load_relaxed(&codeinst->inferred);
        if (jl_is_code_info(inferred))
            continue;
        if (jl_is_svec(src->edges)) {
            jl_gc_write_atomic(codeinst, codeinst->edges, jl_svec_t, (jl_svec_t*)src->edges, release);
        }
        jl_gc_write_atomic(codeinst, codeinst->debuginfo, jl_debuginfo_t, src->debuginfo, release);
        jl_gc_write_atomic(codeinst, codeinst->inferred, jl_value_t, (jl_value_t*)src, release);
    }
}

JL_DLLEXPORT uint32_t jl_get_LLVM_VERSION_fallback(void)
{
    return 0;
}

JL_DLLEXPORT int jl_compile_extern_c_fallback(LLVMOrcThreadSafeModuleRef llvmmod, void *params, void *sysimg, jl_value_t *name, jl_value_t *declrt, jl_value_t *sigt)
{
    // Assume we were able to register the ccallable with the JIT. The
    // fact that we didn't is not observable since we cannot compile
    // anything else.
    return 1;
}

JL_DLLEXPORT void jl_teardown_codegen_fallback(void) JL_NOTSAFEPOINT
{
}

JL_DLLEXPORT void jl_decorate_llvm_module_fallback(LLVMModuleRef m) JL_NOTSAFEPOINT
{
    (void)m;
}

JL_DLLEXPORT size_t jl_jit_total_bytes_fallback(void)
{
    return 0;
}

JL_DLLEXPORT const char *jl_objcache_disabled_notice_fallback(void)
{
    return NULL;
}

JL_DLLEXPORT jl_value_t *jl_objcache_kv_get_fallback(const char *ns, const uint8_t *key,
                                                     size_t keylen)
{
    return jl_nothing;
}

JL_DLLEXPORT int jl_objcache_kv_put_fallback(const char *ns, const uint8_t *key,
                                             size_t keylen, const uint8_t *val,
                                             size_t vallen)
{
    return 0;
}

JL_DLLEXPORT int jl_objcache_kv_enabled_fallback(void)
{
    return 0;
}

JL_DLLEXPORT int64_t jl_objcache_prune_fallback(int64_t cutoff)
{
    return 0;
}

JL_DLLEXPORT const char *jl_objcache_compact_fallback(const char *dir)
{
    return "the native code cache is not available";
}

JL_DLLEXPORT void jl_jit_register_ci_fallback(jl_code_instance_t *ci)
{
}

JL_DLLEXPORT void jl_jit_unregister_ci_fallback(jl_code_instance_t *ci)
{
}

JL_DLLEXPORT void jl_jit_link_deferred_stubs_fallback(jl_code_instance_t *ci)
{
}

JL_DLLEXPORT void *jl_create_native_fallback(jl_array_t *codeinfos, int external_linkage, int reuse_method_roots, jl_array_t *foreign_link_policy) UNAVAILABLE
JL_DLLEXPORT void *jl_emit_native_fallback(jl_array_t *codeinfos, LLVMOrcThreadSafeModuleRef llvmmod, const jl_cgparams_t *cgparams, int _external_linkage) UNAVAILABLE

JL_DLLEXPORT void jl_dump_compiles_fallback(void *s)
{
}

JL_DLLEXPORT void jl_dump_emitted_mi_name_fallback(void *s)
{
}

JL_DLLEXPORT void jl_set_debuginfo_source_paths_fallback(jl_value_t *map) JL_CANSAFEPOINT
{
#ifndef JL_LIBRARY_STATIC
    if (!jl_loader_codegen_is_lazy())
        return;
    map = jl_as_global_root(map, 1);
    uv_once(&codegen_locks_once, codegen_init_locks);
    uv_mutex_lock(&codegen_record_lock);
    if (set_source_paths_impl != NULL)
        set_source_paths_impl(map); // it was loaded while we got here
    else
        source_paths = map;
    uv_mutex_unlock(&codegen_record_lock);
#endif
}

JL_DLLEXPORT void jl_dump_llvm_opt_fallback(void *s)
{
}

JL_DLLEXPORT jl_value_t *jl_dump_fptr_asm_fallback(uint64_t fptr, char emit_mc, const char* asm_variant, const char *debuginfo, char binary) UNAVAILABLE

JL_DLLEXPORT jl_value_t *jl_dump_function_asm_fallback(jl_llvmf_dump_t* dump, char emit_mc, const char* asm_variant, const char *debuginfo, char binary, char raw) UNAVAILABLE

JL_DLLEXPORT void jl_get_function_id_fallback(void *native_code, jl_code_instance_t *ncode,
        int32_t *func_idx, int32_t *specfunc_idx) UNAVAILABLE


JL_DLLEXPORT void *jl_get_llvm_function_fallback(void *native_code, uint32_t idx) UNAVAILABLE

JL_DLLEXPORT LLVMOrcThreadSafeModuleRef jl_get_llvm_module_fallback(void *native_code) UNAVAILABLE

JL_DLLEXPORT void jl_free_native_fallback(void *native_code) UNAVAILABLE

JL_DLLEXPORT int jl_native_code_is_empty_fallback(void *native_code) UNAVAILABLE

JL_DLLEXPORT void *jl_type_to_llvm_fallback(jl_value_t *jt, LLVMContextRef llvmctxt, bool_t *isboxed) UNAVAILABLE

JL_DLLEXPORT void *jl_struct_to_llvm_fallback(jl_value_t *jt, LLVMContextRef llvmctxt, bool_t *isboxed) UNAVAILABLE

JL_DLLEXPORT jl_value_t *jl_get_libllvm_fallback(void) JL_NOTSAFEPOINT
{
    return jl_nothing;
}

JL_DLLEXPORT uint64_t jl_getUnwindInfo_fallback(uint64_t dwAddr) JL_NOTSAFEPOINT
{
    return 0;
}

JL_DLLEXPORT void jl_register_passbuilder_callbacks_fallback(void *PB) { }

JL_DLLEXPORT void *jl_jit_abi_converter_fallback(jl_task_t *ct, jl_abi_t from_abi, jl_code_instance_t *codeinst) UNAVAILABLE

//LLVM C api to the julia JIT
JL_DLLEXPORT void* JLJITGetLLVMOrcExecutionSession_fallback(void* JIT) UNAVAILABLE

JL_DLLEXPORT void* JLJITGetJuliaOJIT_fallback(void) UNAVAILABLE

JL_DLLEXPORT void* JLJITCreateJITDylib_fallback(void* JIT, const char *Name) UNAVAILABLE

JL_DLLEXPORT void* JLJITAddObjectFile_fallback(void* JIT, void* JD, void* ObjBuffer) UNAVAILABLE

JL_DLLEXPORT void* JLJITAddLLVMIRModule_fallback(void* JIT, void* JD, void* TSM) UNAVAILABLE

JL_DLLEXPORT void* JLJITJDLookup_fallback(void* JIT, void* JD, void* Result, const char *Name, int ExternalJDOnly) UNAVAILABLE

JL_DLLEXPORT void* JLJITMangleAndIntern_fallback(void* JIT, const char *Name) UNAVAILABLE

JL_DLLEXPORT const char *JLJITGetTripleString_fallback(void* JIT) UNAVAILABLE

JL_DLLEXPORT const char JLJITGetGlobalPrefix_fallback(void* JIT) UNAVAILABLE

JL_DLLEXPORT const char *JLJITGetDataLayoutString_fallback(void* JIT) UNAVAILABLE

JL_DLLEXPORT void* JLJITGetIRCompileLayer_fallback(void* JIT) UNAVAILABLE
