// This file is a part of Julia. License is MIT: https://julialang.org/license

// This file provides a fallback implementation of the codegen plugin interface,
// used when libjulia-codegen is not available, and loads libjulia-codegen on
// first use when the loader left that to us.

#include "julia.h"
#include "julia_internal.h"
#include "processor.h"

#include "intrinsics.h"

#define UNAVAILABLE { jl_errorf("%s: not available in this build of Julia", __func__); }

#ifdef JL_LIBRARY_STATIC
#include <jl_static_codegen_fallbacks.inc>
#endif

// --- loading libjulia-codegen on first use ---
//
// In a process that the loader starts without libjulia-codegen (and so without
// LLVM), which it reports as JL_CODEGEN_LOAD_LAZY, a call to a codegen function
// that needs the library arrives in `jl_load_codegen`, through the resolver in
// the loader's trampolines. The functions listed in `JL_CODEGEN_LAZY_*`
// (jl_exported_funcs.inc) are the exception: they are called where the library
// cannot be loaded (signal handlers, under runtime locks) or by every process,
// so they stay at the fallbacks in this file until something else loads it.
//
// Loading has two stages, since `jl_init_codegen` needs a working runtime and
// may reach a safepoint, while debug info lookups are needed from threads and
// states where neither is possible:
//  1. load the library, hand it what the fallbacks recorded for its debug info
//     registry, and point the debug info functions at it;
//  2. run `jl_init_codegen`, then point all other functions at it.

#ifndef JL_LIBRARY_STATIC
#define JL_CODEGEN_LAZY 1
#endif

#ifdef JL_CODEGEN_LAZY
static uv_once_t codegen_locks_once = UV_ONCE_INIT;
// serializes loading; a managed thread must be GC-safe while it waits for it
static uv_mutex_t codegen_load_lock;
// protects what the fallbacks record; never held across a safepoint
static uv_mutex_t codegen_record_lock;
// 0: not loaded, 1: loaded, 2: loaded and initialized
static _Atomic(int) codegen_stage = 0;
// whether the runtime got to where it initializes codegen
static int codegen_init_allowed = 0;
static void *codegen_lib = NULL;
// the thread that holds `codegen_load_lock` (or 0), which must not wait for itself
static _Atomic(uintptr_t) codegen_loading_thread = 0;

// the images whose native code was loaded so far (see jl_register_fptrs)
typedef struct _fptrs_record_t {
    struct _fptrs_record_t *next;
    uint64_t image_base;
    jl_image_fptrs_t fptrs;
    jl_code_instance_t **linfos;
    size_t n;
} fptrs_record_t;
static fptrs_record_t *fptrs_records = NULL;
static fptrs_record_t **fptrs_records_tail = &fptrs_records;
static void (*register_fptrs_impl)(uint64_t, const jl_image_fptrs_t*, jl_code_instance_t**, size_t) = NULL;

// the last source path map (see jl_set_debuginfo_source_paths)
static char **source_paths = NULL;
static size_t n_source_paths = 0;
static size_t source_paths_gen = 0; // counts the changes
static void (*set_source_paths_impl)(jl_value_t*) = NULL;

static void codegen_init_locks(void) JL_NOTSAFEPOINT
{
    uv_mutex_init(&codegen_load_lock);
    uv_mutex_init(&codegen_record_lock);
}

static int codegen_is_lazy(void) JL_NOTSAFEPOINT
{
    return jl_loader_codegen_load_mode() == JL_CODEGEN_LOAD_LAZY;
}

static int codegen_loading_here(void) JL_NOTSAFEPOINT
{
    return jl_atomic_load_relaxed(&codegen_loading_thread) == (uintptr_t)uv_thread_self();
}

static int codegen_lock(int wait) JL_NOTSAFEPOINT
{
    if (wait)
        uv_mutex_lock(&codegen_load_lock);
    else if (uv_mutex_trylock(&codegen_load_lock) != 0)
        return 0;
    jl_atomic_store_relaxed(&codegen_loading_thread, (uintptr_t)uv_thread_self());
    return 1;
}

static void codegen_unlock(void) JL_NOTSAFEPOINT
{
    jl_atomic_store_relaxed(&codegen_loading_thread, 0);
    uv_mutex_unlock(&codegen_load_lock);
}

static void *codegen_impl(const char *name) JL_NOTSAFEPOINT
{
    void *addr = NULL;
    if (!jl_dlsym(codegen_lib, name, &addr, 0, 0)) {
        // the loader found it
        jl_safe_printf("ERROR: Unable to load %s from libjulia-codegen\n", name);
        abort();
    }
    return addr;
}

// JULIA_DEBUG_CODEGEN_LOAD says what to report about loading the library:
//  1      what loaded and what initialized it
//  2      and from where
//  trace  every call that needs it, and from where, without initializing it: those
//         calls get the fallback, as with JULIA_LOAD_CODEGEN_LIB=0
static int codegen_debug_level(void) JL_NOTSAFEPOINT
{
    const char *debug = getenv("JULIA_DEBUG_CODEGEN_LOAD");
    if (debug == NULL)
        return 0;
    return strcmp(debug, "trace") == 0 ? 3 : debug[0] == '2' ? 2 : debug[0] == '1';
}

static void codegen_load_report(const char *what, const char *trigger) JL_NOTSAFEPOINT
{
    int debug = codegen_debug_level();
    if (debug == 0)
        return;
    jl_safe_printf("libjulia-codegen: %s for %s\n", what, trigger);
    if (debug >= 2 && jl_get_current_task() != NULL) {
        size_t maxsize = 4096;
        jl_bt_element_t *bt_data = (jl_bt_element_t*)malloc_s((maxsize + JL_BT_MAX_ENTRY_SIZE + 1) * sizeof(jl_bt_element_t));
        size_t bt_size = rec_backtrace(bt_data, maxsize, 0);
        for (size_t i = 0; i < bt_size; i += jl_bt_entry_size(bt_data + i))
            jl_fprint_bt_entry_codeloc(ios_safe_stderr, bt_data + i);
        free(bt_data);
    }
}

// Stage 1. The caller holds `codegen_load_lock`.
static void codegen_load_locked(const char *trigger) JL_NOTSAFEPOINT
{
    codegen_lib = jl_loader_load_codegen();
    uv_mutex_lock(&codegen_record_lock);
    register_fptrs_impl = (void (*)(uint64_t, const jl_image_fptrs_t*, jl_code_instance_t**, size_t))codegen_impl("jl_register_fptrs_impl");
    while (fptrs_records != NULL) {
        fptrs_record_t *rec = fptrs_records;
        fptrs_records = rec->next;
        register_fptrs_impl(rec->image_base, &rec->fptrs, rec->linfos, rec->n);
        free(rec);
    }
    uv_mutex_unlock(&codegen_record_lock);
    jl_loader_publish_codegen(0);
    jl_atomic_store_release(&codegen_stage, 1);
    codegen_load_report("loaded", trigger);
}

// Hand the library the source path map that the fallback recorded. Allocates, so the
// record lock is only taken once the map is built.
static void codegen_replay_source_paths(jl_task_t *ct) JL_CANSAFEPOINT
{
    void (*impl)(jl_value_t*) = (void (*)(jl_value_t*))codegen_impl("jl_set_debuginfo_source_paths_impl");
    if (ct == NULL) {
        // A thread that the runtime does not manage cannot allocate the map: the JIT's
        // debug info keeps the source paths of the build until Base sets the map again.
        uv_mutex_lock(&codegen_record_lock);
        set_source_paths_impl = impl;
        uv_mutex_unlock(&codegen_record_lock);
        return;
    }
    jl_value_t *map = NULL;
    JL_GC_PUSH1(&map);
    while (1) {
        uv_mutex_lock(&codegen_record_lock);
        size_t gen = source_paths_gen;
        size_t n = n_source_paths;
        char **paths = NULL;
        if (gen != 0) {
            paths = (char**)malloc_s((n + 1) * sizeof(char*));
            for (size_t i = 0; i < n; i++)
                paths[i] = strdup(source_paths[i]);
        }
        uv_mutex_unlock(&codegen_record_lock);
        if (paths != NULL) {
            map = (jl_value_t*)jl_alloc_svec(n);
            for (size_t i = 0; i < n; i++) {
                jl_svecset(map, i, jl_cstr_to_string(paths[i]));
                free(paths[i]);
            }
            free(paths);
        }
        uv_mutex_lock(&codegen_record_lock);
        if (gen == source_paths_gen) {
            if (map != NULL)
                impl(map);
            set_source_paths_impl = impl;
            uv_mutex_unlock(&codegen_record_lock);
            break;
        }
        // it changed meanwhile
        uv_mutex_unlock(&codegen_record_lock);
    }
    JL_GC_POP();
}

// Stage 2. The caller holds `codegen_load_lock`, and is not GC-safe if it is managed.
static void codegen_init_locked(jl_task_t *ct, const char *trigger) JL_CANSAFEPOINT
{
    // as when this runs during startup, without collections
    int gc_was_enabled = 1;
    if (ct != NULL)
        gc_was_enabled = jl_gc_enable(0);
    else
        jl_gc_enable_from_nonmutator(0);
    ((void (*)(void))codegen_impl("jl_init_codegen_impl"))();
    codegen_replay_source_paths(ct);
    jl_loader_publish_codegen(1);
    jl_atomic_store_release(&codegen_stage, 2);
    if (ct != NULL)
        jl_gc_enable(gc_was_enabled);
    else
        jl_gc_enable_from_nonmutator(1);
    codegen_load_report("initialized", trigger);
}
#endif // JL_CODEGEN_LAZY

// Load libjulia-codegen and initialize it, if this process loads it on first use and
// did not do so yet. `trigger` names what needs it. Returns 0, or 1 if the caller is
// to use the fallback of the function it wanted (see JULIA_DEBUG_CODEGEN_LOAD).
JL_DLLEXPORT int jl_load_codegen(const char *trigger)
{
#ifdef JL_CODEGEN_LAZY
    if (jl_atomic_load_acquire(&codegen_stage) == 2 || !codegen_is_lazy())
        return 0;
    uv_once(&codegen_locks_once, codegen_init_locks);
    // The library calls itself through the loader while this thread initializes it.
    if (codegen_loading_here())
        return 0;
    // NULL before the runtime is initialized, and on threads that it does not manage
    jl_task_t *ct = jl_get_current_task();
    int8_t gc_state = 0;
    if (ct != NULL)
        gc_state = jl_gc_safe_enter(ct->ptls);
    if (codegen_init_allowed && codegen_debug_level() == 3) {
        // load it for its debug info only, to say where the call comes from
        jl_load_codegen_debuginfo(1);
        if (ct != NULL)
            jl_gc_safe_leave(ct->ptls, gc_state);
        codegen_load_report("needed", trigger);
        return 1;
    }
    codegen_lock(1);
    if (jl_atomic_load_relaxed(&codegen_stage) == 0)
        codegen_load_locked(trigger);
    // Every managed thread that waits for the lock is GC-safe, so this one may wait
    // for a collection while it holds the lock.
    if (ct != NULL)
        jl_gc_safe_leave(ct->ptls, gc_state);
    if (jl_atomic_load_relaxed(&codegen_stage) == 1 && codegen_init_allowed) {
        if (ct != NULL)
            gc_state = jl_gc_unsafe_enter(ct->ptls);
        codegen_init_locked(ct, trigger);
        if (ct != NULL)
            jl_gc_unsafe_leave(ct->ptls, gc_state);
    }
    codegen_unlock();
#else
    (void)trigger;
#endif
    return 0;
}

// Load libjulia-codegen for its debug info lookups (stage 1), if this process loads it on
// first use and did not do so yet. May run on any thread and in any GC state, so with
// `wait` it must be called GC-safe, and without it gives up when another thread is
// loading or initializing the library. Returns whether the lookups can be used now.
int jl_load_codegen_debuginfo(int wait) JL_NOTSAFEPOINT
{
#ifdef JL_CODEGEN_LAZY
    int stage = jl_atomic_load_acquire(&codegen_stage);
    if (stage == 2)
        return 1;
    if (!codegen_is_lazy())
        return jl_loader_codegen_load_mode() != JL_CODEGEN_LOAD_NEVER;
    uv_once(&codegen_locks_once, codegen_init_locks);
    uintptr_t loading = jl_atomic_load_relaxed(&codegen_loading_thread);
    if (loading == (uintptr_t)uv_thread_self())
        return stage != 0;
    if (stage == 1 && loading == 0)
        return 1;
    // LLVM is not to be used while another thread initializes it
    if (!codegen_lock(wait))
        return 0;
    if (jl_atomic_load_relaxed(&codegen_stage) == 0)
        codegen_load_locked("debug info");
    codegen_unlock();
    return 1;
#else
    (void)wait;
    return 1;
#endif
}

// Whether those lookups are there, without loading anything.
int jl_codegen_debuginfo_loaded(void) JL_NOTSAFEPOINT
{
#ifdef JL_CODEGEN_LAZY
    return jl_loader_codegen_load_mode() == JL_CODEGEN_LOAD_EAGER || jl_atomic_load_relaxed(&codegen_stage) != 0;
#else
    return 1;
#endif
}

// Called once the runtime can initialize codegen: does so, unless the library is
// loaded on first use and nothing asks for it at startup.
void jl_init_codegen_or_defer(void)
{
#ifdef JL_CODEGEN_LAZY
    if (codegen_is_lazy()) {
        // `jl_init_codegen` sets these too. They do not depend on LLVM, and are read
        // (`Base.CodegenParams()`) by code that does not load the library.
        jl_default_debug_info_kind = jl_default_cgparams.debug_info_kind = 1; // DICompileUnit::DebugEmissionKind::FullDebug
        jl_default_cgparams.debug_info_level = (int)jl_options.debug_level;
#ifndef JL_NDEBUG
        jl_default_cgparams.debug_info_inline_scopes = 1;
#endif
        uv_once(&codegen_locks_once, codegen_init_locks);
        codegen_lock(1);
        codegen_init_allowed = 1;
        int loaded = jl_atomic_load_relaxed(&codegen_stage) != 0;
        codegen_unlock();
        // Load it now if something used it already, in processes that are sure to
        // need it, and where initializing it has effects that are expected at startup.
        if (loaded || jl_generating_output() || getenv("JULIA_LLVM_ARGS") ||
            getenv("ENABLE_GDBLISTENER") || getenv("ENABLE_JITPROFILING"))
            (void)jl_load_codegen("startup");
        return;
    }
#endif
    jl_init_codegen();
}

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
    return 0;
}

JL_DLLEXPORT void jl_register_fptrs_fallback(uint64_t image_base, const struct _jl_image_fptrs_t *fptrs,
                       jl_code_instance_t **linfos, size_t n)
{
#ifdef JL_CODEGEN_LAZY
    if (!codegen_is_lazy())
        return;
    // remember the image for when libjulia-codegen is loaded
    uv_once(&codegen_locks_once, codegen_init_locks);
    fptrs_record_t *rec = (fptrs_record_t*)malloc_s(sizeof(fptrs_record_t));
    rec->next = NULL;
    rec->image_base = image_base;
    rec->fptrs = *fptrs;
    rec->linfos = linfos;
    rec->n = n;
    uv_mutex_lock(&codegen_record_lock);
    if (register_fptrs_impl != NULL) {
        // it was loaded while we got here
        uv_mutex_unlock(&codegen_record_lock);
        free(rec);
        register_fptrs_impl(image_base, fptrs, linfos, n);
        return;
    }
    *fptrs_records_tail = rec;
    fptrs_records_tail = &rec->next;
    uv_mutex_unlock(&codegen_record_lock);
#else
    (void)image_base; (void)fptrs; (void)linfos; (void)n;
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

JL_DLLEXPORT void jl_set_debuginfo_source_paths_fallback(jl_value_t *map)
{
#ifdef JL_CODEGEN_LAZY
    if (!codegen_is_lazy())
        return;
    // remember the map for when libjulia-codegen is loaded
    uv_once(&codegen_locks_once, codegen_init_locks);
    size_t n = jl_svec_len(map);
    char **paths = (char**)malloc_s((n + 1) * sizeof(char*));
    for (size_t i = 0; i < n; i++)
        paths[i] = strdup(jl_string_data(jl_svecref(map, i)));
    uv_mutex_lock(&codegen_record_lock);
    if (set_source_paths_impl != NULL) {
        // it was loaded while we got here
        set_source_paths_impl(map);
    }
    else {
        char **old_paths = source_paths;
        size_t old_n = n_source_paths;
        source_paths = paths;
        n_source_paths = n;
        source_paths_gen++;
        paths = old_paths;
        n = old_n;
    }
    uv_mutex_unlock(&codegen_record_lock);
    if (paths != NULL) {
        for (size_t i = 0; i < n; i++)
            free(paths[i]);
        free(paths);
    }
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
