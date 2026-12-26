// This file is a part of Julia. License is MIT: https://julialang.org/license

// Bring in the curated lists of exported data and function symbols, then
// perform C preprocessor magic upon them to generate lists of declarations and
// functions to re-export our function symbols from libjulia-internal to libjulia.
#include "../src/jl_exported_data_defs.inc"
#include "../src/jl_exported_funcs.inc"

// define a copy of exported data
#define jl_max_tags 64
JL_DLLEXPORT void *jl_small_typeof[(jl_max_tags << 4) / sizeof(void*)]; // 16-bit aligned, like the GC

// Declare list of exported functions (sans type)
#define XX(name)    JL_DLLEXPORT void name(void);
typedef void (anonfunc)(void);
JL_RUNTIME_EXPORTED_FUNCS(XX)
#ifdef _OS_WINDOWS_
JL_RUNTIME_EXPORTED_FUNCS_WIN(XX)
#endif
JL_CODEGEN_EXPORTED_FUNCS(XX)
#undef XX

// Define holder locations for function addresses as `JL_HIDDEN anonfunc * $(name)_addr = NULL;`
#define XX(name)    JL_HIDDEN anonfunc * name##_addr = NULL;
JL_RUNTIME_EXPORTED_FUNCS(XX)
#ifdef _OS_WINDOWS_
JL_RUNTIME_EXPORTED_FUNCS_WIN(XX)
#endif
JL_CODEGEN_EXPORTED_FUNCS(XX)
#undef XX

// Generate lists of function names and addresses
#define XX(name)    "i" #name,
static const char *const jl_runtime_exported_func_names[] = {
    JL_RUNTIME_EXPORTED_FUNCS(XX)
#ifdef _OS_WINDOWS_
    JL_RUNTIME_EXPORTED_FUNCS_WIN(XX)
#endif
    NULL
};
#undef XX

#define XX(name)    #name"_impl",
static const char *const jl_codegen_exported_func_names[] = {
    JL_CODEGEN_EXPORTED_FUNCS(XX)
    NULL
};
#undef XX

#define XX(name)    #name"_fallback",
static const char *const jl_codegen_fallback_func_names[] = {
    JL_CODEGEN_EXPORTED_FUNCS(XX)
    NULL
};
#undef XX

#define XX(name)    &name##_addr,
static anonfunc **const jl_runtime_exported_func_addrs[] = {
    JL_RUNTIME_EXPORTED_FUNCS(XX)
#ifdef _OS_WINDOWS_
    JL_RUNTIME_EXPORTED_FUNCS_WIN(XX)
#endif
    NULL
};
static anonfunc **const jl_codegen_exported_func_addrs[] = {
    JL_CODEGEN_EXPORTED_FUNCS(XX)
    NULL
};
#undef XX

// Loading libjulia-codegen on first use needs a resolver in the trampolines
#if defined(_OS_LINUX_) && defined(_CPU_X86_64_)
#define JL_CODEGEN_LAZY_SUPPORTED

// When each codegen function leaves its fallback for the library, by index in the
// lists above: 0 = a call to it loads the library, 1 = once the library is
// initialized, 2 = once the library is loaded
#define XX(name)    jl_codegen_idx_##name,
enum {
    JL_CODEGEN_EXPORTED_FUNCS(XX)
    jl_codegen_nfuncs
};
#undef XX
static const unsigned char jl_codegen_lazy_class[jl_codegen_nfuncs] = {
#define XX(name)    [jl_codegen_idx_##name] = 1,
    JL_CODEGEN_LAZY_INIT_FUNCS(XX)
#undef XX
#define XX(name)    [jl_codegen_idx_##name] = 2,
    JL_CODEGEN_LAZY_LOAD_FUNCS(XX)
#undef XX
};

// The stub that a slot holds until then, which passes the slot to
// `jl_codegen_lazy_resolve` (see arch/x86_64/trampolines.S)
#define XX(name)    JL_HIDDEN void name##_lazy(void);
JL_CODEGEN_EXPORTED_FUNCS(XX)
#undef XX
#define XX(name)    &name##_lazy,
static anonfunc *const jl_codegen_lazy_stubs[] = {
    JL_CODEGEN_EXPORTED_FUNCS(XX)
    NULL
};
#undef XX
#endif
