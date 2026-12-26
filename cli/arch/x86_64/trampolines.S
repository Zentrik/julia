// This file is a part of Julia. License is MIT: https://julialang.org/license

// The functions libjulia exports on behalf of libjulia-internal and
// libjulia-codegen: each jumps through the pointer `<name>_addr`, leaving all
// argument registers and the stack as the caller set them up.
//
// Coupled to C code in cli/: the list of functions is src/jl_exported_funcs.inc,
// the `<name>_addr` pointers are defined in cli/jl_exports.h, and
// cli/loader_lib.c fills them in when it loads the libraries.

#include "../../../src/arch/common.h"
#include "../../../src/jl_exported_funcs.inc"

#define XX(name) \
DEBUGINFO(name); \
.global CNAME(name); \
CNAME(name)##:; \
.cfi_startproc; \
SEH_START1(name); \
SEH_START2(); \
    CET_START(); \
    mov CNAMEADDR(name)(%rip),%r11; \
    jmpq *%r11; \
    ud2; \
SEH_END(); \
.cfi_endproc; \
EXPORT(name); \

JL_RUNTIME_EXPORTED_FUNCS(XX)
#ifdef _OS_WINDOWS_
JL_RUNTIME_EXPORTED_FUNCS_WIN(XX)
#endif
JL_CODEGEN_EXPORTED_FUNCS(XX)
#undef XX

#if defined(__linux__)
// Loading libjulia-codegen on first use (see JL_CODEGEN_LAZY_SUPPORTED in
// cli/jl_exports.h): until the library is loaded, the pointer of a function
// that needs it holds `<name>_lazy`, which passes the address of that pointer
// to the resolver below.

#define XX(name) \
DEBUGINFO(name##_lazy); \
HIDDEN(name##_lazy); \
.global CNAME(name##_lazy); \
CNAME(name##_lazy)##:; \
.cfi_startproc; \
    CET_START(); \
    lea CNAMEADDR(name)(%rip),%r11; \
    jmp CNAME(jl_codegen_lazy_resolver); \
.cfi_endproc; \
EXPORT(name##_lazy); \

JL_CODEGEN_EXPORTED_FUNCS(XX)
#undef XX

// Calls `jl_codegen_lazy_resolve(pointer)` (cli/loader_lib.c), which loads the
// library and returns the function to call, then jumps there with the
// arguments of the original call: the integer argument registers, %rax (the
// number of vector registers a variadic call uses), %r10 and %xmm0-7. None of
// these functions takes wider vector arguments.
DEBUGINFO(jl_codegen_lazy_resolver)
HIDDEN(jl_codegen_lazy_resolver)
.global CNAME(jl_codegen_lazy_resolver)
CNAME(jl_codegen_lazy_resolver):
.cfi_startproc
    push %rbp
    .cfi_def_cfa_offset 16
    .cfi_offset %rbp, -16
    mov %rsp,%rbp
    .cfi_def_cfa_register %rbp
    sub $192,%rsp
    mov %rdi,0(%rsp)
    mov %rsi,8(%rsp)
    mov %rdx,16(%rsp)
    mov %rcx,24(%rsp)
    mov %r8,32(%rsp)
    mov %r9,40(%rsp)
    mov %rax,48(%rsp)
    mov %r10,56(%rsp)
    movaps %xmm0,64(%rsp)
    movaps %xmm1,80(%rsp)
    movaps %xmm2,96(%rsp)
    movaps %xmm3,112(%rsp)
    movaps %xmm4,128(%rsp)
    movaps %xmm5,144(%rsp)
    movaps %xmm6,160(%rsp)
    movaps %xmm7,176(%rsp)
    mov %r11,%rdi
    call CNAME(jl_codegen_lazy_resolve)
    mov %rax,%r11
    mov 0(%rsp),%rdi
    mov 8(%rsp),%rsi
    mov 16(%rsp),%rdx
    mov 24(%rsp),%rcx
    mov 32(%rsp),%r8
    mov 40(%rsp),%r9
    mov 48(%rsp),%rax
    mov 56(%rsp),%r10
    movaps 64(%rsp),%xmm0
    movaps 80(%rsp),%xmm1
    movaps 96(%rsp),%xmm2
    movaps 112(%rsp),%xmm3
    movaps 128(%rsp),%xmm4
    movaps 144(%rsp),%xmm5
    movaps 160(%rsp),%xmm6
    movaps 176(%rsp),%xmm7
    leave
    .cfi_def_cfa %rsp, 8
    .cfi_restore %rbp
    jmpq *%r11
    ud2
.cfi_endproc
EXPORT(jl_codegen_lazy_resolver)
#endif
