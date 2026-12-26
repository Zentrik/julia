; This file is a part of Julia. License is MIT: https://julialang.org/license

; RUN: opt --load-pass-plugin=libjulia-codegen%{shlibext} -passes='LowerPTLSPass<no-imaging>' -S %s | FileCheck %s --check-prefixes=CHECK,JIT
; RUN: opt --load-pass-plugin=libjulia-codegen%{shlibext} -passes='LowerPTLSPass<imaging>' -S %s | FileCheck %s --check-prefixes=CHECK,AOT

; JIT and AOT code is lowered the same way, except that an image defines its own slots
; while JIT code links to the runtime's.

target triple = "x86_64-unknown-linux-gnu"

; JIT: @jl_pgcstack_func_slot = external global ptr
; JIT: @jl_pgcstack_key_slot = external global i64
; JIT: @jl_image_tls_offset = external global i64
; AOT: @jl_pgcstack_func_slot = external hidden global ptr
; AOT: @jl_pgcstack_key_slot = external hidden global i64
; AOT: @jl_image_tls_offset = external hidden global i64

declare ptr @julia.get_pgcstack()
declare i32 @setjmp(ptr) returns_twice

define ptr @getter() {
top:
; CHECK-LABEL: @getter
; CHECK: call ptr @llvm.thread.pointer.p0()
; CHECK: load ptr, ptr @jl_pgcstack_func_slot
  %pgcstack = call ptr @julia.get_pgcstack()
  ret ptr %pgcstack
}

; The offset must stay hidden from LLVM here (#17288)
define ptr @returns_twice(ptr %buf) {
top:
; CHECK-LABEL: @returns_twice
; CHECK: call ptr asm "movq %fs:0, $0;\0Aaddq $1, $0"
; CHECK: ret ptr
  %pgcstack = call ptr @julia.get_pgcstack()
  %r = call i32 @setjmp(ptr %buf) returns_twice
  ret ptr %pgcstack
}

; CHECK-NOT: julia.get_pgcstack
; CHECK-NOT: jl_get_pgcstack
