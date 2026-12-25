#!/bin/bash
# Smoke tests of loading libjulia-codegen on first use. Usage: smoke.sh [JULIA]
J=${1:-/opt/jl/wt/lazycodegen/usr/bin/julia}
export JULIA_OBJCACHE=0 JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot:
run() { echo "--- $*"; "$@" 2>&1 | cut -c1-240 | head -${LINES_MAX:-25}; echo "rc=${PIPESTATUS[0]}"; }
export JULIA_DEBUG_CODEGEN_LOAD=1
run $J --startup-file=no -e 0
run $J --startup-file=no -e 'println(1)'
run $J --startup-file=no -e 'println("hello")'
run $J --startup-file=no -E '1+1'
run $J --startup-file=no -e 'f(x)=x+1; println(f(2))'
run $J --startup-file=no -e 'error("boom")'
run $J --startup-file=no -e 'using Dates; println(Date(2024,1,2) + Day(1))'
run $J --startup-file=no -e 'println(Base.jit_total_bytes()); f(x)=x+1; f(1); println(Base.jit_total_bytes() > 0)'
run $J --startup-file=no -e 'println(length(stacktrace()) > 0); println(Base.jit_total_bytes())'
unset JULIA_DEBUG_CODEGEN_LOAD
run $J --startup-file=no -e 'unsafe_load(Ptr{Int}(8))'
run $J --startup-file=no -e 'f(x)=x+1; f(1); unsafe_load(Ptr{Int}(8))'
echo "=== eager"; export JULIA_LOAD_CODEGEN_LIB=1 JULIA_DEBUG_CODEGEN_LOAD=1
run $J --startup-file=no -e 'f(x)=x+1; println(f(2)); println(ccall(:jl_loader_codegen_load_mode, Cint, ()))'
echo "=== never"; export JULIA_LOAD_CODEGEN_LIB=0
run $J --startup-file=no -e 'f(x)=x+1; println(f(2)); println(ccall(:jl_loader_codegen_load_mode, Cint, ()))'
run $J --startup-file=no -e 'unsafe_load(Ptr{Int}(8))'
