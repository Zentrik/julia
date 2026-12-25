#!/bin/bash
# jlprof recording of N starts of a variant. usage: prof_mb.sh VARIANT_JULIA OUTDIR N HZ FAULT_PERIOD [julia args...]
J=$1; OUT=$2; N=$3; HZ=$4; FP=$5; shift 5
export JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0
rm -rf $OUT
# warm the page cache first (not recorded)
for i in 1 2 3; do $J --startup-file=no "$@"; done
exec /opt/jl/jlprof/build/jlprof -F $HZ -p $FP -o $OUT -- sh -c 'J=$1; N=$2; shift 2; for i in $(seq $N); do $J --startup-file=no "$@"; done' loop $J $N "$@"
