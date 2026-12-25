#!/bin/bash
# run_classify.sh TREE TRACEROOT PCROOT OUTDIR ENV... : owner of method and types for every traced signature (env mode).
TREE=$1; TR=$2; PC=$3; OUT=$4; shift 4
W=$(dirname "$0"); mkdir -p "$OUT"
for E in "$@"; do
  env -u JULIA_LOAD_PATH -u JULIA_NUM_THREADS -u JULIA_OBJCACHE \
    JULIA_BINDIR=$TREE/bin JULIA_DEPOT_PATH=$PC/$E:/opt/jl/depot: JULIA_PROJECT=/opt/jl/envs/$E \
    JULIA_PKG_OFFLINE=true JULIA_PKG_PRECOMPILE_AUTO=0 JULIA_CONDAPKG_BACKEND=Null GKSwstype=100 \
    JULIA_OBJCACHE_PATH=$OUT/objcache \
    $TREE/bin/julia --startup-file=no $W/classify.jl env $OUT/$E.jsonl $TR/$E/*.trace > $OUT/$E.log 2>&1
  echo "rc=$? $E $(tail -1 $OUT/$E.log)"
done
