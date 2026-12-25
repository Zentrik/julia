#!/bin/bash
# usage: runprof.sh TAG JULIA NFUN [HZ] [julia flags...]
# Records two jlprof profiles of small.jl with the given build: object cache off, and warm.
# Run under /opt/jl/bin/excl.
set -e
W=/tmp/claude-0/s/846713419066/scratchpad/proto/jitfixed
TAG=$1; JL=$2; N=$3; HZ=${4:-1999}; shift 4 || true
export JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot:
export NFUN=$N
P=$W/prof
rm -rf $P/$TAG.off $P/$TAG.warm $W/oc/$TAG
mkdir -p $W/oc/$TAG
# cache off
MARKS=$P/$TAG.off.marks JULIA_OBJCACHE=0 /opt/jl/jlprof/build/jlprof -F $HZ -o $P/$TAG.off -- $JL --startup-file=no "$@" $W/small.jl > $P/$TAG.off.out 2> $P/$TAG.off.err
# fill the cache (not profiled), then the warm run
JULIA_OBJCACHE_PATH=$W/oc/$TAG $JL --startup-file=no "$@" $W/small.jl > $P/$TAG.cold.out 2>&1
MARKS=$P/$TAG.warm.marks JULIA_OBJCACHE_PATH=$W/oc/$TAG JULIA_OBJCACHE_LOG=$P/$TAG.warm.oclog /opt/jl/jlprof/build/jlprof -F $HZ -o $P/$TAG.warm -- $JL --startup-file=no "$@" $W/small.jl > $P/$TAG.warm.out 2> $P/$TAG.warm.err
tail -3 $P/$TAG.off.out $P/$TAG.warm.out
