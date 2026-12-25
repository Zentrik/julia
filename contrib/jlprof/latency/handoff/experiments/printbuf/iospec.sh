#!/bin/bash
# iospec.sh JULIA PC MODE: the earlier io_spec.jl (first-call cost of the same printing for one IO type), as "@@" lines
J=$1; PC=$2; MODE=$3
W=$(dirname $(readlink -f $0)); T=$(mktemp -d $W/tmp/XXXXXX)
export JULIA_DEPOT_PATH=$PC/none:/opt/jl/depot: JULIA_OBJCACHE=0
$J --startup-file=no /tmp/claude-0/s/846713419066/scratchpad/understand/ttfx_work/io_spec.jl $MODE $T/out 2> $T/err; rc=$?
sed -n -E 's/.*wall_ms=([0-9.]+) compile_ms=([0-9.]+).*/@@ wall_ms \1\n@@ compile_ms \2/p' $T/err
rm -rf $T; exit $rc
