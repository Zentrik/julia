#!/bin/bash
# Build the REPL image of the worktree with the stock base build into a private depot, then
# (1) say which traced signatures have native code now, (2) trace the repl.* benchmarks with it.
# usage: devloop.sh TAG   (run under the machine lock)
set -u
W=/tmp/claude-0/s/846713419066/scratchpad/proto/replgaps
TAG=$1
SRC=/opt/jl/wt/src-replgaps/stdlib/REPL
DEPOT=$W/tmp/devdepot_$TAG
J=/opt/jl/build/usr/bin/julia
rm -rf $DEPOT; mkdir -p $DEPOT
export JULIA_OBJCACHE=0
echo "== precompile $(date +%T)"
( time env JULIA_LOAD_PATH="$SRC:@stdlib" JULIA_DEPOT_PATH="$DEPOT:/opt/jl/depot:" timeout 900 $J --startup-file=no -e 'using REPL; println("REPL from ", pathof(REPL))' ) 2>&1 | tail -25
ls -la $DEPOT/compiled/v1.15/REPL/ 2>&1
echo "== status $(date +%T)"
env DEVREPL=1 JULIA_LOAD_PATH="$SRC:@stdlib" JULIA_DEPOT_PATH="$DEPOT:/opt/jl/depot:" timeout 120 $J --startup-file=no $W/hascode.jl $W/all_sigs.txt > $W/status_$TAG.txt 2>&1
cut -c1-12 $W/status_$TAG.txt | sort | uniq -c | sort -rn | head -20
echo "== trace $(date +%T)"
python3 $W/repltrace.py $W/trace/dev_$TAG $J /opt/jl/pc/base --objcache off --devrepl "$SRC:$DEPOT" "${@:2}" 2>&1
echo "== done $(date +%T)"
