#!/bin/bash
# stress.sh : test sets with the experimental build and more code compiled as `optnone` than the patch asks for.
# Run as: /opt/jl/bin/excl stress.sh     (one hold of the machine lock, bounded by timeouts)
W=/tmp/claude-0/s/846713419066/scratchpad/proto/optnone
T0=$(date +%s); el() { echo $(( $(date +%s) - T0 )); }
cd /opt/jl/wt/optnone
export JULIA_OBJCACHE=0
# 1. every compiled top-level thunk is optnone (threshold 1 statement), uninferred code is optnone, `@eval` loops are
#    interpreted; the IR verifier runs on every module before and after the pipeline
JL_XP_THUNK_OPTNONE=1 JL_XP_VERIFY=1 timeout 660 ./usr/bin/julia --startup-file=no test/runtests.jl core syntax llvmcall ccall atomics threads Test > $W/out/stress_thunks.txt 2>&1
echo "thunks-optnone tests: exit $? at $(el) s" > $W/out/stress.log
# 2. every function is optnone (all optional passes skipped everywhere)
if [ $(el) -lt 700 ]; then
  JL_XP_ALL=1 JL_XP_VERIFY=1 timeout $(( 860 - $(el) )) ./usr/bin/julia --startup-file=no test/runtests.jl atomics llvmcall ccall > $W/out/stress_all.txt 2>&1
  echo "all-optnone tests: exit $? at $(el) s" >> $W/out/stress.log
fi
