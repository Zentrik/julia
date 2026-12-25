#!/bin/bash
# collect.sh TAG "ENV..." : per-thunk data (JL_XP_LOG) of the experimental build over Base test files and the harness scripts.
# Run under /opt/jl/bin/excl.
W=/tmp/claude-0/s/846713419066/scratchpad/proto/optnone
L=/home/user/julia/contrib/jlprof
tag=$1; shift
E="JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0"
J="/opt/jl/wt/optnone/usr/bin/julia --startup-file=no"
for t in ranges sorting numbers; do
  rm -f $W/logs/${tag}_test_$t.log
  /usr/bin/time -f "$tag test_$t wall %e s" env $E "$@" JL_XP_LOG=$W/logs/${tag}_test_$t.log $J $L/workloads/base_tests.jl $t > /dev/null 2>> $W/logs/${tag}_times.txt
done
for w in base_test base_meta base_script base_structs; do
  rm -f $W/logs/${tag}_$w.log
  /usr/bin/time -f "$tag $w wall %e s" env $E "$@" JL_XP_LOG=$W/logs/${tag}_$w.log $J $L/latency/workloads/$w.jl > /dev/null 2>> $W/logs/${tag}_times.txt
done
