#!/bin/bash
# One hold of the machine lock: rebuild the variant from the worktree sources, then the mechanism checks.
W=/tmp/claude-0/s/846713419066/scratchpad/proto/macrointerp
V=/opt/jl/wt/macrointerp
E='JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0'
echo "build start $(date -u +%FT%T)"
for f in gf.c interpreter.c julia_internal.h; do cp /opt/jl/wt/src-macrointerp/src/$f $V/src/$f; done
make -C $V/src -j4 2>&1 | grep -v "^\s*\(CC\|CXX\|LINK\|JULIA\|PERL\|GEN\)" | tail -25
make -C $V/cli -j4 2>&1 | tail -3
echo "build end $(date -u +%FT%T)"
J=$V/usr/bin/julia
$J --startup-file=no -e 'println(VERSION, " ", Base.GIT_VERSION_INFO.commit_short, " ", 1+1)' || exit 1
rm -f $W/out/stats_check.txt
for m in 0 1 2 3; do
  echo "==== check_mech JULIA_MACRO_INTERP=$m"
  env $E JULIA_MACRO_INTERP=$m JULIA_MACRO_INTERP_STATS=$W/out/stats_check.txt $J --startup-file=no $W/check_mech.jl 2>&1
done
echo "==== check_mech default, --compile=min"; env $E $J --startup-file=no --compile=min $W/check_mech.jl 2>&1
echo "==== check_mech base, --compile=min"; env $E /opt/jl/build/usr/bin/julia --startup-file=no --compile=min $W/check_mech.jl 2>&1
echo "==== check_mech default, --track-allocation=user"; (cd $W/cov && env $E $J --startup-file=no --track-allocation=user $W/check_mech.jl 2>&1; rm -f $W/*.mem $W/cov/*.mem)
echo "==== check_mech default, -t4"; env $E $J --startup-file=no -t4 $W/check_mech.jl 2>&1 | tail -12
echo "==== bt.jl default"; env $E $J --startup-file=no $W/bt.jl 2>&1 | head -12
echo "==== stats file"; cat $W/out/stats_check.txt
echo "==== g1 2000 by mode"
for m in 0 1 2 3; do echo "-- mode $m"; env $E JULIA_MACRO_INTERP=$m $J --startup-file=no $W/g1_bigloop.jl 2000 2>&1 | grep "walk_\|tight_" | tr '\n' ' '; echo; done
echo "==== permacro stats (default mode)"; rm -f $W/out/stats_permacro.txt
env $E JULIA_MACRO_INTERP_STATS=$W/out/stats_permacro.txt $J --startup-file=no $W/permacro.jl > /dev/null 2>&1; cat $W/out/stats_permacro.txt
echo "all done $(date -u +%FT%T)"
