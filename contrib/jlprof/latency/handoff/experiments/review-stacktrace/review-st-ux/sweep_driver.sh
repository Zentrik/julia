#!/bin/bash
# Runs under the machine lock: full native-address sweep in both builds, and the -g0 / default package-image experiment.
D=/tmp/claude-0/s/846713419066/scratchpad/review-st-ux
export JULIA_OBJCACHE=0
cd $D
echo "=== $(date +%T) sweep st"
/opt/jl/wt/st/usr/bin/julia --startup-file=no scen/sweep.jl 1 0 out/sweep_full.st.tsv > out/sweep_full.st.log 2>&1; echo "rc=$?"
echo "=== $(date +%T) sweep base"
/opt/jl/build/usr/bin/julia --startup-file=no scen/sweep.jl 1 0 out/sweep_full.base.tsv > out/sweep_full.base.log 2>&1; echo "rc=$?"
for v in base st; do
  if [ $v = base ]; then J=/opt/jl/build/usr/bin/julia; else J=/opt/jl/wt/st/usr/bin/julia; fi
  for g in g0 g1 gdef; do
    case $g in g0) F=-g0;; g1) F=-g1;; gdef) F=;; esac
    echo "=== $(date +%T) pkgimg $v $g"
    JULIA_DEPOT_PATH="$D/depot_$v:" JULIA_LOAD_PATH="$D/pkgs:@stdlib" $J --startup-file=no $F scen/pkgimg.jl > out/pkgimg_$g.$v.raw 2>&1; echo "rc=$?"
  done
done
echo "=== $(date +%T) done"
