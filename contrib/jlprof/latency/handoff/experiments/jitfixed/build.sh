#!/bin/bash
# One hold of the machine lock: make the variant from the four patches, list every compile error, smoke test.
# usage: excl ./build.sh first|again
W=/tmp/claude-0/s/846713419066/scratchpad/proto/jitfixed; D=/opt/jl/wt/jitfixed; S=/opt/jl/wt/src-jitfixed
cd $W
if [ "$1" = first ]; then
  /opt/jl/bin/mkvariant jitfixed /opt/jl/patches/jitfixed-zstd.diff /opt/jl/patches/jitfixed-objcache-wake.diff \
     /opt/jl/patches/jitfixed-tls-intrinsic.diff /opt/jl/patches/jitfixed-shared-invoke.diff
else
  for f in debuginfo.cpp objcache.cpp objcache.h llvm-ptls.cpp codegen.cpp jitlayers.cpp jitlayers.h julia.h gf.c; do
    cmp -s $S/src/$f $D/src/$f || cp $S/src/$f $D/src/$f
  done
fi
echo "== make (all errors)"; date
make -C $D/src -j4 -k 2>&1 | grep -E "error|Error|warning: unused|undefined reference" -A4 | head -150
make -C $D/cli -j4 2>&1 | tail -3
date
J=$D/usr/bin/julia; E="JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0"
echo "== smoke"
for off in none all invoke tls,zstd,wake; do
  echo "-- off=$off"; env $E JULIA_JITFIXED_OFF=$off timeout 300 $J --startup-file=no -t 4 $W/smoke.jl 2>&1 | tail -8
done
echo "-- cache"; rm -rf $W/oc/smoke
for i in 1 2; do env JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE_PATH=$W/oc/smoke timeout 300 $J --startup-file=no -t 4 $W/smoke.jl 2>&1 | tail -4; done
echo "== small"
for off in none all invoke tls zstd; do
  echo "-- off=$off"; env $E JULIA_JITFIXED_OFF=$off NFUN=1000 timeout 300 $J --startup-file=no $W/small.jl 2>&1 | grep -E "per_fn|second|jit_bytes|rss|rror" 
done
date
