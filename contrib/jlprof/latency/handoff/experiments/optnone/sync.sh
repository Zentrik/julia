#!/bin/bash
# sync.sh xp|final : copy the changed sources from the worktree into the variant and rebuild src/ and cli/.
# xp: with the experiment knobs compiled in (JL_OPTNONE_EXPERIMENT); final: exactly the worktree sources.
set -e
S=/opt/jl/wt/src-optnone; D=/opt/jl/wt/optnone
for f in src/toplevel.c src/gf.c src/codegen.cpp src/jitlayers.cpp src/passes.h; do
  cp $S/$f $D/$f
  if [ "$1" = xp ]; then sed -i '1a #define JL_OPTNONE_EXPERIMENT 1' $D/$f; fi
done
make -C $D/src -j4 2>&1 | tail -8
make -C $D/cli -j4 2>&1 | tail -3
$D/usr/bin/julia --startup-file=no -e 'println(VERSION, " ", Base.GIT_VERSION_INFO.commit_short); println(1+1)'
