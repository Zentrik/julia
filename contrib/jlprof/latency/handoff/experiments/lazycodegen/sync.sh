#!/bin/bash
# Bring /opt/jl/wt/lazycodegen (base build + membarrier-early.diff + this patch) up to date with the worktree.
set -e
W=/tmp/claude-0/s/846713419066/scratchpad/proto/lazycodegen
S=/opt/jl/wt/src-lazycodegen; D=/opt/jl/wt/lazycodegen
for f in cli/arch/x86_64/trampolines.S cli/jl_exports.h cli/loader_lib.c src/arch/test/trampolines.c src/codegen-stubs.c \
         src/jl_exported_funcs.inc src/signal-handling.c src/stackwalk.c; do
  cmp -s $S/$f $D/$f || { cp $S/$f $D/$f; echo "updated $f"; }
done
# files that membarrier-early.diff changes too: apply it to a copy of the worktree's files
T=$(mktemp -d -p $W synctmp.XXXXXX); mkdir -p $T/src
cp $S/src/init.c $S/src/julia_internal.h $S/src/signals-unix.c $T/src/
(cd $T && patch -s -p1 --forward --no-backup-if-mismatch < /opt/jl/patches/membarrier-early.diff)
for f in src/init.c src/julia_internal.h src/signals-unix.c; do
  cmp -s $T/$f $D/$f || { cp $T/$f $D/$f; echo "updated $f"; }
done
rm -r $T
git -C $S diff > /opt/jl/patches/lazycodegen.diff
