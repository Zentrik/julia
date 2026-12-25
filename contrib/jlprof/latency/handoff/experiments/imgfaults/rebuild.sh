#!/bin/bash
# rebuild.sh : copy staticdata.c from the worktree into the variant and rebuild the runtime libraries. Run under the lock.
set -e
D=/opt/jl/wt/imgfaults
cp /opt/jl/wt/src-imgfaults/src/staticdata.c $D/src/staticdata.c
make -C $D/src -j4 2>&1 | tail -4
make -C $D/cli -j4 2>&1 | tail -2
$D/usr/bin/julia --startup-file=no -e 'println(VERSION); println(1+1)'
