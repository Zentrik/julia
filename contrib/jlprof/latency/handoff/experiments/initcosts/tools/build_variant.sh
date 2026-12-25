#!/bin/bash
# Build the variant "initcosts" (run under the machine lock).
set -x
D=/opt/jl/wt/initcosts
date
/opt/jl/bin/mkvariant initcosts /opt/jl/patches/membarrier-early.diff /opt/jl/patches/initcosts-box-caches.diff /opt/jl/patches/initcosts-clone-order.diff /opt/jl/patches/initcosts-cpuid-once.diff /opt/jl/patches/initcosts-export-globals.diff
echo "mkvariant exit: $?"
date
# the cpufeatures dependency is not rebuilt by mkvariant: let the deps rule apply the patch and reinstall the library
make -C $D/deps -n install-cpufeatures 2>&1 | head -60
make -C $D/deps install-cpufeatures 2>&1 | tail -40
echo "deps exit: $?"
ls -la $D/usr/lib/libtarget_parsing.a $D/deps/scratch/cpufeatures-*/build/libtarget_parsing.a $D/deps/scratch/cpufeatures-*/*applied
make -C $D/src -j4 2>&1 | tail -8
make -C $D/cli -j4 2>&1 | tail -4
date
$D/usr/bin/julia --startup-file=no -e 'println(VERSION, " ", Base.GIT_VERSION_INFO.commit_short); println(1+1); println(Sys.CPU_NAME)'
echo "julia exit: $?"
