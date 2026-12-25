#!/bin/bash
# After the first build: add the libstdc++ probe patch, rebuild cli, then time the changed functions in mb and
# in the variant with identical uprobes (ABAB). Run under the machine lock.
W=/tmp/claude-0/s/846713419066/scratchpad/proto/initcosts
D=/opt/jl/wt/initcosts
cd $D || exit 1
if ! grep -q gnu_hash_locate_symbol cli/loader_symbol_probe.c; then
  patch -p1 --forward --no-backup-if-mismatch < /opt/jl/patches/initcosts-libstdcxx-probe.diff
fi
make -C $D/cli -j4 2>&1 | tail -4
export JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0
$D/usr/bin/julia --startup-file=no -e 'println(VERSION, " ", Sys.CPU_NAME, " ", 1+1)' || exit 1
for r in 1 2; do
  for v in mb initcosts; do
    echo "== fix-set round $r variant $v"
    UPT_SET=fix python3 $W/tools/uprobe_times.py /opt/jl/wt/$v/usr 200 -e 0
  done
done
for v in mb initcosts; do
  echo "== top-set variant $v"
  UPT_SET=top python3 $W/tools/uprobe_times.py /opt/jl/wt/$v/usr 200 -e 0
done
# second step: the table patch (initcosts-sysimg-tables.diff, on top of clone-order), then the same probes again
cp /opt/jl/wt/src-initcosts/src/processor.cpp $D/src/processor.cpp
make -C $D/src -j4 2>&1 | tail -6
make -C $D/cli -j4 2>&1 | tail -2
$D/usr/bin/julia --startup-file=no -e 'println(VERSION, " ", Sys.CPU_NAME, " ", 1+1)' || exit 1
echo "== WITH sysimg-tables"
for r in 3 4; do
  for v in mb initcosts; do
    echo "== fix-set round $r variant $v (with sysimg-tables)"
    UPT_SET=fix python3 $W/tools/uprobe_times.py /opt/jl/wt/$v/usr 200 -e 0
  done
done
echo "== post_build done"
