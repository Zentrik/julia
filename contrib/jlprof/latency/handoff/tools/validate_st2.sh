#!/bin/bash
# Final checks of the stack-trace change on the rebuilt variant: rebuild, static analysis, microbenchmark, tests of the touched area.
X=/opt/jl/bin/excl
echo "=== $(date +%T) rebuild st"
$X bash -c 'cd /opt/jl/wt/st && cmp -s src/debuginfo.cpp /opt/jl/wt/src-symlazy/src/debuginfo.cpp || cp /opt/jl/wt/src-symlazy/src/debuginfo.cpp src/debuginfo.cpp; make -C src -j4 > /opt/jl/logs/st_rebuild2.log 2>&1 && make -C cli -j4 >> /opt/jl/logs/st_rebuild2.log 2>&1; echo "rc=$?"'
echo "=== $(date +%T) analyze"
$X bash -c 'cd /opt/jl/wt/mb/src && cp -p debuginfo.cpp /tmp/debuginfo.cpp.mb && cp /opt/jl/wt/st/src/debuginfo.cpp debuginfo.cpp && make analyze-debuginfo -j4 > /opt/jl/logs/st_analyze2.log 2>&1; rc=$?; cp -p /tmp/debuginfo.cpp.mb debuginfo.cpp; echo "rc=$rc"'; tail -4 /opt/jl/logs/st_analyze2.log
echo "=== $(date +%T) stbench"; $X /opt/jl/probe/stbench.sh base st
cd /opt/jl/wt/st
echo "=== $(date +%T) test stacktraces backtrace"; JULIA_TEST_FAILFAST=1 $X ./usr/bin/julia --startup-file=no test/runtests.jl stacktraces backtrace > /opt/jl/logs/st_test2.log 2>&1; echo "rc=$?"; tail -6 /opt/jl/logs/st_test2.log
echo "=== $(date +%T) done"
