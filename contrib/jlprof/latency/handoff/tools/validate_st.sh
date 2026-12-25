#!/bin/bash
# Measurements, static analysis and tests for the stack-trace lookup change, in chunks that each take the machine lock.
X=/opt/jl/bin/excl
echo "=== $(date +%T) stbench"; $X /opt/jl/probe/stbench.sh base st
echo "=== $(date +%T) analyze"
$X bash -c 'cd /opt/jl/wt/mb/src && cp -p debuginfo.cpp /tmp/debuginfo.cpp.mb && cp /opt/jl/wt/st/src/debuginfo.cpp debuginfo.cpp && make analyze-debuginfo -j4 > /opt/jl/logs/st_analyze.log 2>&1; rc=$?; cp -p /tmp/debuginfo.cpp.mb debuginfo.cpp; echo "rc=$rc"'; tail -8 /opt/jl/logs/st_analyze.log
cd /opt/jl/wt/st
for t in "stacktraces backtrace errorshow exceptions client" Profile Test REPL; do
  n=$(echo $t | tr ' ' '_')
  echo "=== $(date +%T) test $t"; JULIA_TEST_FAILFAST=1 $X ./usr/bin/julia --startup-file=no test/runtests.jl $t > /opt/jl/logs/st_test_$n.log 2>&1; echo "rc=$?"; tail -7 /opt/jl/logs/st_test_$n.log
done
echo "=== $(date +%T) A/B"
cd /home/user/julia/contrib/jlprof/latency
python3 bench.py run /opt/jl/results/ab_st.jsonl --variants base,st --filter '^(repl\.(error|methoderror|undefvar|eval)|ttfx\.base_error@(off|warm)|startup\.e0)$' --reps 7 --tag st
python3 report.py /opt/jl/results/ab_st.jsonl --ab base,st
echo "=== $(date +%T) done"
