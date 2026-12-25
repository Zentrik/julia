#!/bin/bash
# A/B measurements of the variant "initcosts" against "mb". NOT under excl: bench.py and abrun take the lock themselves.
W=/tmp/claude-0/s/846713419066/scratchpad/proto/initcosts
TAG=${1:-r1}
cd /home/user/julia/contrib/jlprof/latency || exit 1
export LAT_VARIANTS=$W/variants.json
md5sum /opt/jl/wt/mb/usr/lib/libjulia-internal.so.1.15.0 /opt/jl/wt/mb/usr/lib/libjulia.so.1.15.0 /opt/jl/wt/initcosts/usr/lib/libjulia-internal.so.1.15.0 /opt/jl/wt/initcosts/usr/lib/libjulia.so.1.15.0 > $W/logs/md5_$TAG.txt
date > $W/logs/measure_$TAG.log
python3 bench.py run $W/ab_$TAG.jsonl --variants mb,initcosts --filter '^startup\.(e0|hello|version|E|script)$' --reps 40 --slice 150 > $W/logs/bench_ab_$TAG.log 2>&1
echo "bench ab done $(date)" >> $W/logs/measure_$TAG.log
E='JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0'
/opt/jl/bin/abrun -n 200 -w 3 -o $W/abrun_e0_$TAG.jsonl \
  "mb=env $E $W/tools/ru /opt/jl/wt/mb/usr/bin/julia --startup-file=no -e 0" \
  "initcosts=env $E $W/tools/ru /opt/jl/wt/initcosts/usr/bin/julia --startup-file=no -e 0" > $W/logs/abrun_e0_$TAG.log 2>&1
echo "abrun done $(date)" >> $W/logs/measure_$TAG.log
python3 bench.py run $W/guard_$TAG.jsonl --variants mb,initcosts --filter '^(startup\.e0\.t4|startup\.i|stdlib\.(LinearAlgebra|Pkg|Test|REPL))$' --reps 15 --slice 150 > $W/logs/bench_guard_$TAG.log 2>&1
echo "guards done $(date)" >> $W/logs/measure_$TAG.log
md5sum /opt/jl/wt/mb/usr/lib/libjulia-internal.so.1.15.0 /opt/jl/wt/mb/usr/lib/libjulia.so.1.15.0 /opt/jl/wt/initcosts/usr/lib/libjulia-internal.so.1.15.0 /opt/jl/wt/initcosts/usr/lib/libjulia.so.1.15.0 > $W/logs/md5_${TAG}_end.txt
echo "== measure done" >> $W/logs/measure_$TAG.log
