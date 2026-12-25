#!/bin/bash
# start the measurements once the post-build step has finished and the variant works
W=/tmp/claude-0/s/846713419066/scratchpad/proto/initcosts
while ! grep -q "== post_build done" $W/logs/post_build.log 2>/dev/null; do
  pgrep -f "tools/post_build.sh" > /dev/null || { sleep 3; grep -q "== post_build done" $W/logs/post_build.log || { echo "post_build died" > $W/logs/measure_r1.log; exit 1; }; }
  sleep 5
done
export JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0
[ "$(/opt/jl/wt/initcosts/usr/bin/julia --startup-file=no -e 'print(1+1)')" = 2 ] || { echo "variant broken" > $W/logs/measure_r1.log; exit 1; }
exec $W/tools/measure.sh r1
