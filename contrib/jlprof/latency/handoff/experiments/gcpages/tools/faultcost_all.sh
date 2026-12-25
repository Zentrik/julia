#!/bin/sh
# all first-touch variants, in the three THP modes; run under the machine lock
D=/tmp/claude-0/s/846713419066/scratchpad/proto/gcpages/tools
for mode in native advised off; do
  echo "== mode $mode"
  for fill in 0 1; do
    $D/thpmode $mode $D/faultcost touch 0 $fill | head -1
    $D/thpmode $mode $D/faultcost nohuge 0 $fill | head -1
    for n in 2 8 32 128 512; do $D/thpmode $mode $D/faultcost populate $n $fill | head -1; done
    $D/thpmode $mode $D/faultcost nohuge+populate 32 $fill | head -1
    $D/thpmode $mode $D/faultcost huge 0 $fill | head -1
    $D/thpmode $mode $D/faultcost huge+populate 128 $fill | head -1
  done
done
