#!/bin/bash
# First measurement of F and B with a cold page cache on the unmodified base build.
W=/tmp/claude-0/s/846713419066/scratchpad/proto/loadjl
J="/opt/jl/build/usr/bin/julia --startup-file=no"
DROP="sync; echo 3 > /proc/sys/vm/drop_caches;"
run() { # env pkgs rounds
  local e=$1 p=$2 n=$3
  local pre=". $W/scripts/env.sh /opt/jl/pc/base $e;"
  /opt/jl/bin/excl bash -c "$pre $J $W/scripts/ftest.jl list '$p' $W/out/files_$e.txt"
  /opt/jl/bin/abrun -n $n -w 0 -o $W/out/cold_first_$e.jsonl \
    "plain=$pre $DROP $J $W/scripts/ftest.jl plain '$p' $W/out/files_$e.txt" \
    "ji=$pre $DROP $J $W/scripts/ftest.jl ji '$p' $W/out/files_$e.txt" \
    "jiso=$pre $DROP $J $W/scripts/ftest.jl jiso '$p' $W/out/files_$e.txt" \
    "hdr=$pre $DROP $J $W/scripts/ftest.jl hdr '$p' $W/out/files_$e.txt" \
    "walk=$pre $DROP $J $W/scripts/ftest.jl walk '$p' $W/out/files_$e.txt"
}
run makie "CairoMakie" 4
run ode "OrdinaryDiffEq" 4
run plots "Plots" 4
