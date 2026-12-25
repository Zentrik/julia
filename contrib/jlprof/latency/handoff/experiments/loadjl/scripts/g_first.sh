#!/bin/bash
# First measurement of candidate G on the unmodified base build (no new build needed).
W=/tmp/claude-0/s/846713419066/scratchpad/proto/loadjl
J="/opt/jl/build/usr/bin/julia --startup-file=no"
run() { # env pkgs rounds
  local e=$1 p=$2 n=$3
  local pre=". $W/scripts/env.sh /opt/jl/pc/base $e;"
  /opt/jl/bin/abrun -n $n -w 1 -o $W/out/g_first_$e.jsonl \
    "plain=$pre $J $W/scripts/gtest.jl plain '$p'" \
    "nogc=$pre $J $W/scripts/gtest.jl nogc '$p'" \
    "nogc1=$pre $J $W/scripts/gtest.jl nogc1 '$p'" \
    "ti=$pre TI_OUT=$W/out/ti_$e.txt $J $W/scripts/gtest.jl ti '$p'"
}
run plots "Plots" 7
run makie "CairoMakie" 5
run ode "OrdinaryDiffEq" 5
run data "DataFrames, CSV" 5
