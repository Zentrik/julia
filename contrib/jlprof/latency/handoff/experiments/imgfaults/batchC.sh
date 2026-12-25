#!/bin/bash
W=/tmp/claude-0/s/846713419066/scratchpad/proto/imgfaults
date +"start %T"
$W/rebuild.sh > $W/rebuild2.log 2>&1 || { echo "rebuild failed"; exit 1; }
tail -2 $W/rebuild2.log
$W/screen_sys.sh 120 s2 > $W/raw/s2_sys.txt 2>&1
$W/screen_pkg.sh plots 'using Plots' 20 "0 1 3 7 8 9 10 11" s2 > $W/raw/s2_plots.txt 2>&1
$W/screen_pkg.sh data 'using DataFrames, CSV' 20 "0 1 3 7 8 9 10 11" s2 > $W/raw/s2_data.txt 2>&1
date +"mid %T"
$W/screen_pkg.sh ode 'using OrdinaryDiffEq' 10 "0 1 3 7 8 9 10 11" s2 > $W/raw/s2_ode.txt 2>&1
$W/screen_pkg.sh makie 'using CairoMakie' 10 "0 1 3 7 8 9 10 11" s2 > $W/raw/s2_makie.txt 2>&1
date +"end %T"
