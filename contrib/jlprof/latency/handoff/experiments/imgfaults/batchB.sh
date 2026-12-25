#!/bin/bash
W=/tmp/claude-0/s/846713419066/scratchpad/proto/imgfaults
date +"start %T"
$W/screen_pkg.sh ode 'using OrdinaryDiffEq' 6 > $W/raw/screen_ode.txt 2>&1
$W/screen_pkg.sh makie 'using CairoMakie' 6 > $W/raw/screen_makie.txt 2>&1
date +"end %T"
