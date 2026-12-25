#!/bin/bash
W=/tmp/claude-0/s/846713419066/scratchpad/proto/imgfaults
date +"start %T"
$W/screen_sys.sh 40 > $W/raw/screen_sys.txt 2>&1
$W/screen_pkg.sh plots 'using Plots' 9 > $W/raw/screen_plots.txt 2>&1
$W/screen_pkg.sh data 'using DataFrames, CSV' 9 > $W/raw/screen_data.txt 2>&1
date +"end %T"
