#!/bin/bash
# ab2.sh OUTNAME ROUNDS : exploration with the experimental build. One abrun round holds the machine lock once
# and runs every command once (abrun rotates the order). Statistics: abstat.py raw/OUTNAME.jsonl
W=/tmp/claude-0/s/846713419066/scratchpad/proto/optnone
B=$W/bench
E='JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0'
BASE="$E /opt/jl/build/usr/bin/julia --startup-file=no"
VAR="$E /opt/jl/wt/optnone/usr/bin/julia --startup-file=no"
OFF="JL_XP_UNINF=0 JL_XP_THUNK_OPTNONE=0 JL_XP_EVALLOOP=0"
mkdir -p $W/raw
/opt/jl/bin/abrun -n ${2:-5} -w 1 -o $W/raw/$1.jsonl \
  thunk.base="$BASE $B/thunk_m.jl thunk_body.jl" \
  thunk.ctl="$OFF $VAR $B/thunk_m.jl thunk_body.jl" \
  thunk.uninf="JL_XP_THUNK_OPTNONE=0 JL_XP_EVALLOOP=0 $VAR $B/thunk_m.jl thunk_body.jl" \
  thunk.optnone="$VAR $B/thunk_m.jl thunk_body.jl" \
  thunk.interp="JL_XP_THUNK_INTERP=1000 $VAR $B/thunk_m.jl thunk_body.jl" \
  thunk.baseO0="$BASE -O0 $B/thunk_m.jl thunk_body.jl" \
  thunk.baseO1="$BASE -O1 $B/thunk_m.jl thunk_body.jl" \
  thunk.basemin="$BASE --compile=min $B/thunk_m.jl thunk_body.jl" \
  thunk400.base="$BASE $B/thunk_m.jl thunk400_body.jl" \
  thunk400.optnone="$VAR $B/thunk_m.jl thunk400_body.jl" \
  thunk400.interp="JL_XP_THUNK_INTERP=1000 $VAR $B/thunk_m.jl thunk400_body.jl" \
  macro.base="$BASE $B/macro_m.jl" \
  macro.ctl="$OFF $VAR $B/macro_m.jl" \
  macro.optnone="JL_XP_UNINF=1 $VAR $B/macro_m.jl" \
  macro.lvl0="JL_XP_UNINF=2 $VAR $B/macro_m.jl" \
  macro.both="JL_XP_UNINF=3 $VAR $B/macro_m.jl" \
  macro.baseO0="$BASE -O0 $B/macro_m.jl" \
  macro.basemin="$BASE --compile=min $B/macro_m.jl" \
  toploop.base="$BASE $B/toploop_m.jl 60" \
  toploop.ctl="$OFF $VAR $B/toploop_m.jl 60" \
  toploop.callee="JL_XP_EVALLOOP=1 $VAR $B/toploop_m.jl 60" \
  toploop.lworld="JL_XP_EVALLOOP=2 $VAR $B/toploop_m.jl 60" \
  toploop.uninfonly="JL_XP_EVALLOOP=0 $VAR $B/toploop_m.jl 60" \
  toploop.basemin="$BASE --compile=min $B/toploop_m.jl 60" \
  toploop2.base="$BASE $B/toploop2_m.jl 40" \
  toploop2.ctl="$OFF $VAR $B/toploop2_m.jl 40" \
  toploop2.callee="JL_XP_EVALLOOP=1 $VAR $B/toploop2_m.jl 40" \
  toploop2.lworld="JL_XP_EVALLOOP=2 $VAR $B/toploop2_m.jl 40" \
  toploop2.uninfonly="JL_XP_EVALLOOP=0 $VAR $B/toploop2_m.jl 40" \
  toploop2.basemin="$BASE --compile=min $B/toploop2_m.jl 40" \
  hotloop4.base="$BASE $B/hotloop4_m.jl" \
  hotloop4.ctl="$OFF $VAR $B/hotloop4_m.jl" \
  hotloop4.new="$VAR $B/hotloop4_m.jl" \
  hotloop4.lworld="JL_XP_EVALLOOP=2 $VAR $B/hotloop4_m.jl" \
  kernels.base="$BASE $B/kernels.jl 0.25" \
  kernels.new="$VAR $B/kernels.jl 0.25" \
  kernels.allopt="JL_XP_THUNK_OPTNONE=1 $VAR $B/kernels.jl 0.25" \
  kernels.baseO0="$BASE -O0 $B/kernels.jl 0.25" \
  kernelsi.allinterp="JL_XP_THUNK_INTERP=1 $VAR $B/kernels.jl 0.005" \
  kernelsi.basemin="$BASE --compile=min $B/kernels.jl 0.005"
