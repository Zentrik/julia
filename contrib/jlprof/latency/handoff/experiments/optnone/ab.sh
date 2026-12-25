#!/bin/bash
# ab.sh EXPERIMENT [ROUNDS] : interleaved runs with /opt/jl/bin/abrun (it takes the machine lock per run).
W=/tmp/claude-0/s/846713419066/scratchpad/proto/optnone
B=$W/bench
E='JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0'
BASE="$E /opt/jl/build/usr/bin/julia --startup-file=no"
VAR="$E /opt/jl/wt/optnone/usr/bin/julia --startup-file=no"
OFF="JL_XP_UNINF=0 JL_XP_THUNK_OPTNONE=0 JL_XP_EVALLOOP=0"
x=$1; n=${2:-5}
mkdir -p $W/raw
out="-o $W/raw/$x.jsonl"
case $x in
thunk|thunk400)
  f=${x}_body.jl
  /opt/jl/bin/abrun -n $n $out base="$BASE $B/thunk_m.jl $f" ctl="$OFF $VAR $B/thunk_m.jl $f" \
     uninf="JL_XP_THUNK_OPTNONE=0 JL_XP_EVALLOOP=0 $VAR $B/thunk_m.jl $f" \
     optnone="$VAR $B/thunk_m.jl $f" interp="JL_XP_THUNK_INTERP=1000 $VAR $B/thunk_m.jl $f" \
     baseO0="$BASE -O0 $B/thunk_m.jl $f" basemin="$BASE --compile=min $B/thunk_m.jl $f" ;;
macro)
  /opt/jl/bin/abrun -n $n $out base="$BASE $B/macro_m.jl" ctl="$OFF $VAR $B/macro_m.jl" \
     optnone="JL_XP_UNINF=1 $VAR $B/macro_m.jl" lvl0="JL_XP_UNINF=2 $VAR $B/macro_m.jl" both="JL_XP_UNINF=3 $VAR $B/macro_m.jl" \
     baseO0="$BASE -O0 $B/macro_m.jl" basemin="$BASE --compile=min $B/macro_m.jl" ;;
toploop)
  /opt/jl/bin/abrun -n $n $out base="$BASE $B/toploop_m.jl 60" ctl="$OFF $VAR $B/toploop_m.jl 60" \
     callee="JL_XP_EVALLOOP=1 $VAR $B/toploop_m.jl 60" lworld="JL_XP_EVALLOOP=2 $VAR $B/toploop_m.jl 60" \
     basemin="$BASE --compile=min $B/toploop_m.jl 60" ;;
toploop2)
  /opt/jl/bin/abrun -n $n $out base="$BASE $B/toploop2_m.jl 40" ctl="$OFF $VAR $B/toploop2_m.jl 40" \
     callee="JL_XP_EVALLOOP=1 $VAR $B/toploop2_m.jl 40" lworld="JL_XP_EVALLOOP=2 $VAR $B/toploop2_m.jl 40" \
     basemin="$BASE --compile=min $B/toploop2_m.jl 40" ;;
hotloop4)
  /opt/jl/bin/abrun -n $n $out base="$BASE $B/hotloop4_m.jl" ctl="$OFF $VAR $B/hotloop4_m.jl" new="$VAR $B/hotloop4_m.jl" \
     lworld="JL_XP_EVALLOOP=2 $VAR $B/hotloop4_m.jl" ;;
kernels)
  /opt/jl/bin/abrun -n $n $out base="$BASE $B/kernels.jl 0.25" new="$VAR $B/kernels.jl 0.25" \
     allopt="JL_XP_THUNK_OPTNONE=1 $VAR $B/kernels.jl 0.25" baseO0="$BASE -O0 $B/kernels.jl 0.25" ;;
kernels_interp)
  /opt/jl/bin/abrun -n $n $out allinterp="JL_XP_THUNK_INTERP=1 $VAR $B/kernels.jl 0.005" basemin="$BASE --compile=min $B/kernels.jl 0.005" ;;
*) echo "unknown experiment $x"; exit 1 ;;
esac
