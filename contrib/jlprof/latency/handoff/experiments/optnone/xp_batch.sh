#!/bin/bash
# xp_batch.sh : the whole exploration in ONE hold of the machine lock. Run as: /opt/jl/bin/excl xp_batch.sh
# (abrun_held.py is /opt/jl/bin/abrun with a private lock file, because the caller already holds the machine lock.)
W=/tmp/claude-0/s/846713419066/scratchpad/proto/optnone
B=$W/bench
E='JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0'
BASE="$E /opt/jl/build/usr/bin/julia --startup-file=no"
VAR="$E /opt/jl/wt/optnone/usr/bin/julia --startup-file=no"
OFF="JL_XP_UNINF=0 JL_XP_THUNK_OPTNONE=0 JL_XP_EVALLOOP=0"
T0=$(date +%s); el() { echo $(( $(date +%s) - T0 )); }
LOG=$W/out/xp_batch.log; : > $LOG
mkdir -p $W/raw $W/out $W/logs
export ABRUN_PRIVATE_LOCK=$W/private.lock
rm -f $W/raw/xp3.jsonl
python3 $W/abrun_held.py -n 5 -w 0 -o $W/raw/xp3.jsonl \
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
  kernelsi.basemin="$BASE --compile=min $B/kernels.jl 0.005" > $W/out/xp3.txt 2>&1
echo "rounds done at $(el) s" >> $LOG

# single runs: the thunk's own times, stack frame, FastISel remarks
for mode in off optnone interp; do
  case $mode in off) X="$OFF" ;; optnone) X="" ;; interp) X="JL_XP_THUNK_INTERP=1000" ;; esac
  rm -f $W/logs/thunk_$mode.log
  env $E $X JL_XP_LOG=$W/logs/thunk_$mode.log /opt/jl/wt/optnone/usr/bin/julia --startup-file=no $B/thunk_m.jl thunk_body.jl > $W/logs/thunk_$mode.out 2>&1
done
env $E /opt/jl/build/usr/bin/julia --startup-file=no $B/thunk_frame.jl > $W/logs/frame_base.out 2>&1
env $E /opt/jl/wt/optnone/usr/bin/julia --startup-file=no $B/thunk_frame.jl > $W/logs/frame_optnone.out 2>&1
env $E JL_XP_THUNK_INTERP=1000 /opt/jl/wt/optnone/usr/bin/julia --startup-file=no $B/thunk_frame.jl > $W/logs/frame_interp.out 2>&1
env $E /opt/jl/build/usr/bin/julia -O0 --startup-file=no $B/thunk_frame.jl > $W/logs/frame_baseO0.out 2>&1
rm -f $W/logs/thunk_fastisel.log
env $E JULIA_LLVM_ARGS=-pass-remarks-missed=sdagisel JL_XP_LOG=$W/logs/thunk_fastisel.log /opt/jl/wt/optnone/usr/bin/julia --startup-file=no $B/thunk_m.jl thunk_body.jl > $W/logs/thunk_fastisel.out 2>&1
for u in 0 1 2 3; do
  rm -f $W/logs/macro_u$u.log
  env $E JL_XP_UNINF=$u JL_XP_LOG=$W/logs/macro_u$u.log /opt/jl/wt/optnone/usr/bin/julia --startup-file=no $B/macro_m.jl > $W/logs/macro_u$u.out 2>&1
done
for k in 0 1 2; do
  rm -f $W/logs/toploop_e$k.log $W/logs/toploop2_e$k.log
  env $E JL_XP_EVALLOOP=$k JL_XP_LOG=$W/logs/toploop_e$k.log /opt/jl/wt/optnone/usr/bin/julia --startup-file=no $B/toploop_m.jl 60 > $W/logs/toploop_e$k.out 2>&1
  env $E JL_XP_EVALLOOP=$k JL_XP_LOG=$W/logs/toploop2_e$k.log /opt/jl/wt/optnone/usr/bin/julia --startup-file=no $B/toploop2_m.jl 40 > $W/logs/toploop2_e$k.out 2>&1
done
echo "single runs done at $(el) s" >> $LOG

if [ $(el) -lt 480 ]; then $W/sweep.sh $W/out/sweep.txt 2 > $W/out/sweep.err 2>&1; echo "sweep done at $(el) s" >> $LOG; fi
if [ $(el) -lt 560 ]; then $W/collect.sh off $OFF > $W/out/collect_off.err 2>&1; echo "collect off done at $(el) s" >> $LOG; fi
if [ $(el) -lt 640 ]; then $W/collect.sh allopt JL_XP_THUNK_OPTNONE=1 > $W/out/collect_allopt.err 2>&1; echo "collect allopt done at $(el) s" >> $LOG; fi
echo "end at $(el) s" >> $LOG
