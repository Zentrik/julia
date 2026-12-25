#!/bin/bash
# sweep.sh OUT : thunk size sweep with the experimental build (run under /opt/jl/bin/excl).
# For every generated thunk and mode: the thunk's own inference, compile and run time from JL_XP_LOG.
W=/tmp/claude-0/s/846713419066/scratchpad/proto/optnone
B=$W/bench
E="JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0"
J="/opt/jl/wt/optnone/usr/bin/julia --startup-file=no"
out=$1; : > $out
for rep in $(seq 1 ${2:-2}); do
for kind in test script; do
  for K in 1 2 5 10 20 40 80 160; do
    f=sweep/sweep_${kind}_$K.jl
    for mode in off optnone interp; do
      case $mode in
        off) X="JL_XP_UNINF=0 JL_XP_THUNK_OPTNONE=0 JL_XP_EVALLOOP=0" ;;
        optnone) X="JL_XP_THUNK_OPTNONE=1" ;;
        interp) X="JL_XP_THUNK_INTERP=1" ;;
      esac
      rm -f $W/logs/sweep.log
      wall=$(env $E $X JL_XP_LOG=$W/logs/sweep.log $J $B/thunk_m.jl $f | awk '$2=="wall_ms"{print $3}')
      # the thunk of the generated file: the T line of its line 1; its E line is the last thunk E line before it
      python3 - $W/logs/sweep.log $f $kind $K $mode $rep $wall >> $out <<'PY'
import sys
log, f, kind, K, mode, rep, wall = sys.argv[1:8]
last_e = None; row = None
for l in open(log, errors="replace"):
    p = l.split()
    if p[0] == "E" and p[1] == "1": last_e = p
    elif p[0] == "T" and p[-1].endswith(f + ":1"):
        row = (p, last_e if p[6] != "0" else None)
p, e = row
print(kind, K, mode, rep, "nlow", p[1], "nopt", e[4] if e else -1, "ninst", e[5] if e else -1, "optnone", e[3] if e else -1,
      "compiled", p[6], "infer_ms", round(int(p[7]) / 1e6, 2), "compile_ms", round(int(p[8]) / 1e6, 2), "run_ms", round(int(p[9]) / 1e6, 2), "wall_ms", wall)
PY
    done
  done
done
done
