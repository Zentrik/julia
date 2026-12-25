#!/bin/bash
# usage: eqrun2.sh OUTDIR STEP SINK...   (run under excl) -- writes OUTDIR/{ref,new}.SINK.txt and compares
D=$1; STEP=$2; shift 2; mkdir -p $D
export JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0 EQ_STEP=$STEP
J="/opt/jl/build/usr/bin/julia --startup-file=no"
HERE=$(dirname $(readlink -f $0))
for s in "$@"; do
  for mode in ref new; do
    if [ $mode = ref ]; then export PB_OVERLAY=0; else export PB_OVERLAY=1; fi
    t0=$(date +%s)
    case $s in
      file) $J $HERE/eqtest.jl > $D/$mode.file.txt 2> $D/$mode.file.err ;;
      pipe) $J $HERE/eqtest.jl 2> $D/$mode.pipe.err | cat > $D/$mode.pipe.txt ;;
      tty)  python3 $HERE/ptyrun.py $D/$mode.tty.txt $J --color=yes $HERE/eqtest.jl 2> $D/$mode.tty.err ;;
    esac
    echo "$s $mode rc=$? $(( $(date +%s) - t0 ))s $(wc -c < $D/$mode.$s.txt) bytes"
  done
  if cmp $D/ref.$s.txt $D/new.$s.txt; then echo "SAME $s"; else echo "DIFFERENT $s"; fi
done
echo done
