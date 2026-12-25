#!/bin/bash
# usage: eqrun.sh OUTDIR [EQ_STEP]   (run under excl) -- writes OUTDIR/{ref,new}.{file,pipe,tty}.txt
D=$1; mkdir -p $D
export JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0 EQ_STEP=${2:-1}
J="/opt/jl/build/usr/bin/julia --startup-file=no"
HERE=$(dirname $(readlink -f $0))
for mode in ref new; do
  if [ $mode = ref ]; then export PB_OVERLAY=0; else export PB_OVERLAY=1; fi
  $J $HERE/eqtest.jl > $D/$mode.file.txt 2> $D/$mode.file.err
  $J $HERE/eqtest.jl 2> $D/$mode.pipe.err | cat > $D/$mode.pipe.txt
  python3 $HERE/ptyrun.py $D/$mode.tty.txt $J --color=yes $HERE/eqtest.jl 2> $D/$mode.tty.err
done
for s in file pipe tty; do cmp $D/ref.$s.txt $D/new.$s.txt && echo "SAME $s $(wc -c < $D/new.$s.txt) bytes"; done
echo done
