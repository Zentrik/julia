#!/bin/bash
# usage: run1.sh NAME [julia args...]   -- runs both builds, writes out/NAME.{base,st}.txt (stdout+stderr), prints diff of normalized output
D=/tmp/claude-0/s/846713419066/scratchpad/review-st-ux
name=$1; shift
export JULIA_OBJCACHE=0
norm() {
  sed -E -e 's#/opt/jl/wt/st/#<ROOT>/#g' -e 's#/opt/jl/build/#<ROOT>/#g' \
         -e 's#0x[0-9a-f]{6,}#0xADDR#g' -e 's#stacktraces\.jl:[0-9]+#stacktraces.jl:N#g' \
         -e 's#\(ip: 0xADDR\)#(ip)#g' -e 's#@0xADDR#@ADDR#g' \
         -e 's#_[0-9]+\.clone_[0-9]+#_N.clone#g' \
         -e 's#[0-9]+\.[0-9]+ (seconds|ms)#T \1#g'
}
for v in base st; do
  if [ $v = base ]; then J=/opt/jl/build/usr/bin/julia; else J=/opt/jl/wt/st/usr/bin/julia; fi
  ( cd $D/scen && /usr/bin/time -o $D/out/$name.$v.time -f "%U %S %e" timeout 60 $J --startup-file=no "$@" > $D/out/$name.$v.raw 2>&1; echo "exit=$?" >> $D/out/$name.$v.raw )
  norm < $D/out/$name.$v.raw > $D/out/$name.$v.txt
done
if cmp -s $D/out/$name.base.txt $D/out/$name.st.txt; then
  echo "SAME  $name  ($(wc -l < $D/out/$name.st.txt) lines; cpu base $(tail -1 $D/out/$name.base.time) st $(tail -1 $D/out/$name.st.time))"
else
  echo "DIFF  $name"; diff $D/out/$name.base.txt $D/out/$name.st.txt | head -${DIFFLINES:-40}
fi
