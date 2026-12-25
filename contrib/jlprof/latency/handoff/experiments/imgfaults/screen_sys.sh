#!/bin/bash
# screen_sys.sh ROUNDS [TAG]: system image modes on `julia -e 0`. Run under the machine lock.
W=/tmp/claude-0/s/846713419066/scratchpad/proto/imgfaults; source $W/env.sh
n=${1:-40}; tag=${2:-screen}; E="$(jenv none)"; S="JULIA_IMGFAULTS_STATS=1 JULIA_IMGFAULTS_PKG=0"
args=()
for cfg in "s0:0:0" "s0k:0:1" "s1:1:0" "s1k:1:1" "s2k:2:1" "s3k:3:1" "s5k:5:1"; do
  IFS=: read l sm sk <<< "$cfg"
  args+=("$l=$E $S JULIA_IMGFAULTS_SYS=$sm JULIA_IMGFAULTS_SLIDES=$sk $IF --startup-file=no -e 0")
done
python3 $W/ab.py -n $n -w 2 -o $W/raw/${tag}_sys.jsonl "${args[@]}"
