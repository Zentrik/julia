#!/bin/bash
# screen_pkg.sh ENV 'using X' ROUNDS [MODES] [TAG]: package image modes, first mode is the reference. Run under the machine lock.
W=/tmp/claude-0/s/846713419066/scratchpad/proto/imgfaults; source $W/env.sh
env=$1; code=$2; n=${3:-7}; modes=${4:-"0 1 2 3 4 5 6 7"}; tag=${5:-screen}
E="$(jenv $env)"; S="JULIA_IMGFAULTS_STATS=1 JULIA_IMGFAULTS_SYS=0 JULIA_IMGFAULTS_SLIDES=0"
args=()
for m in $modes; do args+=("p$m=$E $S JULIA_IMGFAULTS_PKG=$m $IF --startup-file=no -e '$code'"); done
python3 $W/ab.py -n $n -w 1 -o $W/raw/${tag}_$env.jsonl "${args[@]}"
