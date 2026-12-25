#!/bin/sh
# uprobe timing of both probe sets; run under the machine lock
W=/tmp/claude-0/s/846713419066/scratchpad/proto/initcosts
PREFIX=$1; N=$2; shift 2
for set in top small; do
  echo "== set $set, N=$N, args: $@"
  UPT_SET=$set python3 $W/tools/uprobe_times.py $PREFIX $N "$@"
done
