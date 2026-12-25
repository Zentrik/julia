#!/bin/sh
# drive.sh PLAN.json OUT.jsonl [BUDGET]: call gcrun.py until the plan is finished. Each call is one hold of the machine lock.
W=/tmp/claude-0/s/846713419066/scratchpad/proto/gcpages
L=$W/logs/drive.$(basename "$1" .json).log
while :; do
  python3 $W/tools/gcrun.py "$1" "$2" --budget "${3:-600}" >> "$L" 2>&1
  rc=$?
  [ $rc -eq 3 ] || break
  sleep 2
done
echo "[drive] finished rc=$rc $(date -u +%T)" >> "$L"
