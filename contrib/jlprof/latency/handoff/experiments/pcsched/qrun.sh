#!/bin/sh
# Runs the job files of queue/ one after the other, in name order. Stop: touch queue/STOP.
Q=/tmp/claude-0/s/846713419066/scratchpad/proto/pcsched/queue
while [ ! -f $Q/STOP ]; do
  j=$(ls $Q/*.job 2>/dev/null | sort | head -1)
  if [ -z "$j" ]; then sleep 10; continue; fi
  mv "$j" "$j.running"; echo "$(date +%T) start $j" >> $Q/log.txt
  sh "$j.running" > "$j.log" 2>&1
  echo "$(date +%T) done  $j rc=$?" >> $Q/log.txt
  mv "$j.running" $Q/done/; mv "$j.log" $Q/done/ 2>/dev/null
done
