#!/bin/sh
# Step 1: free pre-tests on the stock base build. Two abrun experiments, 3 rounds each, every round under one hold of the lock.
W=/tmp/claude-0/s/846713419066/scratchpad/proto/pcsched
R="python3 $W/pcrun.py --out $W/raw/s1.jsonl --series $W/series"
/opt/jl/bin/abrun -n 3 -w 0 -o $W/raw/s1a_abrun.jsonl \
  d="$R --arm s1_d" \
  t4="$R --arm s1_t4 --set JULIA_NUM_PRECOMPILE_TASKS=4" \
  t3="$R --arm s1_t3 --set JULIA_NUM_PRECOMPILE_TASKS=3" \
  t2="$R --arm s1_t2 --set JULIA_NUM_PRECOMPILE_TASKS=2" > $W/raw/s1a.txt 2>&1
/opt/jl/bin/abrun -n 3 -w 0 -o $W/raw/s1b_abrun.jsonl \
  d="$R --arm s1_d" \
  i1="$R --arm s1_i1 --set JULIA_IMAGE_THREADS=1" \
  i2="$R --arm s1_i2 --set JULIA_IMAGE_THREADS=2" > $W/raw/s1b.txt 2>&1
