#!/usr/bin/env python3
"""mkjob.py SEQ BATCH ROUND LABEL=PCRUN_ARGS ...   write queue/<SEQ>_<BATCH>_r<ROUND>.job: one abrun round (one hold of the lock)
with the arms rotated by ROUND. Results go to raw/<BATCH>.jsonl (pcrun records) and raw/<BATCH>_abrun.jsonl."""
import shlex, sys
W = "/tmp/claude-0/s/846713419066/scratchpad/proto/pcsched"
seq, batch, rnd = sys.argv[1], sys.argv[2], int(sys.argv[3])
arms = [a.split("=", 1) for a in sys.argv[4:]]
k = rnd % len(arms); arms = arms[k:] + arms[:k]
cmd = ["/opt/jl/bin/abrun", "-n", "1", "-w", "0", "-o", f"{W}/raw/{batch}_abrun.jsonl"]
for label, args in arms:
    cmd.append(f"{label}=python3 {W}/pcrun.py --arm {batch}_{label} --out {W}/raw/{batch}.jsonl --series {W}/series {args}")
path = f"{W}/queue/{seq}_{batch}_r{rnd}.job"
open(path, "w").write("#!/bin/sh\n" + " ".join(shlex.quote(c) for c in cmd) + f" >> {W}/raw/{batch}.txt 2>&1\n")
print(path)
