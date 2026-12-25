#!/bin/bash
# Normal against PGO/LTO/BOLT release binaries (1.14.0-rc1) on a short list, 3 rounds; waits behind priority jobs.
cd /home/user/julia/contrib/jlprof/latency
python3 bench.py run /opt/jl/results/ab_opt2.jsonl --variants r114,r114opt --reps 3 --tag opt2 --slice 60 \
  --filter '^(startup\.(e0|hello|i)|repl\.(prompt|eval|error|help|matrix)|stdlib\.(Pkg|REPL|Test|LinearAlgebra|Markdown)|ttfx\.base_(print|structs|test|numeric|error|script|io|meta)@off|jit\.(jit_many_small|jit_huge_fn|infer_compiler))$'
echo "=== $(date +%T) done"
