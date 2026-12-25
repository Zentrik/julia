#!/bin/bash
# Timings for the variants that were built but not measured when the usage limit hit.
cd /home/user/julia/contrib/jlprof/latency
export LAT_VARIANTS=/tmp/claude-0/s/846713419066/scratchpad/handoff/variants_quick.json
echo "=== $(date +%T) startup"
python3 bench.py run /opt/jl/results/quick_startup.jsonl --variants mb,initcosts,lazy --filter '^startup\.(e0|hello|E|script|i|e0\.t4)$' --reps 15 --tag quick
echo "=== $(date +%T) optnone"
python3 bench.py run /opt/jl/results/quick_optnone.jsonl --variants mb,optnone --filter '^(jit\.(jit_many_small|jit_huge_fn)|ttfx\.base_(print|structs|test|numeric|script|io|meta|error)@off)$' --reps 3 --tag quick
echo "=== $(date +%T) done"
