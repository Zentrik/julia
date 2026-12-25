#!/bin/bash
# Repeated timings of the nightly on an idle machine; they replace the single runs made while many jobs shared it.
cd /home/user/julia/contrib/jlprof/latency
R=/opt/jl/results
step() { echo "=== $(date +%T) $*"; }
step startup; python3 bench.py run $R/nt_clean.jsonl --variants nt --filter '^startup\.' --reps 10 --tag clean
step stdlib; python3 bench.py run $R/nt_clean.jsonl --variants nt --filter '^stdlib\.' --reps 5 --tag clean
step repl; python3 bench.py run $R/nt_clean.jsonl --variants nt --filter '^repl\.' --reps 3 --tag clean
step load; python3 bench.py run $R/nt_clean.jsonl --variants nt --filter '^load\.' --reps 3 --tag clean
step ttfx; python3 bench.py run $R/nt_clean.jsonl --variants nt --filter '^ttfx\.' --reps 1 --tag clean
step done
