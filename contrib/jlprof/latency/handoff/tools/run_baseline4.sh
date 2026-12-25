#!/bin/bash
# What was left of the baseline when the session hit its usage limit: 5 timings, precompile no-op/serial, compile traces.
cd /home/user/julia/contrib/jlprof/latency
R=/opt/jl/results; V=${V:-nt}; export JL_VIP=1
step() { echo "=== $(date +%T) $*"; }
step D remaining timings
python3 bench.py run $R/${V}_timing.jsonl --variants $V --filter '^(ttfx\.sci@(off|cold|warm)|jit\.test_(sorting|numbers))$' --tag D
step E precompile noop and serial, small environments
python3 bench.py run $R/${V}_precompile.jsonl --variants $V --filter '^precompile\.(noop\.|(stats|units|dev|ad|data|plots)@serial)' --tag E
step C traces
python3 bench.py run $R/${V}_trace.jsonl --variants $V --filter '^(ttfx\..*@off|repl\.|startup\.(hello|E|script|i|e0)$|stdlib\.|load\.[a-z]+@off|load\.(data|jump|ad|flux|stats|sym|web|dev|sci|tables|units)$)' --reps 1 --trace /opt/jl/trace --tag C
step done
