#!/bin/bash
# Rest of the baseline of the nightly, with priority on the machine (JL_VIP) and the plain timings first.
cd /home/user/julia/contrib/jlprof/latency
R=/opt/jl/results; V=${V:-nt}; export JL_VIP=1
step() { echo "=== $(date +%T) $*"; }
step D timings
python3 bench.py run $R/${V}_timing.jsonl --variants $V --exclude '^precompile\.' --tag D --slice 150 --vip-yield 40
step B profiles, rest
python3 bench.py run $R/${V}_prof.jsonl --variants $V --filter '^(startup|stdlib\.(Pkg|LinearAlgebra|Dates|Test|REPL|Distributed|SparseArrays|Markdown)$|load|ttfx\..*@(off|warm)|jit)' --exclude "$(cat $R/nt_prof_done.rx)" --reps 1 --jlprof /opt/jl/prof --tag B --slice 150 --vip-yield 40
python3 bench.py run $R/${V}_prof.jsonl --variants $V --filter '^repl\.' --reps 3 --jlprof /opt/jl/prof --tag B --slice 150 --vip-yield 40
step B ingest
/opt/jl/bin/excl python3 profile.py ingest /opt/jl/prof/$V
python3 profile.py report /opt/jl/prof/$V.duckdb $R/${V}_prof.jsonl /opt/jl/prof/reports_$V
step E precompile noop and serial, small environments
python3 bench.py run $R/${V}_precompile.jsonl --variants $V --filter '^precompile\.(noop\.|(stats|units|dev|ad|data|plots)@serial)' --tag E --slice 150 --vip-yield 40
step C traces
python3 bench.py run $R/${V}_trace.jsonl --variants $V --filter '^(ttfx\..*@off|repl\.|startup\.(hello|E|script|i|e0)$|stdlib\.|load\.[a-z]+@off|load\.(data|jump|ad|flux|stats|sym|web|dev|sci|tables|units)$)' --reps 1 --trace /opt/jl/trace --tag C --slice 150 --vip-yield 40
step done
