#!/bin/bash
# One hold of the machine lock: the test sets, in the variant (default mode of the measured build), with statistics.
# usage: tests1.sh LOGTAG SET...
W=/tmp/claude-0/s/846713419066/scratchpad/proto/macrointerp
tag=$1; shift
cd /opt/jl/wt/macrointerp || exit 1
echo "tests start $(date -u +%FT%T) sets: $*"
JULIA_TEST_FAILFAST=${FAILFAST-1} JULIA_MACRO_INTERP_STATS=$W/out/stats_tests_$tag.txt timeout 870 ./usr/bin/julia --startup-file=no test/runtests.jl "$@"
echo "rc=$? tests end $(date -u +%FT%T)"
