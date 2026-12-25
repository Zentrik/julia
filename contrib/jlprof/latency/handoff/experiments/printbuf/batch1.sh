#!/bin/bash
# one locked batch: equivalence (file sink, all values), ambiguity check, guard micro-benchmarks ref vs overlay variants
cd $(dirname $(readlink -f $0))
./eqrun2.sh eq1 1 file
export JULIA_DEPOT_PATH=/opt/jl/pc/base/none:/opt/jl/depot: JULIA_OBJCACHE=0
J="/opt/jl/build/usr/bin/julia --startup-file=no"
mkdir -p g0
for rep in 1 2; do
  PB_GUARD_OVERLAY=0 $J guards.jl 0.5 > g0/ref.$rep.txt 2> g0/ref.$rep.err
  PB_GUARD_OVERLAY=1 $J guards.jl 0.5 > g0/new.$rep.txt 2> g0/new.$rep.err
  PB_GUARD_OVERLAY=1 PB_GUARD_EXTRA=extraA.jl $J guards.jl 0.5 > g0/newA.$rep.txt 2> g0/newA.$rep.err
  PB_GUARD_OVERLAY=1 PB_GUARD_EXTRA=extraB.jl $J guards.jl 0.5 > g0/newB.$rep.txt 2> g0/newB.$rep.err
done
$J -e 'include("overlay.jl"); using Test; a = Test.detect_ambiguities(Base); b = filter(p -> any(m -> occursin("_show_", string(m.name)) || m.name in (:show, :print_matrix, :show_vector, :show_default, :use_printbuf, :via_printbuf, :with_printbuf, :displaysize), p), a); println("ambiguities: ", length(a), " relevant: ", length(b)); foreach(println, b)' > g0/ambig.txt 2>&1
echo batch1 done
