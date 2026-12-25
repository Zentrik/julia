include(joinpath(@__DIR__, "g1_bigloop_defs.jl"))
const N = parse(Int, get(ARGS, 1, "10000"))
ex = bigexpr(N)
nnodes = walkfn(ex)[1]
function timeit(f, reps)
    best = typemax(UInt64); tot = UInt64(0)
    for _ in 1:reps
        t = time_ns(); f(); d = time_ns() - t
        best = min(best, d); tot += d
    end
    (best / 1e6, tot / 1e6 / reps)
end
mw = :(@walk $ex); mt = :(@tight $nnodes); mh = :(@helper $ex)
exp1(e) = macroexpand(Main, e; recursive=false)
# first expansion (includes whatever the runtime does to make the expander runnable)
t = time_ns(); r1 = exp1(mw); first_walk = (time_ns() - t) / 1e6
t = time_ns(); r2 = exp1(mt); first_tight = (time_ns() - t) / 1e6
t = time_ns(); r3 = exp1(mh); first_helper = (time_ns() - t) / 1e6
# a collection before each loop, so that all three start from the same heap state (fresh pages fault)
GC.gc(); sw = timeit(() -> exp1(mw), 30)
GC.gc(); st = timeit(() -> exp1(mt), 30)
GC.gc(); sh = timeit(() -> exp1(mh), 30)
println("nodes=", nnodes, " results=", r1, " ", r2, " ", r3)
println("@@ nodes ", nnodes)
println("@@ walk_first_ms ", round(first_walk, digits=3))
println("@@ walk_steady_min_ms ", round(sw[1], digits=3))
println("@@ walk_steady_mean_ms ", round(sw[2], digits=3))
println("@@ tight_first_ms ", round(first_tight, digits=3))
println("@@ tight_steady_min_ms ", round(st[1], digits=3))
println("@@ tight_steady_mean_ms ", round(st[2], digits=3))
println("@@ helper_first_ms ", round(first_helper, digits=3))
println("@@ helper_steady_min_ms ", round(sh[1], digits=3))
println("@@ helper_ns_per_node ", round(sh[1] * 1e6 / nnodes, digits=1))
println("@@ walk_ns_per_node ", round(sw[1] * 1e6 / nnodes, digits=1))
println("@@ tight_ns_per_iter ", round(st[1] * 1e6 / nnodes, digits=1))
