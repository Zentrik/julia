# Cost of top-level `for ... @eval ... end` loops against the same definitions written without a loop.
N = parse(Int, get(ARGS, 1, "60"))
m1 = Module(:L); m2 = Module(:U)
loops = [Meta.parse("for (i, op) in enumerate((:a$k, :b$k, :c$k, :d$k))\n @eval \$op(x::Int) = x + \$i + $k\nend") for k in 1:N]
unrolled = [Meta.parse("begin\n" * join(["@eval $(op)$k(x::Int) = x + $i + $k" for (i, op) in enumerate((:a, :b, :c, :d))], "\n") * "\nend") for k in 1:N]
# warm up generic paths (lowering, eval of @eval output) with different names
Core.eval(m1, Meta.parse("for op in (:w1, :w2) @eval \$op(x::Int) = x end"))
Core.eval(m2, Meta.parse("begin @eval w1(x::Int) = x; @eval w2(x::Int) = x end"))
function run(m, exs)
    t0 = time_ns()
    for e in exs; Core.eval(m, e); end
    (time_ns() - t0) / 1e6
end
precompile(run, (Module, Vector{Any}))
tu = run(m2, unrolled); tl = run(m1, loops)
# the definitions must work
@assert Base.invokelatest(getglobal(m1, :c7), 1) == 1 + 3 + 7
println("@@ loop_ms_per_loop ", round(tl/N, digits=3))
println("@@ unrolled_ms_per_block ", round(tu/N, digits=3))
println("@@ extra_ms_per_loop ", round((tl-tu)/N, digits=3))
