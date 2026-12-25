# Guard 1 in context: what the other stages of the front end cost for the same expression of about N nodes
# (text -> parse -> macro expansion by @walk -> lowering -> compiling and running a function that holds it).
include(joinpath(@__DIR__, "g1_bigloop_defs.jl"))
const N = parse(Int, get(ARGS, 1, "10000"))
ex = bigexpr(N)
nnodes = walkfn(ex)[1]
src = string(ex)
best(f, reps) = minimum((t = time_ns(); f(); (time_ns() - t) / 1e6) for _ in 1:reps)
mw = :(@walk $ex)
macroexpand(Main, mw; recursive=false)
Meta.parse(src); Meta.lower(Main, :(g0(f, $([Symbol("x", i) for i in 1:4]...)) = f(x1, x2, x3, x4)))
GC.gc(); walk_ms = best(() -> macroexpand(Main, mw; recursive=false), 20)
GC.gc(); parse_ms = best(() -> Meta.parse(src), 5)
args = [Symbol("x", i) for i in 1:N ÷ 2]
fdef = :(function gbig(f, xs) ; $(Expr(:(=), Expr(:tuple, args...), :xs)); $ex; end)
GC.gc(); lower_ms = best(() -> Meta.lower(Main, fdef), 3)
t = time_ns(); Core.eval(Main, fdef); def_ms = (time_ns() - t) / 1e6
h(xs...) = length(xs)
xs = collect(1:N ÷ 2)
t = time_ns(); r = Base.invokelatest(gbig, h, xs); compile_run_ms = (time_ns() - t) / 1e6
println("nodes=", nnodes, " text=", sizeof(src), " bytes; result=", r)
println("@@ nodes ", nnodes)
println("@@ walk_ms ", round(walk_ms, digits=3))
println("@@ parse_ms ", round(parse_ms, digits=3))
println("@@ lower_ms ", round(lower_ms, digits=3))
println("@@ define_ms ", round(def_ms, digits=3))
println("@@ compile_run_ms ", round(compile_run_ms, digits=3))
