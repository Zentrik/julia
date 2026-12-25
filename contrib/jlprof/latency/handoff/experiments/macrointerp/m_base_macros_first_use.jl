const samples = [
 "@inline f(x) = x", "@noinline f(x) = x", "@inbounds a[i]", "Base.@propagate_inbounds f(a, i) = a[i]", "f(@nospecialize(x)) = x",
 "@eval f(x) = x", "@static if true; 1; end", "@assert x > 1", "@generated f(x) = :(x)", "\"doc\"\nf(x) = x", "@enum Color red green blue",
 "Base.@kwdef struct KW; a::Int = 1; b::Float64 = 2.0; end", "@warn \"w\" x", "@info \"i\" x", "@debug \"d\" x", "@error \"e\" x", "@view a[1:2]", "@views a[1:2] .+ b[2:3]",
 "@. a + b * c", "@simd for i in 1:10; s += a[i]; end", "@lock l f()", "@something a b", "@show x", "@time f()", "@boundscheck checkbounds(a, i)",
 "@ccall strlen(s::Cstring)::Csize_t", "@cfunction(f, Cint, (Cint,))", "@deprecate oldf(x) newf(x)", "@invoke f(x::Int)", "@invokelatest f(x)", "@NamedTuple{a::Int, b::String}",
 "raw\"abc\"", "r\"abc\"", "b\"abc\"", "v\"1.2.3\"", "@isdefined x", "Base.@assume_effects :total f(x) = x", "Base.@constprop :aggressive f(x) = x", "@atomic x.a",
 "@__MODULE__", "@__DIR__", "@__FILE__", "Base.Cartesian.@nexprs 3 i -> x_i = i", "Base.Cartesian.@ntuple 3 i -> i", "@async f()", "@sync f()", "Threads.@threads for i in 1:10; f(i); end",
 "Threads.@spawn f()", "@elapsed f()", "@timed f()", "@allocated f()", "big\"123\"", "s\"abc\"", "lazy\"abc \$x\"", "MIME\"text/plain\"", "@fastmath a + b", "@evalpoly x 1 2 3", "@gensym a b", "@specialize x", "@task f()", "@label l1", "@goto l1", "@coalesce a b", "@world f 1", "@kwdef mutable struct KW2; a::Int = 1; end",
]
loc = LineNumberNode(1, :none)
m = Module()
w = Base.get_world_counter()
low(e) = try Core._lower(m, e, w, false, loc); true catch err; false end
for warm in ("f(x) = x + 1", "struct S; a::Int; end", "for i in 1:3; g(i); end", "function h(x; k=1) try x catch e; rethrow() end end", "let a = 1; [x for x in 1:a]; end", "a.b[c] += d", "x -> x .+ 1", "\"a \$b c\"")
    low(Meta.parse(warm)); low(Meta.parse(warm))
end
tot1 = 0.0; tot2 = 0.0; rows = []
for s in samples
    e1 = Meta.parse(s); e2 = Meta.parse(s)
    t0 = time_ns(); ok1 = low(e1); t1 = time_ns(); ok2 = low(e2); t2 = time_ns()
    push!(rows, (s, (t1-t0)/1e6, (t2-t1)/1e6, ok1 && ok2))
    global tot1 += (t1-t0)/1e6; global tot2 += (t2-t1)/1e6
end
sort!(rows, by = r -> -r[2])
for r in rows[1:min(end, 22)]; println(rpad(first(r[1], 44), 46), " first=", round(r[2], digits=2), " ms  second=", round(r[3], digits=2), " ms ok=", r[4]); end
println("N=$(length(samples)) macros: sum first = $(round(tot1, digits=1)) ms, sum second = $(round(tot2, digits=1)) ms, first-use overhead = $(round(tot1 - tot2, digits=1)) ms, mean $(round((tot1-tot2)/length(samples), digits=2)) ms/macro; failures=$(count(r -> !r[4], rows))")
println("@@ first_ms ", round(tot1, digits=2))
println("@@ second_ms ", round(tot2, digits=2))
println("@@ overhead_ms ", round(tot1 - tot2, digits=2))
println("@@ failures ", count(r -> !r[4], rows))
