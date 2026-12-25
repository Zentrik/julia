# Guard 2: one macro expanded many times through `macroexpand` in a loop.
#   ARGS[1] = which macro (trivial | assert | view | enum | enum100 | kwdef | test | loop8), ARGS[2] = number of expansions
using Test
macro trivial(x); esc(x); end
macro loop8(xs...)   # a typical "loop over the arguments" expander
    ex = Expr(:block)
    for x in xs
        if x isa Symbol
            push!(ex.args, :(println($(QuoteNode(x)), " = ", $(esc(x)))))
        else
            push!(ex.args, esc(x))
        end
    end
    ex
end
const which = get(ARGS, 1, "trivial")
const n = parse(Int, get(ARGS, 2, "100000"))
const e = which == "trivial" ? :(@trivial x) :
          which == "loop8"   ? :(@loop8 a b c d e f g h) :
          which == "assert"  ? :(@assert x > 0 "msg") :
          which == "view"    ? :(@view a[1:2]) :
          which == "enum"    ? :(@enum Color red green blue) :
          which == "enum100" ? Expr(:macrocall, Symbol("@enum"), LineNumberNode(1, :none), :Big, [Symbol("v", i) for i in 1:100]...) :
          which == "kwdef"   ? :(@kwdef struct Foo; a::Int = 1; b::Float64 = 2.0; end) :
          which == "test"    ? :(@test 1 == 1) : error("unknown")
function run(e, n)
    for _ in 1:n
        macroexpand(Main, e; recursive=false)
    end
end
t = time_ns(); macroexpand(Main, e; recursive=false); first_ms = (time_ns() - t) / 1e6
run(e, 10)
g0 = Base.gc_num()
t = time_ns(); run(e, n); tot = (time_ns() - t) / 1e9
g1 = Base.gc_num()
println(which, ": first=", round(first_ms, digits=2), " ms; ", n, " expansions in ", round(tot, digits=3), " s = ", round(tot / n * 1e6, digits=2), " us each")
println("@@ first_ms ", round(first_ms, digits=3))
println("@@ total_s ", round(tot, digits=4))
println("@@ us_per_expansion ", round(tot / n * 1e6, digits=3))
println("@@ alloc_kb_per_expansion ", round((Base.gc_total_bytes(g1) - Base.gc_total_bytes(g0)) / n / 1024, digits=3))
