# First expansion of common macros, one by one, with the static shape of each expander body
# (statements, has a loop). Prints `@@ first.<macro> ms`, `@@ loop.<macro> 0|1`, `@@ stmts.<macro> n`.
using Test, Printf, Logging
const srcs = String[
    "@test 1 == 1", "@testset \"a\" begin end", "@test_throws ErrorException f()", "@inferred f(1)",
    "@assert x > 0 \"msg\"", "@view a[1:2]", "@views a[1:2] .+ b[3:4]", "@inbounds a[1]",
    "@kwdef struct Foo; a::Int = 1; b::Float64 = 2.0; end", "@enum Color red green blue",
    "@show x", "@time f(x)", "@elapsed f(x)", "@allocated f(x)", "@static if true 1 else 2 end",
    "@nospecialize x", "@noinline f(x) = 1", "@inline f(x) = 1", "Base.@propagate_inbounds f(x) = 1",
    "@doc \"s\" f", "@generated f(x) = :(x)", "@eval x = 1", "@something a b", "@lock l x",
    "@warn \"w\" x", "@info \"i\" x", "@debug \"d\" x", "@error \"e\" x", "@. a + b * c", "@simd for i in 1:10; s += a[i]; end",
    "@deprecate oldf(x) newf(x)", "@invoke f(x::Int)", "@invokelatest f(x)", "@NamedTuple{a::Int, b::String}",
    "@isdefined x", "Base.@assume_effects :total f(x) = x", "Base.@constprop :aggressive f(x) = x", "@atomic x.a",
    "Base.Cartesian.@nexprs 3 i -> x_i = i", "Base.Cartesian.@ntuple 3 i -> i", "@async f()", "@sync f()",
    "Threads.@threads for i in 1:10; f(i); end", "Threads.@spawn f()", "@fastmath a + b", "@evalpoly x 1 2 3",
    "@gensym a b", "@task f()", "@coalesce a b", "@printf(\"%d %s\\n\", 1, \"a\")", "@sprintf(\"%5.2f\", 1.0)",
    "@boundscheck checkbounds(a, i)", "@timed f()", "@specialize x", "r\"abc\"", "big\"123\"", "v\"1.2.3\"", "raw\"abc\"",
]
const exs = Any[Meta.parse(s) for s in srcs]
macro warmup__(x); x; end
macroexpand(Main, :(@warmup__ 1); recursive=false)   # starts flisp and compiles the macroexpand path
function shape(m::Method)
    code = Base.uncompressed_ir(m).code
    loop = false
    for (i, st) in enumerate(code)
        (st isa Core.GotoNode && st.label <= i) && (loop = true)
        (st isa Core.GotoIfNot && st.dest <= i) && (loop = true)
    end
    (length(code), loop)
end
function mname(ex)
    h = ex.args[1]
    s = h isa Symbol ? String(h) : h isa GlobalRef ? String(h.name) : h isa Expr && h.head === :. ? String(h.args[2] isa QuoteNode ? h.args[2].value : h.args[2]) : string(h)
    replace(s, " " => "")
end
tot = 0.0; totloop = 0.0; nloop = 0
for ex in exs
    name = mname(ex)
    t = time_ns()
    ok = try macroexpand(Main, ex; recursive=false); true catch; false end
    ms = (time_ns() - t) / 1e6
    # the method that ran: the one specialization-holding method of the macro function with the most statements
    f = try Core.eval(Main, ex.args[1]) catch; nothing end
    st = 0; lp = false
    if f !== nothing
        for m in methods(f)
            (n, l) = shape(m); if n > st; st = n; lp = l; end
        end
    end
    println("@@ first.", name, " ", round(ms, digits=3))
    println("@@ loop.", name, " ", lp ? 1 : 0)
    println("@@ stmts.", name, " ", st)
    ok || println("@@ failed.", name, " 1")
    global tot += ms; lp && (global totloop += ms; global nloop += 1)
end
println("@@ total_first_ms ", round(tot, digits=2))
println("@@ total_first_loop_macros_ms ", round(totloop, digits=2))
println("@@ n_macros ", length(exs))
println("@@ n_loop_macros ", nloop)
