using Test
exs = [:(@test 1 == 1), :(@testset "a" begin end), :(@assert x > 0 "msg"), :(@view a[1:2]), :(@inbounds a[1]), :(@kwdef struct Foo; a::Int = 1; b::Float64 = 2.0; end), :(@enum Color red green blue), :(@show x), :(@time f(x)), :(@views a[1:2] .+ b[3:4]), :(@static if true 1 else 2 end), :(@nospecialize x), :(@noinline f(x) = 1), :(Base.@propagate_inbounds f(x) = 1), :(@doc "s" f), :(@generated f(x) = :(x)), :(@eval x = 1), :(@something a b), :(@lock l x), :(@sprintf_dummy)]
pop!(exs)
Base.cumulative_compile_timing(true)
first_ms = Float64[]; names = String[]
c0 = Base.cumulative_compile_time_ns()[1]; t0 = time_ns()
for ex in exs
    t = time_ns()
    macroexpand(Main, ex; recursive=false)
    push!(first_ms, (time_ns() - t) / 1e6); push!(names, string(ex.args[1]))
end
t1 = time_ns(); c1 = Base.cumulative_compile_time_ns()[1]
# steady state: 200 more expansions of each
t2 = time_ns()
for _ in 1:200, ex in exs
    macroexpand(Main, ex; recursive=false)
end
t3 = time_ns()
println("first expansion of ", length(exs), " macros: wall_ms=", round((t1 - t0) / 1e6, digits=1), " compile_ms=", round((c1 - c0) / 1e6, digits=1),
        " | steady us/expansion=", round((t3 - t2) / 1e3 / (200 * length(exs)), digits=1))
ord = sortperm(first_ms; rev=true)
println("  top: ", join([string(names[i], "=", round(first_ms[i], digits=1)) for i in ord[1:8]], ", "))
println("@@ first_wall_ms ", round((t1 - t0) / 1e6, digits=2))
println("@@ first_compile_ms ", round((c1 - c0) / 1e6, digits=2))
println("@@ steady_us ", round((t3 - t2) / 1e3 / (200 * length(exs)), digits=2))
