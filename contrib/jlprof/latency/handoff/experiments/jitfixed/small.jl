# Fixed cost of one trivial JIT compile: N distinct trivial methods f_i(x::Int) = x + i,
# each called once through dynamic dispatch (same shape as understand/ttfx_work/fixed.jl).
# Prints `@@ name value` lines for abrun and, if MARKS is set, the CLOCK_MONOTONIC window
# of the measured loop (the clock jlprof uses).
const N = parse(Int, get(ENV, "NFUN", "300"))
fs = Any[]
for i in 1:N
    push!(fs, @eval $(Symbol(:f_, i))(x::Int) = x + $i)
end
function run(fs)
    s = 0
    for f in fs
        s += f(1)::Int
    end
    s
end
precompile(run, (Vector{Any},))
Base.cumulative_compile_timing(true)
GC.gc()
g0 = Base.gc_num()
t0 = time_ns(); c0 = Base.cumulative_compile_time_ns()
r = run(fs)
t1 = time_ns(); c1 = Base.cumulative_compile_time_ns()
g1 = Base.gc_num()
r == N + N * (N + 1) ÷ 2 || error("wrong result")
# second call of everything: must not compile
t2 = time_ns()
run(fs)
t3 = time_ns()
println("@@ per_fn_us ", (t1 - t0) / 1e3 / N)
println("@@ compile_us ", (c1[1] - c0[1]) / 1e3 / N)
println("@@ second_ns ", (t3 - t2) / N)
println("@@ gc_ms ", (g1.total_time - g0.total_time) / 1e6)
println("@@ jit_bytes_per_fn ", Base.jit_total_bytes() / N)
println("@@ maxrss_mb ", Sys.maxrss() / 2^20)
if haskey(ENV, "MARKS")
    open(ENV["MARKS"], "w") do io
        println(io, t0, " ", t1)
    end
end
