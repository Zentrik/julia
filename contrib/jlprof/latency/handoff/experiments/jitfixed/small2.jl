# Same as small.jl, but the functions take three arguments so that the ABI can be chosen:
# KIND=spec   f_i(a::Vector{Any}, b::Vector{Any}, c::Int) = a           specsig body + jlcall invoke wrapper (2 LLVM functions)
# KIND=jlcall f_i(a::Vector{Any}, b::Vector{Any}, c::Vector{Any}) = a   jlcall body only (1 LLVM function)
const N = parse(Int, get(ENV, "NFUN", "300"))
const KIND = get(ENV, "KIND", "spec")
fs = Any[]
for i in 1:N
    if KIND == "spec"
        push!(fs, @eval $(Symbol(:f_, i))(a::Vector{Any}, b::Vector{Any}, c::Int) = a)
    else
        push!(fs, @eval $(Symbol(:f_, i))(a::Vector{Any}, b::Vector{Any}, c::Vector{Any}) = a)
    end
end
function run(fs, v, c)
    s = 0
    for f in fs
        s += length(f(v, v, c)::Vector{Any})
    end
    s
end
const v = Any[1, 2]
const c = KIND == "spec" ? 1 : v
precompile(run, (Vector{Any}, Vector{Any}, typeof(c)))
Base.cumulative_compile_timing(true)
GC.gc()
t0 = time_ns(); c0 = Base.cumulative_compile_time_ns()
r = run(fs, v, c)
t1 = time_ns(); c1 = Base.cumulative_compile_time_ns()
r == 2N || error("wrong result")
t2 = time_ns()
run(fs, v, c)
t3 = time_ns()
println("@@ per_fn_us ", (t1 - t0) / 1e3 / N)
println("@@ compile_us ", (c1[1] - c0[1]) / 1e3 / N)
println("@@ second_ns ", (t3 - t2) / N)
println("@@ jit_bytes_per_fn ", Base.jit_total_bytes() / N)
println("@@ maxrss_mb ", Sys.maxrss() / 2^20)
if haskey(ENV, "MARKS")
    open(ENV["MARKS"], "w") do io
        println(io, t0, " ", t1)
    end
end
