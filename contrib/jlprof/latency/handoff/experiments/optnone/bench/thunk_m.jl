using Test
Base.cumulative_compile_timing(true)
c0 = Base.cumulative_compile_time_ns()[1]; t0 = time_ns()
include(joinpath(@__DIR__, get(ARGS, 1, "thunk_body.jl")))
t1 = time_ns(); c1 = Base.cumulative_compile_time_ns()[1]
println("@@ wall_ms ", round((t1 - t0) / 1e6, digits=2))
println("@@ compile_ms ", round((c1 - c0) / 1e6, digits=2))
