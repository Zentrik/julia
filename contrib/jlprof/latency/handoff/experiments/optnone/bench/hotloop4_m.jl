Base.cumulative_compile_timing(true)
c0 = Base.cumulative_compile_time_ns()[1]; t0 = time_ns()
let s = 0.0
    for i in 1:20_000_000
        s += sqrt(i) * 1.5
    end
    s
end
t1 = time_ns(); c1 = Base.cumulative_compile_time_ns()[1]
println("@@ let_loop_2e7_wall_ms ", round((t1 - t0) / 1e6, digits=2))
println("@@ let_loop_compile_ms ", round((c1 - c0) / 1e6, digits=2))
c0 = Base.cumulative_compile_time_ns()[1]; t0 = time_ns()
r1 = let s = 0.0
    for i in 1:2_000_000
        s += sqrt(i) * 1.5
    end
    s
end
t1 = time_ns(); c1 = Base.cumulative_compile_time_ns()[1]
println("@@ global_assigned_loop_2e6_wall_ms ", round((t1 - t0) / 1e6, digits=2))
c0 = Base.cumulative_compile_time_ns()[1]; t0 = time_ns()
g = 0.0
for i in 1:2_000_000
    global g += sqrt(i) * 1.5
end
t1 = time_ns(); c1 = Base.cumulative_compile_time_ns()[1]
println("@@ global_updating_loop_2e6_wall_ms ", round((t1 - t0) / 1e6, digits=2))
