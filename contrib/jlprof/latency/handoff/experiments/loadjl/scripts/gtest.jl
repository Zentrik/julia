# First measurement for candidate G on an unmodified build.
# usage: julia gtest.jl MODE "Pkg1, Pkg2"
#   plain   `using` as it is
#   nogc    no collection during the load, none after (upper bound; the cost is deferred)
#   nogc1   no collection during the load, one incremental collection at its end (inside the timed region)
#   ti      as plain, with the @time_imports lines (their sum is the time inside _include_from_serialized)
const mode = ARGS[1]
const ex = Meta.parse("using " * ARGS[2])
Base.cumulative_compile_timing(true)
tibuf = nothing
if mode == "ti"
    Base.TIMING_IMPORTS[] += 1
    tifile = tempname()
    tiio = open(tifile, "w")
    oldout = stdout
    redirect_stdout(tiio)
end
c0 = Base.cumulative_compile_time_ns(); g0 = Base.gc_num(); t0 = time_ns()
(mode == "nogc" || mode == "nogc1") && GC.enable(false)
Core.eval(Main, ex)
if mode == "nogc" || mode == "nogc1"
    GC.enable(true)
    mode == "nogc1" && GC.gc(false)
end
t1 = time_ns(); g1 = Base.gc_num(); c1 = Base.cumulative_compile_time_ns()
if mode == "ti"
    redirect_stdout(oldout); close(tiio)
    s = 0.0; n = 0
    for l in eachline(tifile)
        m = match(r"^\s*([0-9.]+)\s+ms\s+(\S+)", l)
        m === nothing && continue
        startswith(m.captures[2], "┌") && continue
        global s += parse(Float64, m.captures[1]); global n += 1
    end
    println("@@ ti_sum_ms ", s)
    println("@@ ti_lines ", n)
    cp(tifile, get(ENV, "TI_OUT", tempname()); force=true)
end
d = Base.GC_Diff(g1, g0)
println("@@ load_ms ", (t1 - t0) / 1e6)
println("@@ gc_ms ", d.total_time / 1e6)
println("@@ pauses ", d.pause)
println("@@ full ", d.full_sweep)
println("@@ alloc_mb ", d.allocd / 2^20)
println("@@ compile_ms ", (c1[1] - c0[1]) / 1e6)
println("@@ recompile_ms ", (c1[2] - c0[2]) / 1e6)
println("@@ live_mb ", Base.gc_live_bytes() / 2^20)
println("@@ maxrss_mb ", Sys.maxrss() / 2^20)
println("@@ nloaded ", length(Base.loaded_modules))
