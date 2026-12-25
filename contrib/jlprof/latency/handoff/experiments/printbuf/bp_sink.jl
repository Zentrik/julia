# base_print workload with a selectable sink for *all* printing (fresh process each).
# usage: julia bp_sink.jl MODE   MODE = stdout | iobuffer | ioctx | devnull
# (stdout: whatever the process got: file -> IOStream, pipe -> PipeEndpoint, pty -> TTY)
using Printf
function showall(io)
    show(io, MIME"text/plain"(), rand(4, 4)); show(io, MIME"text/plain"(), Dict(:a => 1, :b => [1, 2])); show(io, MIME"text/plain"(), (a = 1, b = "x", c = 2.5))
    show(io, MIME"text/plain"(), [1 // 2, 3 // 4]); show(io, MIME"text/plain"(), 1:10); show(io, MIME"text/plain"(), Set([1, 2, 3])); println(io, 1.0, " ", 1f0, " ", big(2)^100, " ", 3 + 4im)
    @printf(io, "%5.2f %d %s %e\n", pi, 42, "str", 1e10); println(io, [1.5, 2.5], (1, "a"), :sym, 'c', nothing, missing, Int32(7), 0x1f)
    show(io, MIME"text/plain"(), sin); show(io, MIME"text/plain"(), Vector{Union{Missing,Int}}); show(io, MIME"text/plain"(), ["a" "b"; "c" "d"]); print(io, repr("esc\"aped\n"), string(1.5e-7), 12345678901234)
end
const mode = ARGS[1]
Base.cumulative_compile_timing(true)
c0 = Base.cumulative_compile_time_ns(); t0 = time_ns()
if mode == "stdout"
    showall(stdout)
elseif mode == "iobuffer"
    showall(IOBuffer())
elseif mode == "ioctx"
    showall(IOContext(IOBuffer(), :compact => false))
elseif mode == "devnull"
    showall(devnull)
end
c1 = Base.cumulative_compile_time_ns(); t1 = time_ns()
println(stderr, "\n@@ wall_ms ", round((t1 - t0) / 1e6, digits=1)); println(stderr, "@@ compile_ms ", round((c1[1] - c0[1]) / 1e6, digits=1))
println(stderr, "@@ sink ", typeof(stdout))
