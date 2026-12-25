const __LAT = UInt64[]
Base.cumulative_compile_timing(true)
let c = Base.cumulative_compile_time_ns(), g = Base.gc_num(); push!(__LAT, time_ns()); push!(__LAT, c[1]); push!(__LAT, c[2]); push!(__LAT, g.total_time % UInt64); push!(__LAT, Base.gc_total_bytes(g) % UInt64); push!(__LAT, reinterpret(UInt64, time())); end
using Printf
let c = Base.cumulative_compile_time_ns(), g = Base.gc_num(); push!(__LAT, time_ns()); push!(__LAT, c[1]); push!(__LAT, c[2]); push!(__LAT, g.total_time % UInt64); push!(__LAT, Base.gc_total_bytes(g) % UInt64); push!(__LAT, reinterpret(UInt64, time())); end
function showall(io)
    show(io, MIME"text/plain"(), rand(4, 4)); show(io, MIME"text/plain"(), Dict(:a => 1, :b => [1, 2])); show(io, MIME"text/plain"(), (a = 1, b = "x", c = 2.5))
    show(io, MIME"text/plain"(), [1 // 2, 3 // 4]); show(io, MIME"text/plain"(), 1:10); show(io, MIME"text/plain"(), Set([1, 2, 3])); println(io, 1.0, " ", 1f0, " ", big(2)^100, " ", 3 + 4im)
    @printf(io, "%5.2f %d %s %e\n", pi, 42, "str", 1e10); println(io, [1.5, 2.5], (1, "a"), :sym, 'c', nothing, missing, Int32(7), 0x1f)
    show(io, MIME"text/plain"(), sin); show(io, MIME"text/plain"(), Vector{Union{Missing,Int}}); show(io, MIME"text/plain"(), ["a" "b"; "c" "d"]); print(io, repr("esc\"aped\n"), string(1.5e-7), 12345678901234)
end
let c = Base.cumulative_compile_time_ns(), g = Base.gc_num(); push!(__LAT, time_ns()); push!(__LAT, c[1]); push!(__LAT, c[2]); push!(__LAT, g.total_time % UInt64); push!(__LAT, Base.gc_total_bytes(g) % UInt64); push!(__LAT, reinterpret(UInt64, time())); end
showall(IOBuffer()); x = [1.0 2.0; 3.0 4.0]; @show x; display(x); println(stdout, (1, 2.0, "three"))
let c = Base.cumulative_compile_time_ns(), g = Base.gc_num(); push!(__LAT, time_ns()); push!(__LAT, c[1]); push!(__LAT, c[2]); push!(__LAT, g.total_time % UInt64); push!(__LAT, Base.gc_total_bytes(g) % UInt64); push!(__LAT, reinterpret(UInt64, time())); end
showall(IOBuffer()); x = [1.0 2.0; 3.0 4.0]; @show x; display(x); println(stdout, (1, 2.0, "three"))
let c = Base.cumulative_compile_time_ns(), g = Base.gc_num(); push!(__LAT, time_ns()); push!(__LAT, c[1]); push!(__LAT, c[2]); push!(__LAT, g.total_time % UInt64); push!(__LAT, Base.gc_total_bytes(g) % UInt64); push!(__LAT, reinterpret(UInt64, time())); end
let io = open("/tmp/claude-0/s/846713419066/scratchpad/proto/printbuf/out/marks.bin", "w"); write(io, __LAT); close(io); end
