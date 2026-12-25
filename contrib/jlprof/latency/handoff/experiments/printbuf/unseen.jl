# First-call cost of printing containers whose types are NOT in the system image's printing workload,
# for one kind of stream. Usage: julia unseen.jl MODE   (MODE: stdout | iobuffer | ioctx)
# Prints "@@ compile_ms X" and "@@ wall_ms X" on stderr.
struct Pt; x::Float64; y::Float64; end
function showall(io)
    mime = MIME"text/plain"()
    show(io, mime, Int32[1 2; 3 4]); println(io)
    show(io, mime, Float32[1.5, 2.5, 3.5]); println(io)
    show(io, mime, Dict(1 => "one", 2 => "two")); println(io)
    show(io, mime, Dict("k" => [1.5, 2.5])); println(io)
    show(io, mime, Set([:a, :b])); println(io)
    show(io, mime, [Pt(1, 2), Pt(3, 4)]); println(io)
    show(io, mime, (x = 1.5, y = [1, 2], z = :s)); println(io)
    println(io, (1.5, :a, "b", 2), " ", [1 => 2.5, 3 => 4.5], " ", UInt8[1, 2, 3])
    println(io, Dict{Int,Vector{Float64}}, " ", typeof((1, "a")), " ", Vector{Pt})
    println(io, [(1, 2.5), (3, 4.5)], " ", Any[1, 2.5, "c"], " ", [[1, 2], [3]])
    show(io, mime, [1.5 + 2im, 3 - 1im]); println(io)
    show(io, mime, ["a" => 1, "b" => 2]); println(io)
    println(io, Pt(1, 2), " ", (a = Pt(1, 2),), " ", Some(1.5))
end
mode = ARGS[1]
Base.cumulative_compile_timing(true)
c0 = Base.cumulative_compile_time_ns()[1]; t0 = time_ns()
if mode == "stdout"
    showall(stdout)
elseif mode == "iobuffer"
    b = IOBuffer(); showall(b); write(stdout, take!(b))
elseif mode == "ioctx"
    b = IOBuffer(); showall(IOContext(b, :compact => false)); write(stdout, take!(b))
end
c1 = Base.cumulative_compile_time_ns()[1]; t1 = time_ns()
println(stderr, "\n@@ compile_ms ", round((c1 - c0) / 1e6, digits = 1)); println(stderr, "\n@@ wall_ms ", round((t1 - t0) / 1e6, digits = 1))
println(stderr, "@@ sink ", typeof(stdout))
