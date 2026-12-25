# Run-time guards for printing. Prints "@@ name value" (ns per call, or ms) on stdout.
#   julia guards.jl [SCALE]        (PB_GUARD_OVERLAY=1: load the patched definitions into this session first)
get(ENV, "PB_GUARD_OVERLAY", "0") == "1" && include(joinpath(@__DIR__, "overlay.jl"))
haskey(ENV, "PB_GUARD_EXTRA") && include(joinpath(@__DIR__, ENV["PB_GUARD_EXTRA"]))
const SCALE = length(ARGS) >= 1 ? parse(Float64, ARGS[1]) : 1.0
const TMP = mktempdir()
struct P3; x::Float64; y::Float64; z::Float64; end

function loop_println(io, xs, n)
    for i in 1:n
        println(io, xs[(i & 7) + 1])
    end
end
function loop_show(io, mime, x, n)
    for i in 1:n
        show(io, mime, x)
    end
end
function loop_string(xs, n)
    s = 0
    for i in 1:n
        s += sizeof(string(xs[(i & 7) + 1]))
    end
    return s
end
# best of `reps` timings, in ns per call
function bench(f, n; reps = 5)
    f(max(1, n ÷ 20))
    best = Inf
    for _ in 1:reps
        GC.gc(false)
        t = @elapsed f(n)
        best = min(best, t)
    end
    return best / n * 1e9
end
report(name, v) = println("@@ ", name, " ", round(v; sigdigits = 5))

function main()
    n = round(Int, 200_000 * SCALE)
    file = open(joinpath(TMP, "out.txt"), "w")
    ints = collect(1:8); floats = [i + 0.25 for i in 1:8]; strs = ["line $i" for i in 1:8]
    tups = [(i, i + 0.5) for i in 1:8]; vecs = [[i, i + 1, i + 2] for i in 1:8]; prs = [i => i + 1 for i in 1:8]
    nts = [(a = i, b = "x") for i in 1:8]; structs = [P3(i, 2i, 3i) for i in 1:8]; types = Any[Int, Float64, Vector{Int}, String, Symbol, Bool, Char, UInt8]
    fvecs = [[i + 0.5, i + 1.5, i + 2.5, i + 3.5, i + 4.5, i + 5.5, i + 6.5, i + 7.5, i + 8.5, i + 9.5] for i in 1:8]
    # 1) tight loops of println(io, x) for small x, to a file
    report("file.println.int_ns", bench(k -> loop_println(file, ints, k), n))
    report("file.println.float_ns", bench(k -> loop_println(file, floats, k), n))
    report("file.println.string_ns", bench(k -> loop_println(file, strs, k), n))
    # 2) small containers, to a file
    report("file.println.tuple_ns", bench(k -> loop_println(file, tups, k), n))
    report("file.println.vec3_ns", bench(k -> loop_println(file, vecs, k), n))
    report("file.println.vec10f_ns", bench(k -> loop_println(file, fvecs, k), n ÷ 2))
    report("file.println.pair_ns", bench(k -> loop_println(file, prs, k), n))
    report("file.println.namedtuple_ns", bench(k -> loop_println(file, nts, k), n))
    report("file.println.struct_ns", bench(k -> loop_println(file, structs, k), n ÷ 4))
    report("file.println.type_ns", bench(k -> loop_println(file, types, k), n ÷ 4))
    # 3) the same into an IOBuffer / as strings
    buf = IOBuffer(sizehint = 1 << 20)
    report("iobuf.println.int_ns", bench(k -> (truncate(buf, 0); loop_println(buf, ints, k)), n))
    report("iobuf.println.tuple_ns", bench(k -> (truncate(buf, 0); loop_println(buf, tups, k)), n))
    report("iobuf.println.vec3_ns", bench(k -> (truncate(buf, 0); loop_println(buf, vecs, k)), n))
    report("string.tuple_ns", bench(k -> loop_string(tups, k), n))
    report("string.vec3_ns", bench(k -> loop_string(vecs, k), n))
    report("string.type_ns", bench(k -> loop_string(types, k), n ÷ 4))
    # 4) to a pipe (a `cat` process that discards)
    p = open(pipeline(`cat`, stdout = devnull), "w")
    pin = p.in
    report("pipe.println.int_ns", bench(k -> loop_println(pin, ints, k), n ÷ 4; reps = 3))
    report("pipe.println.tuple_ns", bench(k -> loop_println(pin, tups, k), n ÷ 8; reps = 3))
    report("pipe.println.vec3_ns", bench(k -> loop_println(pin, vecs, k), n ÷ 8; reps = 3))
    close(p)
    # 5) a large Float64 matrix to a file
    A = [sin(i * j) * 1000 for i in 1:round(Int, 600 * sqrt(SCALE)), j in 1:600]
    t = minimum(@elapsed(print(file, A)) for _ in 1:3); report("file.print.matrix600_ms", t * 1e3)
    t = minimum(@elapsed(show(file, MIME"text/plain"(), A)) for _ in 1:3); report("file.showplain.matrix600_ms", t * 1e3)
    v = [sin(i) for i in 1:round(Int, 300_000 * SCALE)]
    t = minimum(@elapsed(print(file, v)) for _ in 1:3); report("file.print.vector300k_ms", t * 1e3)
    t = minimum(@elapsed(show(file, MIME"text/plain"(), v)) for _ in 1:3); report("file.showplain.vector300k_ms", t * 1e3)
    d = Dict(i => sin(i) for i in 1:round(Int, 100_000 * SCALE))
    t = minimum(@elapsed(show(file, MIME"text/plain"(), d)) for _ in 1:3); report("file.showplain.dict100k_ms", t * 1e3)
    # 6) what the REPL does: a limited matrix into a terminal-sized context (to the file)
    lim = IOContext(file, :limit => true, :displaysize => (50, 200))
    B = [sin(i * j) for i in 1:1000, j in 1:1000]
    report("file.showplain.limited1000_ns", bench(k -> loop_show(lim, MIME"text/plain"(), B, k), round(Int, 300 * SCALE); reps = 3))
    close(file)
    report("peak_rss_mb", Sys.maxrss() / 2^20)
end
main()
