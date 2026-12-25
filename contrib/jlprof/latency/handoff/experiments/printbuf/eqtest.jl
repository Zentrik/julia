# Output equivalence test: run once with PB_OVERLAY=0 (original code) and once with the overlay,
# with stdout as a file, a pipe and a terminal; the transcripts must be byte-identical.
#   julia eqtest.jl > out.txt
include(joinpath(@__DIR__, "overlay.jl"))
using LinearAlgebra, Printf

struct Foo; a::Int; b::String; end
mutable struct Node; v::Any; next::Any; Node(v) = new(v); end
struct Par{T}; x::T; y::Vector{T}; end
primitive type P8 8 end
struct Good; end
struct Bad; end
Base.show(io::IO, ::Good) = print(io, "Good!")
Base.show(io::IO, ::Bad) = (print(io, "Ba"); error("bad show"))
struct Styled; s::String; end
Base.show(io::IO, x::Styled) = printstyled(io, x.s; color = :red)
struct Sized; end   # shows the display size it sees
Base.show(io::IO, ::Sized) = print(io, "Sized", displaysize(io), get(io, :limit, false), get(io, :compact, false), get(io, :typeinfo, Any))
struct Multi; n::Int; end  # multi-line text/plain
Base.show(io::IO, ::MIME"text/plain", m::Multi) = (print(io, "Multi:"); for i in 1:m.n; print(io, "\n  line ", i); end)
Base.show(io::IO, m::Multi) = print(io, "Multi(", m.n, ")")

# a stream type that does not opt in to print buffers: records every write
mutable struct RecIO <: IO; buf::IOBuffer; sizes::Vector{Int}; end
RecIO() = RecIO(IOBuffer(), Int[])
Base.unsafe_write(io::RecIO, p::Ptr{UInt8}, n::UInt) = (push!(io.sizes, Int(n)); unsafe_write(io.buf, p, n))
Base.write(io::RecIO, b::UInt8) = (push!(io.sizes, 1); write(io.buf, b))

function values_to_show()
    A = [sin(i * j) for i in 1:4, j in 1:4]
    big1 = [sin(i * j) for i in 1:120, j in 1:90]
    circ = Any[1]; push!(circ, circ)
    dcirc = Dict{Any,Any}(); dcirc[:self] = dcirc
    n = Node(1); n.next = n
    undefv = Vector{Any}(undef, 3); undefv[2] = "x"
    undefm = Matrix{String}(undef, 2, 2); undefm[1, 2] = "a"
    d100 = Dict(i => string(i)^3 for i in 1:100)
    vals = Any[
        # arrays
        A, big1, [1.0, 2.5, NaN, Inf, -0.0], [1, 2, 3], collect(1:300), ["a", "b\n\"c", "αβγ"], Any[1, "a", :b, nothing, missing, 2.0, [1, 2], (1, 2)],
        Union{Missing,Int}[1, missing, 3], Int[], zeros(0, 3), zeros(3, 0), fill(1), fill("x"), reshape(collect(1:24), 2, 3, 4), reshape(collect(1:6000), 10, 20, 30),
        reshape(collect(1:16), 2, 2, 2, 2), trues(3), falses(2, 3), 1:10, 1.0:0.5:3.0, range(0, 1, length = 5), LinRange(0, 1, 4), Base.OneTo(4), 10:-2:1,
        view(A, 1:2, :), view(A, :, 1), A', transpose(A), Diagonal([1, 2, 3]), UpperTriangular(A), Symmetric(A), I(2),
        undefv, undefm, circ, [[1, 2], [3]], [[1.0 2.0], [3.0 4.0]], [(1, 2), (3, 4)], [1 => 2, 3 => 4], [:a, :b], ['a', 'b'], ['a' 'b'; 'c' 'd'],
        [1 // 2, 3 // 4], [1 + 2im 3.0 - 1im], [1.5 + 2im, 0.5im], BigInt[1, big(2)^100], BigFloat[1.5], [nothing, 1], [nothing, nothing], [missing],
        ["a" "bb"; "ccc" "d"], Any[1 "a"; :b 2.0], [Foo(1, "x"), Foo(2, "y")], [Foo(1, "x") Foo(2, "y")], Float32[1.5, 2.5], Int8[1, 2], UInt8[0x01, 0xff], [true, false],
        [Int, Float64], [Vector{Int}, Dict{Symbol,Any}], Any[Int, 1], [1:2, 3:4], [Set([1]), Set([2])], [Dict(1 => 2)], [(a = 1,), (a = 2,)], [Sized()], [Sized() Sized()],
        [Styled("red")], [Styled("r1") Styled("r2")], [Multi(2), Multi(3)], [Multi(2) Multi(3)], Any[A, A], Any[[1 2; 3 4]], [x -> x, sin][2:2], [sin, cos],
        collect("hello"), codeunits("abc"), Vector{Vector{Int}}(), Array{Int,3}(undef, 0, 2, 2), [1.0f0 2.0f0], rand(MersenneTwisterStub(), 2), 
        # dicts and sets
        Dict(:a => 1, :b => 2), Dict(:a => 1, :b => [1, 2]), Dict{String,Any}("x" => 1, "y" => "z"), Dict{Int,Int}(), Dict{Any,Any}(), d100, IdDict(:a => 1),
        Base.ImmutableDict(:a => 1), pairs((a = 1, b = 2)), keys(Dict(:a => 1)), values(Dict(:a => [1, 2])), keys(d100), values(d100), dcirc, Dict(1 => Dict(2 => Dict(3 => 4))),
        Dict("a" => Sized()), Dict(Sized() => 1), Dict(:k => Styled("s")), Dict(Foo(1, "a") => Foo(2, "b")), Dict(1.5 => 2.5f0), Dict('a' => "b"),
        Set([1, 2, 3]), Set{Any}(), Set(["a"]), Set(1:100), Set([Sized()]), Set(Any[1, "a"]), BitSet([1, 5, 9]), BitSet(), Set{Int}(), Set([Set([1])]),
        # tuples, named tuples, pairs
        (), (1,), (1, 2.0, "three"), ((1, 2), (3,)), (1, (2, (3, (4,)))), (a = 1,), (a = 1, b = "x", c = 2.0), NamedTuple(), NamedTuple{(:a,),Tuple{Any}}((1,)),
        (a = (b = 1,), c = [1, 2]), 1 => 2, :a => "b", (1 => 2) => 3, 1 => (2 => 3), Pair{Any,Any}(1, 2), "a" => [1, 2], (Sized(), Sized()), (a = Sized(),), Sized() => Sized(),
        (Styled("x"), 1), ntuple(identity, 40), (nothing, missing), (Int, Float64), (sin, cos), ('a', "b", :c), (1.5f0, 0x01, Int8(2)), (1:2, [1, 2]),
        # types
        Int, Vector{Int}, Matrix{Float64}, Dict{Symbol,Any}, Union{Missing,Int}, Vector{<:Real}, Array{T,2} where {T}, Tuple{Int,Vararg{String}}, NamedTuple{(:a, :b),Tuple{Int,String}},
        typeof(sin), Type{Int}, Union{}, DataType, UnionAll, Val{:a}, StridedVector, DenseVector{Int}, Vector, VecOrMat{Float64}, Base.RefValue{Int}, Tuple{}, Tuple, NTuple{3,Int},
        Union{Int,String,Nothing}, Array{Union{Missing,Float64},2}, Dict{K,V} where {K<:Integer,V}, Foo, Par{Int}, Par, typeof(Foo), Function, typeof(+), Type, Type{<:Integer},
        AbstractVector{<:AbstractVector{Int}}, Ref{Vector{T}} where {T<:Real}, Union{Vector{Int},Matrix{Int}}, StridedVecOrMat{Float64}, IOContext{IOBuffer}, Base.IOStream,
        Vector{Tuple{Int,String}}, typeof(view(A, 1:2, :)), typeof(A'), Core.TypeofBottom, Any, Union{Nothing,T} where {T}, Tuple{Vararg{Int}}, Val{1.5}, Val{(1, 2)},
        Base.Generator{UnitRange{Int},typeof(sin)}, typeof(pairs((a = 1,))), LinearAlgebra.Adjoint, Complex{Float64}, ComplexF64, Rational{Int}, BitVector, UInt, Cint, String, Symbol,
        # default show
        Foo(1, "x"), n, Par(1, [2, 3]), Par("a", ["b"]), reinterpret(P8, 0x12), Some(1), Ref(1), Ref([1, 2]), Base.Pairs, Par(Foo(1, "x"), Foo[]), Par(Sized(), [Sized()]),
        # not routed (must not change either)
        1, 1.5, 1.5f0, "str", :sym, 'c', nothing, missing, sin, :(a + b), r"abc", 0x1f, big(2)^100, 3 + 4im, 1 // 2, Text("txt"), HTML("<b>"), true, Int32(5), pi, MIME"text/plain"(),
        v"1.2.3", Base.UUID(0), devnull, IOBuffer(), stdin isa Any, Cmd(`ls`), 1:0, typemax(Int), -0.0, 1e100, NaN32, "", " ", "a\tb", SubString("hello", 2, 3),
        Good(), [Good(), Good()],
    ]
    return vals
end
MersenneTwisterStub() = nothing
Base.rand(::Nothing, n::Int) = [i / 7 for i in 1:n]

const CONTEXTS = Any[
    (), (:limit => true,), (:compact => true,), (:compact => false,), (:limit => true, :displaysize => (10, 40)), (:limit => true, :displaysize => (4, 20)),
    (:color => true,), (:limit => true, :color => true), (:typeinfo => Any,), (:module => Base,), (:limit => true, :compact => true, :module => Main),
]
ctx(io, c) = isempty(c) ? io : IOContext(io, c...)
ctxt(io, c, x) = IOContext(io, c..., :typeinfo => typeof(x))

function run_all()
    vals = values_to_show()
    step = parse(Int, get(ENV, "EQ_STEP", "1"))
    mime = MIME"text/plain"()
    ncase = 0
    for (vi, x) in enumerate(vals)
        vi % step == 0 || continue
        for (ci, c) in enumerate(CONTEXTS)
            for (oi, op) in enumerate((
                    io -> show(ctx(io, c), x), io -> show(ctx(io, c), mime, x), io -> print(ctx(io, c), x),
                    io -> show(ctxt(io, c, x), x)))
                ncase += 1
                # 1) directly to stdout (file, pipe or terminal)
                print(stdout, "\n#", vi, ".", ci, ".", oi, " ")
                try
                    op(stdout)
                catch e
                    print(stdout, "!!", typeof(e))
                end
                # 2) to in-memory sinks; print what arrived
                (ci <= 2 || vi % 7 == 0) || continue
                b = IOBuffer(); op(b); s1 = String(take!(b))
                b = IOBuffer(); op(IOContext(b)); s2 = String(take!(b))
                r = RecIO(); op(r); s3 = String(take!(r.buf))
                pb = PipeBuffer(); op(pb); s4 = read(pb, String)
                vb = IOBuffer(UInt8[]; write = true, read = true); op(vb); s5 = String(take!(vb))
                print(stdout, "\n  buf:", repr(s1), s1 == s2 ? "" : "\n  ctxbuf:" * repr(s2), s1 == s3 ? "" : "\n  rec:" * repr(s3),
                      s1 == s4 ? "" : "\n  pipebuf:" * repr(s4), s1 == s5 ? "" : "\n  vecbuf:" * repr(s5), "\n  recsizes:", hash(r.sizes), " ", length(r.sizes))
            end
        end
    end
    println(stdout, "\n## cases: ", ncase)
end

function run_misc()
    A = [sin(i * j) for i in 1:4, j in 1:4]
    println(stdout, "\n## misc")
    x = [1.0 2.0; 3.0 4.0]
    @show x
    @show (1, 2) Dict(:a => 1) Vector{Int}
    display(x); display(Dict(:a => 1)); display((1, 2)); display(Int); display(Set([1])); display(1:3); display("s"); display(Foo(1, "x")); display([Sized()])
    println(stdout, (1, 2.0, "three")); println(stdout, 1.0, 1f0, big(2)^100, 3 + 4im); println(stdout, [1, 2], (3, 4), :s, 'c', nothing, missing, Int32(1), 0x1f)
    print(stdout, "a", 1, [1, 2], (a = 1,), Int, '\n')
    println(stdout, repr(A), " ", repr(mime_plain(), A), " ", string(A), " ", string((1, 2)), " ", repr(Dict(1 => 2)), " ", repr(Int => String), " ", string(Vector{Int}))
    println(stdout, sprint(show, A; context = :compact => true), sprint(show, mime_plain(), A; context = (:limit => true, :displaysize => (5, 30))))
    println(stdout, summary(A), " ", summary(Dict(1 => 2)), " ", summary(Set([1])), " ", summary(1:3), " ", summary(view(A, 1:2, :)))
    Base.print_matrix(stdout, A); println(stdout); Base.print_matrix(IOContext(stdout, :limit => true, :displaysize => (6, 30)), A, "[", ", ", "]"); println(stdout)
    Base.print_array(stdout, A); println(stdout); Base.show_vector(stdout, [1, 2, 3]); println(stdout); Base.show_vector(stdout, (1, 2), '{', '}'); println(stdout)
    Base.show_delim_array(stdout, [1, 2], '<', ';', '>', false); println(stdout); Base.showarg(stdout, A, true); println(stdout)
    Base.show_default(stdout, Foo(1, "x")); println(stdout); Base.show_default(IOContext(stdout, :compact => true), 1 => 2.5); println(stdout)
    showerror(stdout, MethodError(sin, ("a", [1, 2]))); println(stdout); showerror(stdout, BoundsError([1, 2], 5)); println(stdout)
    showerror(stdout, TypeError(:f, "ctx", Vector{Int}, 1)); println(stdout); showerror(stdout, DimensionMismatch("x")); println(stdout); showerror(stdout, KeyError((1, 2))); println(stdout)
    try; convert(Vector{Int}, "a"); catch e; showerror(stdout, e); println(stdout); end
    @printf(stdout, "%d %s %5.2f %s\n", 1, [1, 2], 2.5, (1, 2)); println(stdout, "$(A) $((1,2)) $(Int) $(Dict(1=>2))")
    show(stdout, mime_plain(), sin); println(stdout); show(stdout, mime_plain(), Foo); println(stdout); show(stdout, mime_plain(), methods(Foo)); println(stdout)
    dump(stdout, Foo(1, "x")); dump(stdout, (1, [1, 2])); dump(stdout, Dict(:a => 1); maxdepth = 1)
    show(stdout, mime_plain(), ((1, 2), [3, 4], Dict(5 => 6))); println(stdout); show(stdout, mime_plain(), (a = [1, 2], b = Int)); println(stdout)
    show(stdout, mime_plain(), :a => [1 2; 3 4]); println(stdout); show(stdout, mime_plain(), Foo(1, "x")); println(stdout)
    join(stdout, [[1, 2], (3, 4)], " | "); println(stdout); print(stdout, Any[]); println(stdout); println(stdout, typeof(stdout) === typeof(stdout))
    write(stdout, "raw\n"); print(stdout, 'c', "s", :sym, 1, 2.0, '\n')
    # an error in the middle of printing keeps what was printed before it
    for v in Any[[Good(), Bad(), Good()], (Good(), Bad()), Dict(1 => Bad()), [Good() Bad()], Set([Bad()]), (a = Good(), b = Bad()), Good() => Bad(), Par(Good(), [Good()]), Par(Bad(), Bad[])]
        for f in (show, (io, v) -> show(io, mime_plain(), v), print)
            print(stdout, "\n#err ")
            try; f(stdout, v); catch e; print(stdout, " -> ", typeof(e)); end
            b = IOBuffer(); try; f(b, v); catch e; print(b, " -> ", typeof(e)); end; print(stdout, " | ", String(take!(b)))
            r = RecIO(); try; f(r, v); catch e; print(r, " -> ", typeof(e)); end; print(stdout, " | ", String(take!(r.buf)))
        end
    end
    # large output (more than one chunk)
    println(stdout, "\n## large")
    bigv = collect(1:30000); show(stdout, bigv); println(stdout); print(stdout, [sin(i * j) for i in 1:150, j in 1:150]); println(stdout)
    show(stdout, mime_plain(), [sin(i * j) for i in 1:400, j in 1:12]); println(stdout); show(stdout, Dict(i => i^2 for i in 1:8000)); println(stdout)
    show(stdout, mime_plain(), Dict(i => string(i) for i in 1:6000)); println(stdout); show(stdout, mime_plain(), Set(1:20000)); println(stdout)
    show(stdout, ntuple(i -> i * 1.5, 300)); println(stdout); show(stdout, mime_plain(), reshape(collect(1:40000), 20, 20, 100)); println(stdout)
    show(stdout, ["x"^100000, "y"^70000, "z"]); println(stdout); show(stdout, [collect(1:20000), collect(1:20000)]); println(stdout)
    # annotated output keeps its annotations
    aio = Base.AnnotatedIOBuffer(); as = Base.AnnotatedString("abc", [(region = 1:2, label = :face, value = :red)])
    print(aio, as); show(aio, [1, 2]); print(aio, (as, 1)); show(aio, mime_plain(), Dict(1 => 2)); println(stdout, repr(read(seekstart(aio), Base.AnnotatedString)))
    println(stdout, "## done ", typeof(stdout), " ", displaysize(stdout), " ", get(stdout, :color, false))
end
mime_plain() = MIME"text/plain"()

run_all()
run_misc()
