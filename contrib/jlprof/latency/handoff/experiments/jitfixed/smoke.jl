# Dynamic calls through invoke wrappers of many calling conventions; every result is checked.
struct P; a::Int; b::Float64; end
struct Q; a::Int; b::Any; end
mutable struct M; x::Int; end
struct E end
f1(x::Int) = x + 1
f2(x::Float64) = x * 2
f3(x::Int, y::Float64) = x + y
f4(p::P) = p.a + p.b
f5(p::P) = P(p.b > 0 ? 1 : 2, p.a)
f6(q::Q) = q.b
f7(m::M) = (m.x += 1; m)
f8(x::Int) = x > 0 ? x : nothing
f9(x) = x
f10(x::Int) = error("no $x")
f11(x::Int) = nothing
f12(x::Int8) = x
f13(t::Tuple{Int,Int}) = t[1] + t[2]
f14(::Type{Int}, x::Int) = x
f15(x::Bool) = !x
f16(x::Symbol) = x
f17(x::Int, ys::Int...) = x + sum(ys)
f18(x::UInt8, y::Int16, z::Float32) = (x, y, z)
f19(x::Vector{Int}) = length(x)
f20(q::Q) = Q(q.a + 1, q.b)
f21(x::Int) = x > 0 ? x : 1.5
f22(x::Int) = (x, "s")
f23(x::Char) = x
f24(x::Nothing) = 1
f25(x::Int128) = x + 1
f26(e::E) = e
f27(x::Int, e::E, y::Int) = x - y
f28(x::Float32) = x
f29(a::Int, b::Int, c::Int, d::Int, e::Int) = a + b + c + d + e
f30(s::String) = sizeof(s)
k2(f, x::Int) = x + 1            # `f` is not called: not specialized on its type
k3(T::Type, x::Int) = x + 2
k4(@nospecialize(a), x::Int) = x + 3
const calls = Any[
    (f1, (1,), 2), (f2, (1.5,), 3.0), (f3, (1, 2.0), 3.0), (f4, (P(1, 2.0),), 3.0),
    (f5, (P(1, 2.0),), P(1, 1.0)), (f6, (Q(1, "x"),), "x"), (f8, (1,), 1), (f8, (-1,), nothing),
    (f9, (7,), 7), (f9, ("s",), "s"), (f9, (2.5,), 2.5), (f9, (P(3, 4.0),), P(3, 4.0)),
    (f11, (1,), nothing), (f12, (Int8(3),), Int8(3)), (f13, ((1, 2),), 3), (f14, (Int, 5), 5),
    (f15, (true,), false), (f16, (:a,), :a), (f17, (1, 2, 3), 6), (f17, (1,), 1),
    (f18, (0x01, Int16(2), 3f0), (0x01, Int16(2), 3f0)), (f19, ([1, 2, 3],), 3),
    (f21, (1,), 1), (f21, (-1,), 1.5), (f22, (4,), (4, "s")), (f23, ('c',), 'c'),
    (f24, (nothing,), 1), (f25, (Int128(1),), Int128(2)), (f26, (E(),), E()),
    (f27, (5, E(), 3), 2), (f28, (1f0,), 1f0), (f29, (1, 2, 3, 4, 5), 15), (f30, ("abc",), 3),
    (k2, (sin, 1), 2), (k2, (cos, 2), 3), (k2, (tan, 3), 4), (k3, (Int, 1), 3), (k3, (Float64, 1), 3),
    (k3, (Vector{Int}, 1), 3), (k4, (1, 1), 4), (k4, ("s", 1), 4), (k4, (:s, 1), 4),
]
function runall(calls)
    n = 0
    for (f, args, want) in calls
        got = f(args...)
        (got === want || isequal(got, want)) || error("wrong result from $f$args: $got")
        n += 1
    end
    return n
end
n = 0
for rep in 1:3
    global n += runall(calls)
    rep == 1 && GC.gc()
end
q = f20(Base.inferencebarrier(Q(1, "y"))); (q.a == 2 && q.b == "y") || error("f20")
m = M(1); f7(Base.inferencebarrier(m)) === m || error("f7"); m.x == 2 || error("f7 value")
# a function that throws, and its frame in the backtrace
try
    Base.inferencebarrier(f10)(3)
    error("f10 returned")
catch e
    e isa ErrorException && e.msg == "no 3" || rethrow()
    any(fr -> fr.func === :f10, stacktrace(catch_backtrace())) || error("f10 is not in the backtrace")
end
# other ways into compiled code
invoke(f1, Tuple{Int}, 1) == 2 || error("invoke")
Base.invokelatest(f3, 1, 2.0) == 3.0 || error("invokelatest")
fetch(@async f1(Base.inferencebarrier(2))) == 3 || error("task")
ccall(@cfunction(f1, Int, (Int,)), Int, (Int,), 4) == 5 || error("cfunction")
oc = Base.Experimental.@opaque (x::Int) -> x + 10
Base.inferencebarrier(oc)(1) == 11 || error("opaque closure")
map(Base.inferencebarrier(f1), [1, 2]) == [2, 3] || error("map")
code_native(devnull, f1, (Int,)); code_llvm(devnull, f3, (Int, Float64))
# many new functions compiled from several threads at once
gs = [@eval $(Symbol(:g, i))(x::Int) = x + $i for i in 1:200]
hs = [@eval $(Symbol(:h, i))(x::Float64, y::Int) = x + y + $i for i in 1:200]
acc = zeros(Int, 200)
Threads.@threads for i in 1:200
    acc[i] = Base.invokelatest(gs[i], 1) + Int(Base.invokelatest(hs[i], 1.0, 1))
end
acc == [2i + 3 for i in 1:200] || error("threads")
println("smoke ok: ", n, " calls, ", Threads.nthreads(), " threads")
