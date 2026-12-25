const CNT = Ref(0)
@noinline body(io::IO, x) = (CNT[] += x[1] + (io isa IOContext ? 1 : 0); nothing)
@noinline slow(@nospecialize(f), @nospecialize(io::IO), @nospecialize(args...)) = (f(io, args...); nothing)
@inline function via(f::F, @nospecialize(io::IO), @nospecialize(args...)) where {F}
    if io isa IOContext{IOBuffer}
        f(io, args...)
    elseif io isa IOBuffer
        f(IOContext{IOBuffer}(io, Base.ImmutableDict{Symbol,Any}()), args...)
    else
        slow(f, io, args...)
    end
    return nothing
end
Base.@nospecializeinfer stubN(@nospecialize(io::IO), x::Tuple) = via(body, io, x)
Base.@nospecializeinfer @inline stubI(@nospecialize(io::IO), x::Tuple) = via(body, io, x)
function callerN(buf, xs)
    io = IOContext(buf, :compact => true)
    for x in xs; stubN(io, x); end
end
function callerI(buf, xs)
    io = IOContext(buf, :compact => true)
    for x in xs; stubI(io, x); end
end
function callerD(buf, xs)  # direct, as today
    io = IOContext(buf, :compact => true)
    for x in xs; body(io, x); end
end
xs = [(i, 1.5) for i in 1:1000]
for (name, sink) in (("IOBuffer", IOBuffer()), ("file", open(tempname(), "w")))
    callerN(sink, xs); callerI(sink, xs); callerD(sink, xs)
    println(name, ": bytes allocated  direct ", @allocated(callerD(sink, xs)), "  stub not inlined ", @allocated(callerN(sink, xs)), "  stub inlined ", @allocated(callerI(sink, xs)))
    tD = minimum(@elapsed(callerD(sink, xs)) for _ in 1:200); tN = minimum(@elapsed(callerN(sink, xs)) for _ in 1:200); tI = minimum(@elapsed(callerI(sink, xs)) for _ in 1:200)
    println(name, ": ns per call  direct ", round(tD * 1e6, digits = 2), "  stub not inlined ", round(tN * 1e6, digits = 2), "  stub inlined ", round(tI * 1e6, digits = 2))
end
for m in (stubN, stubI), mi in Base.specializations(only(methods(m))); println(mi); end
