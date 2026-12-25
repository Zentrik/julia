using Base.StackTraces, Serialization, Test
maps() = [(parse(UInt, split(split(l)[1], '-')[1], base=16), parse(UInt, split(split(l)[1], '-')[2], base=16), length(split(l)) >= 6 ? split(l)[6] : "anon") for l in eachline("/proc/self/maps")]
function whichlib(m, p::UInt)
    for (lo, hi, name) in m
        lo <= p < hi && return basename(name)
    end
    return "?"
end
function check(name, bt)
    m = maps()
    a = stacktrace(bt); full = stacktrace(bt, true)
    b = filter(fr -> !fr.from_c, full)
    same = a == b && length(a) == length(b) && all(i -> a[i].linfo === b[i].linfo && a[i].pointer == b[i].pointer && a[i].pc == b[i].pc, eachindex(a))
    libs = Dict{String,Int}()
    for fr in a; l = whichlib(m, UInt(fr.pointer)); libs[l] = get(libs, l, 0) + 1; end
    wr = Dict{String,Int}()   # wrapper-like frames: from_c with a CodeInstance
    for fr in full; fr.from_c && fr.linfo isa Core.CodeInstance || continue; l = whichlib(m, UInt(fr.pointer)); wr[l] = get(wr, l, 0) + 1; end
    println(rpad(name, 16), same ? "ok   " : "FAIL ", " julia=", length(a), " all=", length(full), " julia frames by file: ", sort(collect(libs)), " wrapper frames by file: ", sort(collect(wr)))
    same || (foreach(println, a); println("--"); foreach(println, b))
end
struct MyT; x::Int; end
const sbt = Ref{Any}()
Serialization.serialize(s::AbstractSerializer, m::MyT) = (sbt[] = backtrace(); nothing)
serialize(IOBuffer(), Any[MyT(1)])
check("serialization", sbt[])
serialize(IOBuffer(), Dict{Any,Any}(1 => (MyT(1), 2)))
check("serialization2", sbt[])
# Test stdlib: an error inside @test is caught by Test's code
ts = Test.DefaultTestSet("x")
r = try; @testset "inner" begin; sbt[] = backtrace(); end; catch; end
check("testset", sbt[])
r = Ref{Any}()
Test.@test (r[] = backtrace(); true)
check("at_test", r[])
