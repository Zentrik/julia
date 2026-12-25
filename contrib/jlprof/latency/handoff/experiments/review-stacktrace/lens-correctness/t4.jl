using Base.StackTraces, Test, Logging
include("t3_common.jl")
mutable struct MyTS <: Test.AbstractTestSet; bt::Any; MyTS(desc; kw...) = new(nothing); end
Test.record(ts::MyTS, t) = (ts.bt = backtrace(); t)
Test.finish(ts::MyTS) = ts
ts = @testset MyTS "x" begin; @test true; end
check("pkgimage_Test", ts.bt)
ts = @testset MyTS "x" begin; @test_throws ErrorException error("x"); end
check("pkgimage_Test2", ts.bt)
struct MyMsg end
const mbt = Ref{Any}()
Base.show(io::IO, ::MIME"text/plain", ::MyMsg) = (mbt[] = backtrace(); print(io, "m"))
Base.show(io::IO, ::MyMsg) = (mbt[] = backtrace(); print(io, "m"))
with_logger(ConsoleLogger(IOBuffer())) do
    @info "hello" x=MyMsg()
end
check("pkgimage_Logging", mbt[])
