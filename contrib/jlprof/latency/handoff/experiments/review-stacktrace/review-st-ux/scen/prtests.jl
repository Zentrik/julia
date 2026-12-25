using Test, Serialization, Base.StackTraces
@testset "added tests" begin
    # Leaving the C functions out gives the frames that remain after filtering them out of a full trace
    let bt = backtrace()
        @test stacktrace(bt) == filter(frame -> !frame.from_c, stacktrace(bt, true))
    end
    let ctestptr = cglobal((:ctest, "libccalltest")),
        ctest = StackTraces.lookup(ctestptr)
        # a lookup that skips C frames marks the frame and does not read the library's debug info
        skipped = StackTraces.lookup(ctestptr, true)
        @test length(skipped) == 1
        @test skipped[1].from_c
        @test skipped[1].pointer === UInt64(ctestptr)
    end
end
