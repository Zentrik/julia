using Test
import Base.StackTraces
let ctestptr = cglobal((:ctest, "libccalltest")),
    ctest = StackTraces.lookup(ctestptr)
    @test ctest[1].func === :ctest
    skipped = StackTraces.lookup(ctestptr, true)
    @test length(skipped) == 1
    @test skipped[1].from_c
    @test skipped[1].pointer === UInt64(ctestptr)
    # proposed: the name is not looked up
    @test skipped[1].func === Symbol("")
    @test skipped == [StackTraces.UNKNOWN]
    println("skipped ctest frame: ", (skipped[1].func, skipped[1].file, skipped[1].line, skipped[1].linfo, skipped[1].from_c))
end
# proposed: per-ip comparison, including linfo
let bt = backtrace()
    for ip in bt
        full = filter(frame -> !frame.from_c, StackTraces.lookup(ip))
        skipped = StackTraces.lookup(ip, true)
        @test filter(frame -> !frame.from_c, skipped) == full
        @test map(frame -> frame.linfo, filter(frame -> !frame.from_c, skipped)) == map(frame -> frame.linfo, full)
        isempty(full) && @test all(frame -> frame.from_c, skipped)
    end
end
# proposed: jlcall wrapper of a method compiled into the system image
let mi = only(Base.specializations(only(methods(Base._start)))), ci = mi.cache
    println("ci.invoke=", ci.invoke != C_NULL, " specptr=", ci.specptr != C_NULL)
    wrapper = StackTraces.lookup(ci.invoke)
    body = StackTraces.lookup(ci.specptr)
    println("wrapper full: ", map(f -> (f.func, f.from_c, f.linfo === ci), wrapper))
    println("body full:    ", map(f -> (f.func, f.from_c), body))
    println("wrapper skip: ", map(f -> (f.func, f.file, f.from_c, f.linfo === ci), StackTraces.lookup(ci.invoke, true)))
    println("body skip:    ", map(f -> (f.func, f.from_c), StackTraces.lookup(ci.specptr, true)))
    @test all(frame -> frame.from_c, wrapper)
    @test all(frame -> frame.from_c, StackTraces.lookup(ci.invoke, true))
    @test any(frame -> !frame.from_c && frame.func === :_start, StackTraces.lookup(ci.specptr, true))
    @test StackTraces.lookup(ci.specptr, true) == body
end
