f3() = error("x"); f2() = f3(); f1() = f2()
try
    f1()
catch e
    bt = catch_backtrace()
    t1 = @elapsed redirect_stderr(devnull) do
        @error "failed" exception=(e, bt)
    end
    println("@error exception=(e, bt)  first call: ", round(t1 * 1000, digits=1), " ms")
end
