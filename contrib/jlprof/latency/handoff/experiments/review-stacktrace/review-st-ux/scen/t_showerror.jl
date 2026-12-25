f3() = error("x"); f2() = f3(); f1() = f2()
try
    f1()
catch e
    bt = catch_backtrace()
    t1 = @elapsed showerror(devnull, e, bt)            # raw pointers -> process_backtrace -> StackTraces.lookup(ip)
    println("showerror(io, e, catch_backtrace())  first call: ", round(t1 * 1000, digits=1), " ms")
end
