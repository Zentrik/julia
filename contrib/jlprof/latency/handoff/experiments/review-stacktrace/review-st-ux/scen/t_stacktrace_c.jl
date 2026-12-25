f3() = error("x"); f2() = f3(); f1() = f2()
try
    f1()
catch e
    bt = catch_backtrace()
    t1 = @elapsed stacktrace(bt, true)
    println("stacktrace(catch_backtrace(), true)  first call: ", round(t1 * 1000, digits=1), " ms  (", length(bt), " ips)")
end
