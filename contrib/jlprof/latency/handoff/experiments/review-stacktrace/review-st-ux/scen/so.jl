rec1(n) = rec2(n + 1) + 1
rec2(n) = rec1(n + 1) + 1
selfrec(x) = selfrec(x + 1) + 1
try
    selfrec(1)
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
    bt = catch_backtrace()
    println("bt length ", length(bt) > 1000 ? ">1000" : length(bt))
    a = stacktrace(bt); b = filter(f -> !f.from_c, stacktrace(bt, true))
    println("stacktrace equal: ", a == b, " n=", length(a) > 1000 ? ">1000" : length(a))
end
rec1(1)
