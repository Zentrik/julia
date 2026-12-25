# nested exceptions: current_exceptions / catch_stack display ("caused by")
lvl3() = throw(KeyError(:missing))
function lvl2()
    try
        lvl3()
    catch
        error("while handling in lvl2")
    end
end
function lvl1()
    try
        lvl2()
    catch e
        try
            rethrow()
        catch
            sqrt(-1.0)
        end
    end
end
try
    lvl1()
catch
    st = current_exceptions()
    println("n exceptions: ", length(st))
    show(stdout, MIME"text/plain"(), st); println()
    Base.display_error(stdout, st)
    Base.display_error(stdout, Base.scrub_repl_backtrace(st))
    for (e, bt) in st
        showerror(stdout, e, bt); println()
        showerror(stdout, e, stacktrace(bt)); println()
        Base.show_backtrace(stdout, bt); println()
    end
    @error "logged" exception=(st[end].exception, st[end].backtrace)
    @error "logged stack" exception=st
end
lvl1()
