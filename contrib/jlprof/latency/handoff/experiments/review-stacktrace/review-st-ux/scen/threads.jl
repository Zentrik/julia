work(i) = i == 3 ? throw(DivideError()) : i
try
    Threads.@threads for i in 1:4
        work(i)
    end
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
c = Channel{Int}(1)
t = Threads.@spawn (put!(c, 1); work(3))
take!(c)
try
    fetch(t)
catch e
    showerror(stdout, e, catch_backtrace()); println()
    println(sprint(showerror, e))
end
errormonitor(@async work(3)); yield(); sleep(0.2)
