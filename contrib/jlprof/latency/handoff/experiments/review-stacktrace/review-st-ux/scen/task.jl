tinner(x) = x == 2 ? error("task fail $x") : x
tbody(x) = (yield(); tinner(x))
try
    fetch(@async tbody(2))
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
try
    @sync begin
        @async tbody(2)
        Threads.@spawn tbody(2)
    end
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
try
    asyncmap(tbody, 1:3)
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
t = Threads.@spawn tbody(2)
wait(t)
