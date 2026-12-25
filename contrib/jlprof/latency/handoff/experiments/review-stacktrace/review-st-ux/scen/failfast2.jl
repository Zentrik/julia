using Test
ts = Test.DefaultTestSet("mock")
try
    Test.record(ts, Test.Fail(:test, "1 == 2", nothing, nothing, nothing, LineNumberNode(1, :f), false); print_result = false)
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
f(ts) = Test.record(ts, Test.Fail(:test, "1 == 2", nothing, nothing, nothing, LineNumberNode(1, :f), false))
f(ts)
