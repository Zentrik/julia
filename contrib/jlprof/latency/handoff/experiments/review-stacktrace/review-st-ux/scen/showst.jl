# display of stack traces that include C frames
@noinline g3() = backtrace()
@noinline g2() = g3()
g1() = g2()
bt = g1()
st = stacktrace(bt, true)
show(stdout, MIME"text/plain"(), st); println()
Base.show_backtrace(stdout, st); println()
for f in st
    show(stdout, f); println()
end
println("--- stacktrace(bt)")
show(stdout, MIME"text/plain"(), stacktrace(bt)); println()
Base.show_backtrace(stdout, bt); println()
println("--- lookups of each ip")
for ip in bt
    println(map(f -> (f.func, f.line, f.from_c, f.inlined), StackTraces.lookup(ip)))
end
