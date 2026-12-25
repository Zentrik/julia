using Base.StackTraces
f(x) = (Base.inferencebarrier(g)(x))
@noinline g(x) = map(y -> h(y), Any[x])
@noinline h(x) = backtrace()
bt = f(1)[1]
a = stacktrace(bt)
b = filter(fr -> !fr.from_c, stacktrace(bt, true))
println("equal: ", a == b, " n=", length(a), " total ips=", length(bt))
full = stacktrace(bt, true)
for ip in bt
    ip isa Ptr || continue
    s = StackTraces.lookup(ip, true)
    u = StackTraces.lookup(ip, false)
    if [x.from_c for x in s] != [x.from_c for x in u] || length(s) != length(u)
        println("DIFF from_c at ", ip, " skip=", s, " full=", u)
    end
    if all(x->x.from_c, u)
        println(rpad(string(u[end].func), 40), " | skip: func=", repr(s[end].func), " file=", repr(s[end].file), " line=", s[end].line, " linfo=", typeof(s[end].linfo), " | full linfo=", typeof(u[end].linfo))
    end
end
