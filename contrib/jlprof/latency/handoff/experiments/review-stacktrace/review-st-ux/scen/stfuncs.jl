# stacktrace() vs stacktrace(true), stacktrace(bt) vs filter(!from_c, stacktrace(bt,true))
fr(f::Base.StackTraces.StackFrame) = (f.func, replace(String(f.file), r"^.*/(usr|src)/" => s"<\1>/", r"^/opt/jl/[^:]*?/(base|stdlib)/" => s"<\1>/"), f.file === Symbol("./stacktraces.jl") || endswith(String(f.file), "stacktraces.jl") ? 0 : f.line, f.from_c, f.inlined, f.linfo === nothing ? nothing : f.linfo isa Core.CodeInstance ? string(f.linfo.def) : string(typeof(f.linfo)))
function chk(name, bt)
    a = stacktrace(bt)
    b = stacktrace(bt, true)
    c = filter(f -> !f.from_c, b)
    same = a == c && length(a) == length(c) && all(i -> fr(a[i]) == fr(c[i]) && a[i].pointer == c[i].pointer && a[i].pc == c[i].pc && a[i].linfo === c[i].linfo && a[i].debuginfo === c[i].debuginfo, eachindex(a))
    println(name, ": nips=", length(bt), " nojl=", length(a), " withc=", length(b), " equal=", same)
    for f in b
        println("   ", fr(f))
    end
    # per-ip comparison of lookup(ip,true) with lookup(ip,false)
    if isdefined(StackTraces, :lookup) && hasmethod(StackTraces.lookup, Tuple{Ptr{Cvoid},Bool})
        bad = 0
        for ip in bt
            x = filter(f -> !f.from_c, StackTraces.lookup(ip, false))
            y = filter(f -> !f.from_c, StackTraces.lookup(ip, true))
            (length(x) == length(y) && all(i -> x[i] == y[i] && x[i].linfo === y[i].linfo && x[i].pc == y[i].pc, eachindex(x))) || (bad += 1)
        end
        println("   per-ip mismatches: ", bad)
    end
end
@noinline deep3() = (chk("backtrace()", backtrace()); stacktrace())
@noinline deep3c() = stacktrace(true)
@noinline deep2(c) = c ? deep3c() : deep3()
deep1(c) = (r = deep2(c); r)
s = deep1(false)
println("stacktrace():"); foreach(f -> println("   ", fr(f)), s)
sc = deep1(true)
println("stacktrace(true):"); foreach(f -> println("   ", fr(f)), sc)
try
    sqrt(-1.0)
catch
    chk("catch_backtrace sysimg", catch_backtrace())
end
using Dates
try
    Date("bad")
catch
    chk("catch_backtrace pkgimg", catch_backtrace())
end
try
    sort!([3,1,2]; lt=(a,b)->error("x"))
catch
    chk("catch_backtrace mixed", catch_backtrace())
end
t = @async (yield(); error("in task"))
try wait(t) catch end
chk("task bt", t.backtrace isa Vector ? t.backtrace : Base.current_exceptions(t)[1].backtrace)
chk("current_exceptions(task)", Base.current_exceptions(t)[1].backtrace)
