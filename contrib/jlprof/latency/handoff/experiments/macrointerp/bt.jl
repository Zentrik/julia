macro boom(x)
    y = helper(x)
    return esc(y)
end
helper(x) = x isa Symbol ? error("boom in helper for $x") : x
f() = @boom 1
println(f())
try
    @eval g() = @boom oops
catch e
    showerror(stdout, e, catch_backtrace()); println()
end
try
    macroexpand(Main, :(@boom oops))
catch e
    showerror(stdout, e, catch_backtrace()); println()
end
st = try macroexpand(Main, :(@boom oops)) catch; stacktrace(catch_backtrace()) end
for fr in st[1:min(end,6)]; println("  frame: func=", fr.func, " file=", basename(String(fr.file)), ":", fr.line, " interp=", fr.from_c ? "C" : (fr.linfo === nothing ? "nolinfo" : typeof(fr.linfo))); end
