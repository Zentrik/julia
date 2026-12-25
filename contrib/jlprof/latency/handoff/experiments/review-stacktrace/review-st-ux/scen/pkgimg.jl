using SkipCPkg
fr(f) = (f.func, replace(String(f.file), r"^.*/compiled/v[0-9.]+/SkipCPkg/[^/]*" => "<PKGIMG>", r"^/opt/jl/(wt/st|build)/" => "<ROOT>/", r"^.*/usr/lib/julia/" => "<LIB>/"), endswith(String(f.file), "stacktraces.jl") ? 0 : f.line, f.from_c, f.inlined, f.linfo === nothing ? nothing : f.linfo isa Core.CodeInstance ? string(f.linfo.def) : string(typeof(f.linfo)))
println("pkgimage loaded from: ", any(l -> occursin("SkipCPkg", l), Base.Libc.Libdl.dllist()) ? "native .so" : "NO NATIVE IMAGE")
println("debug level: ", Base.JLOptions().debug_level)
for (name, g) in ("outer" => () -> SkipCPkg.outer(1), "call4" => () -> SkipCPkg.call4(1), "callva" => () -> SkipCPkg.callva(5), "kw" => () -> SkipCPkg.kw(), "dyn-callable" => () -> SkipCPkg.dyn(SkipCPkg.Callable(1), 1), "dyn-outer" => () -> SkipCPkg.dyn(SkipCPkg.outer, 1))
    try
        g()
    catch
        println("=== ", name)
        st = current_exceptions()
        Base.display_error(stdout, Base.scrub_repl_backtrace(st))
        bt = st[end].backtrace
        a = stacktrace(bt); b = stacktrace(bt, true); c = filter(f -> !f.from_c, b)
        println("stacktrace(bt) == filter(!from_c, stacktrace(bt, true)): ", a == c && length(a) == length(c) && all(i -> a[i].linfo === c[i].linfo, eachindex(a)))
        println("with C frames:")
        foreach(f -> println("   ", fr(f)), b)
    end
end
