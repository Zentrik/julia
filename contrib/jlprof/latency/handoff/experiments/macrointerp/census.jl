# Census of macro methods: statements, loops (backward branches), ccall/llvmcall, force_compile.
# usage: julia census.jl [pkg...]   (packages are loaded first; needs the right project)
for p in ARGS
    try
        Base.require(Main, Symbol(p))
    catch e
        println(stderr, "could not load $p: ", sprint(showerror, e)[1:min(end,120)])
    end
end
allmods = Module[]
function walk(m)
    m in allmods && return
    push!(allmods, m)
    for n in names(m; all=true)
        isdefined(m, n) || continue
        v = try getglobal(m, n) catch; continue end
        v isa Module && parentmodule(v) === m && v !== m && walk(v)
    end
end
walk(Core); walk(Base)
for m in Base.loaded_modules_array(); walk(m); end
function attrs(m::Method)
    src = try Base.uncompressed_ir(m) catch; return nothing end
    code = src.code
    loops = false; fcall = false; force = false
    for (i, st) in enumerate(code)
        if st isa Core.GotoNode && st.label <= i; loops = true; end
        if st isa Core.GotoIfNot && st.dest <= i; loops = true; end
        ex = st isa Expr && st.head === :(=) ? st.args[2] : st
        if ex isa Expr
            (ex.head === :foreigncall || ex.head === :cfunction) && (fcall = true)
            if ex.head === :call
                f = ex.args[1]
                f isa GlobalRef && f.name === :llvmcall && (fcall = true)
            end
            ex.head === :meta && :force_compile in ex.args && (force = true)
        end
    end
    (length(code), loops, fcall, force)
end
rows = []
seen = Base.IdSet{Any}()
for mod in allmods, n in names(mod; all=true, imported=false)
    s = String(n); startswith(s, "@") || continue
    isdefined(mod, n) || continue
    f = getglobal(mod, n); f in seen && continue; push!(seen, f)
    for m in methods(f)
        a = attrs(m)
        a === nothing && continue
        push!(rows, (string(m.module), s, a...))
    end
end
n = length(rows)
nl = count(r -> r[4], rows); nf = count(r -> r[5], rows); nfc = count(r -> r[6], rows)
st = sort([r[3] for r in rows])
println("modules=", length(allmods), " macro methods=", n, " with_loop=", nl, " (", round(100nl/n, digits=1), "%) with_ccall=", nf, " force_compile=", nfc)
println("statements: median=", st[cld(n,2)], " p90=", st[cld(9n,10)], " max=", st[end], " sum=", sum(st))
println("statements in methods with loops: ", sum(r[3] for r in rows if r[4]; init=0), "; without: ", sum(r[3] for r in rows if !r[4]; init=0))
if get(ENV, "CENSUS_LIST", "") != ""
    for r in sort(rows, by = r -> -r[3])[1:min(end, 40)]; println("  ", r); end
    println("-- with ccall:"); for r in rows; r[5] && println("  ", r); end
end
