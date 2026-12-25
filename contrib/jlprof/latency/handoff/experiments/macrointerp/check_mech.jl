# Which macro expanders ran in the interpreter? Prints one line per case.
const INTERP = unsafe_load(cglobal(:jl_fptr_interpret_call_addr, Ptr{Cvoid}))
function state(f)
    out = String[]
    for m in methods(f)
        cis = Core.CodeInstance[]
        if isdefined(m, :unspecialized)
            mi = m.unspecialized
            if isdefined(mi, :cache)
                ci = mi.cache
                while true; push!(cis, ci); isdefined(ci, :next) || break; ci = ci.next; end
            end
        end
        for mi in Base.specializations(m)
            isdefined(mi, :cache) || continue
            ci = mi.cache
            while true; push!(cis, ci); isdefined(ci, :next) || break; ci = ci.next; end
        end
        k = String[]
        for ci in cis
            ci.invoke == C_NULL && continue
            push!(k, ci.invoke == INTERP ? "interpreted" : "native")
        end
        push!(out, isempty(k) ? "no code" : join(unique(k), "+"))
    end
    join(out, " | ")
end
macro plain(x); esc(x); end
macro withloop(xs...); ex = Expr(:tuple); for x in xs; push!(ex.args, esc(x)); end; ex; end
macro withccall(x); ccall(:jl_gc_safepoint, Cvoid, ()); esc(x); end
macro forced(x); Base.Experimental.@force_compile; esc(x); end
function var"@sparam"(__source__::LineNumberNode, __module__::Module, x::T) where {T}; QuoteNode(T); end
macro precompiled(x); esc(x); end
module MinMod
    Base.Experimental.@compiler_options compile=min
    macro m(x); esc(x); end
end
macro closure(xs...); Expr(:tuple, map(x -> esc(x), xs)...); end
macro kw(x, opt=1); esc(x); end
precompile(var"@precompiled", (LineNumberNode, Module, Int))
x = 1
@plain x; @withloop x x; @withccall x; @forced x; @sparam x; @sparam 1; @precompiled 1; MinMod.@m x; @closure x x; @kw x
macroexpand(Main, :(@assert x > 0)); macroexpand(Main, :(@view a[1:2]))
for (n, f) in ("@plain" => var"@plain", "@withloop" => var"@withloop", "@withccall" => var"@withccall", "@forced" => var"@forced",
               "@sparam" => var"@sparam", "@precompiled" => var"@precompiled", "MinMod.@m" => MinMod.var"@m", "@closure" => var"@closure",
               "@kw" => var"@kw", "@assert" => var"@assert", "@view" => var"@view", "@enum (not used)" => var"@enum")
    println(rpad(n, 20), state(f))
end
println("values: ", (@plain x), " ", (@withloop x x), " ", (@sparam x), " ", (@sparam 1), " ", (@closure x x), " ", (@kw x))
println("compile_enabled=", Base.JLOptions().compile_enabled, " malloc_log=", Base.JLOptions().malloc_log)
# ---- the hotness rule: an expander call that takes many backward branches gets compiled ----
macro hot(n); s = 0; i = 0; while i < n; i += 1; s += i; end; s; end
macro hottry(n); s = 0; for i in 1:n; try; s += i; isodd(i) && error("x"); catch; s += 1; end; end; s; end
macro hotthrow(n); s = 0; for i in 1:n; s += i; end; n > 3000 && error("thrown after the loop"); s; end
function var"@sparamhot"(__source__::LineNumberNode, __module__::Module, n::T) where {T}; s = 0; for i in 1:n; s += i; end; (s, T); end
module MinMod2
    Base.Experimental.@compiler_options compile=min
    macro hot(n); s = 0; i = 0; while i < n; i += 1; s += i; end; s; end
end
ex(m, n) = macroexpand(Main, Expr(:macrocall, m, LineNumberNode(1, :none), n); recursive=false)
hm = Symbol("@hot")
println("@hot: ", state(var"@hot"))
r1 = ex(hm, 500);  println("@hot after a call with 500 iterations:  ", state(var"@hot"), "  value ", r1)
r2 = ex(hm, 5000); println("@hot after a call with 5000 iterations: ", state(var"@hot"), "  value ", r2)
r3 = ex(hm, 5000); r4 = ex(hm, 500); println("@hot later calls: ", state(var"@hot"), "  values ", r3, " ", r4, " ok=", (r1, r2) == (r4, r3) == (125250, 12502500))
t1 = ex(Symbol("@hottry"), 400); t2 = ex(Symbol("@hottry"), 4000); t3 = ex(Symbol("@hottry"), 4000)
println("@hottry: ", state(var"@hottry"), "  values ", t1, " ", t2, " ", t3, " ok=", t2 == t3 == sum(1:4000) + 2000)
e1 = try ex(Symbol("@hotthrow"), 5000) catch e; e isa ErrorException ? e.msg : e; end
println("@hotthrow after a call that throws: ", state(var"@hotthrow"), "  ", e1)
e2 = ex(Symbol("@hotthrow"), 2500); println("@hotthrow after a call that returns: ", state(var"@hotthrow"), "  value ", e2, " ok=", e2 == sum(1:2500))
s1 = ex(Symbol("@sparamhot"), 5000); s2 = ex(Symbol("@sparamhot"), 5000); println("@sparamhot: ", state(var"@sparamhot"), "  ", s1, " ", s2)
m1 = macroexpand(Main, Expr(:macrocall, Expr(:., :MinMod2, QuoteNode(Symbol("@hot"))), LineNumberNode(1, :none), 5000); recursive=false)
m2 = macroexpand(Main, Expr(:macrocall, Expr(:., :MinMod2, QuoteNode(Symbol("@hot"))), LineNumberNode(1, :none), 5000); recursive=false)
println("MinMod2.@hot: ", state(MinMod2.var"@hot"), "  values ", m1, " ", m2)
# an error thrown from a compiled hot expander still has a usable backtrace
macro hotboom(n); s = 0; for i in 1:n; s += i; end; n == 7 && error("boom"); s; end
ex(Symbol("@hotboom"), 5000)
try ex(Symbol("@hotboom"), 7) catch e; bt = stacktrace(catch_backtrace()); println("@hotboom: ", state(var"@hotboom"), "  frames: ", join([string(f.func) for f in bt[1:min(end, 4)]], " <- ")); end
