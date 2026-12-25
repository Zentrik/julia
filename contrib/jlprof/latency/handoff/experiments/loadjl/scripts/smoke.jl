# Smoke test of the switched-on code paths (B, F, K) before the long build: evaluates the changed
# loader functions of the patched loading.jl into the Base of an unmodified build and loads packages.
# H needs the new field of LoadingCache and G the C function, so those two are not covered here.
const SRC = "/opt/jl/wt/src-loadjl/base/loading.jl"
const NAMES = Set([:load_switches, :load_switch, :_parse_cache_header, :parse_cache_header, :srctext_files,
                   :stale_cachefile, :prefetch_cachefiles, :prefetch_file, :_require_search_from_serialized,
                   :__require, :_tryrequire_from_serialized,
                   :LOAD_SWITCH_H, :LOAD_SWITCH_B, :LOAD_SWITCH_F, :LOAD_SWITCH_K, :LOAD_SWITCHES,
                   :LOAD_GC_ALLOWANCE, :LOAD_PREFETCH_NATIVE])
function defname(ex)
    ex isa Expr || return nothing
    if ex.head === :macrocall
        return defname(ex.args[end])
    elseif ex.head === :const
        return defname(ex.args[1])
    elseif ex.head === :(=) || ex.head === :function
        s = ex.args[1]
        while s isa Expr && s.head in (:call, :where, :(::), :curly, :(.))
            s = s.head === :(.) ? s.args[end] : s.args[1]
        end
        s isa QuoteNode && (s = s.value)
        return s isa Symbol ? s : nothing
    end
    return nothing
end
top = Meta.parseall(read(SRC, String); filename=SRC)
n = 0
for ex in top.args
    nm = defname(ex)
    nm in NAMES || continue
    Core.eval(Base, ex)
    global n += 1
end
println("evaluated ", n, " definitions")
Base._require_world_age[] = Base.get_world_counter()
Base.LOAD_SWITCHES[] = -1
println("switches: ", Base.load_switches(), "  native prefetch: ", Base.LOAD_PREFETCH_NATIVE[])
t = @elapsed Core.eval(Main, Meta.parse("using " * ARGS[1]))
println("loaded ", ARGS[1], " in ", round(t, digits=2), " s; modules: ", length(Base.loaded_modules))
# a second, nested-style use of the public entry points
@assert Base.isprecompiled(Base.PkgId(Base.UUID("44cfe95a-1eb2-52ea-b672-e2afdf69b78f"), "Pkg")) isa Bool
println("stale_cachefile direct: ", let p = Base.pkgorigins[Base.PkgId(getfield(Main, Symbol(split(ARGS[1], ",")[1])))]
    r = Base.stale_cachefile(p.path, p.cachepath)
    r === true ? "stale" : "fresh, $(length(r[1])) deps"
end)
println("SMOKE OK")
