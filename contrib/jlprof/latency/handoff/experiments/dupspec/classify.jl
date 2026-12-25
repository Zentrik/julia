# classify.jl MODE OUT.jsonl INPUT...
#
# For every distinct traced signature decide who owns the method and who owns the types.
#
# MODE = env    : run with JULIA_PROJECT of an environment whose images exist. Loads every package of the manifest
#                 (so that every type and every method a worker could have seen exists), INPUT = trace files.
# MODE = clean  : no package is loaded, only what the system image has. INPUT = files with one signature per line
#                 ("Tuple{...}" or a whole trace line). Also reports whether the specialization already exists
#                 with native code, i.e. whether the system image has it.
# MODE = stdlib : like clean, but standard libraries named by a signature are loaded first.
#
# Output: one JSON object per line. The first line describes the root modules.

const MODE = ARGS[1]
const OUT = ARGS[2]
const INPUTS = ARGS[3:end]

# ---------------------------------------------------------------- tiny JSON writer (no packages wanted here)
jstr(s::AbstractString) = sprint() do io
    print(io, '"')
    for c in s
        if c == '"'; print(io, "\\\"")
        elseif c == '\\'; print(io, "\\\\")
        elseif c == '\n'; print(io, "\\n")
        elseif c == '\t'; print(io, "\\t")
        elseif c == '\r'; print(io, "\\r")
        elseif c < ' '; print(io, "\\u", string(UInt16(c), base=16, pad=4))
        else print(io, c) end
    end
    print(io, '"')
end
jval(x::AbstractString) = jstr(x)
jval(x::Symbol) = jstr(String(x))
jval(x::Bool) = x ? "true" : "false"
jval(x::Integer) = string(x)
jval(x::AbstractFloat) = string(x)
jval(::Nothing) = "null"
jval(x::AbstractVector) = "[" * join((jval(y) for y in x), ",") * "]"
jval(x::AbstractDict) = "{" * join((jstr(String(k)) * ":" * jval(v) for (k, v) in x), ",") * "}"
jval(x::NamedTuple) = "{" * join((jstr(String(k)) * ":" * jval(v) for (k, v) in pairs(x)), ",") * "}"

# ---------------------------------------------------------------- load what the mode needs
const loadfail = String[]
if MODE == "env"
    manifest = joinpath(dirname(Base.active_project()), "Manifest.toml")
    man = Base.parsed_toml(manifest)
    for (name, entries) in man["deps"], e in entries
        haskey(e, "uuid") || continue
        id = Base.PkgId(Base.UUID(e["uuid"]), name)
        try
            Base.require(id)
        catch err
            push!(loadfail, name)
            println(stderr, "LOADFAIL ", name, ": ", first(sprint(showerror, err), 300))
        end
    end
end

const STDLIB_DIR = Sys.STDLIB
const STDLIB_NAMES = Set(readdir(STDLIB_DIR))

# the module that statements are evaluated in: every loaded top-level module is visible by its name
const S = Module(:DupspecEval)
const bound = Set{Symbol}()
function bind_loaded!()
    for (id, mod) in Base.loaded_modules
        nm = nameof(mod)
        (nm in (:Main, :Core, :Base) || nm in bound) && continue
        try
            Core.eval(S, :(const $nm = $mod)); push!(bound, nm)
        catch
        end
    end
    if !(:Compiler in bound)
        try; Core.eval(S, :(const Compiler = Base.Compiler)); push!(bound, :Compiler); catch; end
    end
end
bind_loaded!()

# ---------------------------------------------------------------- owners
function rootinfo(root::Module)
    root === Core && return (name="Core", kind="core", insys=true, path="")
    root === Base && return (name="Base", kind="base", insys=true, path="")
    root === Main && return (name="Main", kind="main", insys=false, path="")
    id = Base.PkgId(root)
    insys = Base.in_sysimage(id)
    o = get(Base.pkgorigins, id, nothing)
    path = (o === nothing || o.path === nothing) ? "" : String(o.path)
    isstd = insys || startswith(path, STDLIB_DIR) || (id.uuid === nothing && String(nameof(root)) in STDLIB_NAMES)
    kind = insys ? "sysimg" : isstd ? "stdlib" : (id.uuid === nothing && path == "" ? "nopkg" : "pkg")
    return (name=String(nameof(root)), kind=kind, insys=insys, path=path)
end
const ROOTS = Dict{String,Any}()
function rootname(m::Module)
    r = Base.moduleroot(m)
    # Core.Compiler / Base.Compiler and friends count as Base
    info = rootinfo(r)
    haskey(ROOTS, info.name) || (ROOTS[info.name] = info)
    return info.name
end

function walk!(mods::Set{String}, seen::Base.IdSet{Any}, @nospecialize(x))
    if x isa DataType
        x in seen && return
        push!(seen, x)
        push!(mods, rootname(x.name.module))
        for p in x.parameters
            walk!(mods, seen, p)
        end
    elseif x isa UnionAll
        walk!(mods, seen, x.var.lb); walk!(mods, seen, x.var.ub); walk!(mods, seen, x.body)
    elseif x isa Union
        walk!(mods, seen, x.a); walk!(mods, seen, x.b)
    elseif x isa TypeVar
        walk!(mods, seen, x.lb); walk!(mods, seen, x.ub)
    elseif x isa Core.TypeofVararg
        isdefined(x, :T) && walk!(mods, seen, x.T)
        isdefined(x, :N) && walk!(mods, seen, x.N)
    elseif x isa Module
        push!(mods, rootname(x))
    elseif x isa Symbol || x isa Bool || x isa Char || x isa Core.BuiltinInts || x isa Float64 || x isa Float32 || x isa Float16
        nothing
    elseif x isa Tuple
        for p in x
            walk!(mods, seen, p)
        end
    elseif x isa Core.TypeofBottom
        nothing
    else
        walk!(mods, seen, typeof(x)) # a value used as a type parameter
    end
    return
end

# native code that this session could call right now
function compiled_ci(mi::Core.MethodInstance, world::UInt)
    isdefined(mi, :cache) || return nothing
    ci = mi.cache
    while true
        if ci.owner === nothing && ci.min_world <= world <= ci.max_world &&
           ccall(:jl_is_compiled_codeinst, Cint, (Any,), ci) != 0
            return ci
        end
        isdefined(ci, :next) || break
        ci = ci.next
    end
    return nothing
end
function any_ci(mi::Core.MethodInstance)
    n = 0; ncomp = 0; nstale = 0
    isdefined(mi, :cache) || return (0, 0, 0)
    ci = mi.cache
    while true
        n += 1
        ccall(:jl_is_compiled_codeinst, Cint, (Any,), ci) != 0 && (ncomp += 1)
        ci.max_world != typemax(UInt) && (nstale += 1)
        isdefined(ci, :next) || break
        ci = ci.next
    end
    return (n, ncomp, nstale)
end

methinfo(m::Method) = (mod=string(m.module), root=rootname(m.module), file=String(m.file), line=Int(m.line))

function needed_stdlibs(str::AbstractString)
    # top-level names that are not bound yet but are standard libraries
    r = String[]
    for mt in eachmatch(r"(?<![\w.\"])([A-Z]\w*)\.", str)
        nm = mt.captures[1]
        (Symbol(nm) in bound || nm in ("Base", "Core", "Main")) && continue
        nm in STDLIB_NAMES && !(nm in r) && push!(r, nm)
    end
    return r
end

function classify(str::String)
    d = Dict{Symbol,Any}(:sig => str)
    ex = try
        Meta.parse(str; raise=true)
    catch err
        d[:ok] = false; d[:err] = "parse: " * first(sprint(showerror, err), 200); return d
    end
    if ex isa Expr && ex.head === :call && ex.args[1] === :precompile && length(ex.args) == 2
        ex = ex.args[2]
    end
    if MODE == "stdlib"
        for nm in needed_stdlibs(str)
            try
                id = Base.identify_package(nm)
                id === nothing && continue
                Base.require(id); bind_loaded!()
            catch err
                println(stderr, "STDLIB LOADFAIL ", nm)
            end
        end
    end
    tt = try
        Core.eval(S, ex)
    catch err
        d[:ok] = false; d[:err] = "eval: " * first(sprint(showerror, err), 200); return d
    end
    if !(tt isa Type && tt <: Tuple)
        d[:ok] = false; d[:err] = "not a tuple type"; return d
    end
    d[:ok] = true
    mods = Set{String}(); walk!(mods, Base.IdSet{Any}(), tt)
    d[:troots] = sort!(collect(mods))
    world = Base.get_world_counter()
    # the method that dispatch selects for the whole signature
    mm = try
        Base._which(tt; raise=false, world)
    catch err
        nothing
    end
    meth = mm === nothing ? nothing : mm.method
    # look before `jl_get_compile_hint_specialization` creates the specialization
    exact = (MODE != "env" && meth !== nothing) ? ccall(:jl_specializations_lookup, Any, (Any, Any), meth, tt) : nothing
    exact_state = exact isa Core.MethodInstance ? (compiled_ci(exact, world), any_ci(exact)) : nothing
    # the specialization that `precompile(tt)` would mark
    hint = try
        ccall(:jl_get_compile_hint_specialization, Any, (Any, UInt), tt, world)
    catch err
        nothing
    end
    d[:compilable] = hint isa Core.MethodInstance
    if hint isa Core.MethodInstance
        hm = hint.def
        if hm isa Method
            meth === nothing && (meth = hm; d[:which_failed] = true)
            d[:hint_same_method] = hm === meth
            d[:hint_exact] = hint.specTypes == tt
            hm === meth || (d[:hint_method] = methinfo(hm))
        end
    end
    if meth === nothing
        d[:method] = nothing
        return d
    end
    d[:method] = methinfo(meth)
    if MODE != "env"
        # does this session already hold native code for it?
        if exact isa Core.MethodInstance
            ci = exact_state[1]
            n, ncomp, nstale = exact_state[2]
            d[:exact_mi] = true
            d[:exact_compiled] = ci !== nothing
            d[:exact_inimage] = ci !== nothing && ccall(:jl_object_in_image, UInt8, (Any,), ci) != 0
            d[:exact_nci] = n; d[:exact_ncomp] = ncomp; d[:exact_nstale] = nstale
            d[:exact_inferred_only] = ci === nothing && n > 0
        else
            d[:exact_mi] = false
        end
        if hint isa Core.MethodInstance && hint !== exact
            ci = compiled_ci(hint, world)
            n, ncomp, nstale = any_ci(hint)
            d[:hint_compiled] = ci !== nothing
            d[:hint_inimage] = ci !== nothing && ccall(:jl_object_in_image, UInt8, (Any,), ci) != 0
            d[:hint_nci] = n
            d[:hint_sig] = sprint(show, hint.specTypes)
        end
    end
    return d
end

# ---------------------------------------------------------------- input
function read_sigs(files)
    sigs = String[]; seen = Set{String}()
    for f in files
        isfile(f) || continue
        for line in eachline(f)
            s = strip(replace(line, r"^#=.*?=#" => ""))
            s = strip(replace(s, r"\s*# recompile\s*$" => ""))
            isempty(s) && continue
            startswith(s, "precompile(") && endswith(s, ")") && (s = s[nextind(s, 0, 12):prevind(s, lastindex(s))])
            s = String(s)
            s in seen && continue
            push!(seen, s); push!(sigs, s)
        end
    end
    return sigs
end

sigs = read_sigs(INPUTS)
t0 = time()
open(OUT * ".tmp", "w") do io
    res = Vector{Any}(undef, length(sigs))
    for (i, s) in enumerate(sigs)
        res[i] = try
            classify(s)
        catch err
            Dict{Symbol,Any}(:sig => s, :ok => false, :err => "classify: " * first(sprint(showerror, err), 200))
        end
    end
    println(io, jval(Dict{Symbol,Any}(:header => true, :mode => MODE, :roots => collect(values(ROOTS)),
        :loadfail => loadfail, :nloaded => length(Base.loaded_modules), :nsigs => length(sigs),
        :version => string(VERSION), :commit => Base.GIT_VERSION_INFO.commit_short)))
    for d in res
        println(io, jval(d))
    end
end
mv(OUT * ".tmp", OUT; force=true)
println("classified ", length(sigs), " signatures in ", round(time() - t0, digits=1), " s (", MODE, "), loaded modules: ",
        length(Base.loaded_modules), ", load failures: ", length(loadfail))
