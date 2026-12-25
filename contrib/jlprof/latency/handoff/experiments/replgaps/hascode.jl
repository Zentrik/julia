# For each signature: is there a CodeInstance with native code (or const return) once the REPL stack is loaded?
# DEVREPL=1: the REPL that `using REPL` finds on the load path, else the stdlib one as a session loads it
if haskey(ENV, "DEVREPL")
    @eval using REPL
else
    @eval const REPL = Base.require_stdlib(Base.PkgId(Base.UUID(0x3fa0cd96_eef1_5676_8a61_b3b8758bbffb), "REPL"))
end
for (id, ms) in Base.loaded_precompiles, m in ms   # the names the trace uses (require_stdlib does not register in loaded_modules)
    isdefined(@__MODULE__, Symbol(id.name)) || Core.eval(@__MODULE__, :(const $(Symbol(id.name)) = $m))
end
for (id, m) in Base.loaded_modules
    isdefined(@__MODULE__, Symbol(id.name)) || Core.eval(@__MODULE__, :(const $(Symbol(id.name)) = $m))
end
const BLOBS = Dict{UInt,String}()
BLOBS[ccall(:jl_external_blob_index, Csize_t, (Any,), Base)] = "sys"
for (id, ms) in Base.loaded_precompiles, m in ms
    BLOBS[ccall(:jl_external_blob_index, Csize_t, (Any,), m)] = id.name
end
for (id, m) in Base.loaded_modules
    get!(BLOBS, ccall(:jl_external_blob_index, Csize_t, (Any,), m), id.name)
end
function status(@nospecialize(tt))
    mi = ccall(:jl_get_compile_hint_specialization, Any, (Any, UInt), tt, Base.get_world_counter())
    mi === nothing && return "no-mi"
    mi = mi::Core.MethodInstance
    isdefined(mi, :cache) || return "no-ci"
    ci = mi.cache
    out = String[]
    while true
        inf = isdefined(ci, :inferred) ? ci.inferred : nothing
        s = ci.invoke != C_NULL ? (Base.Compiler.use_const_api(ci) ? "const" : "native") :
            inf === nothing ? "edges-only" : inf isa UInt8 ? "cost-only" : inf isa String ? "src" : "src-ir"
        push!(out, s * "@" * get(BLOBS, ccall(:jl_external_blob_index, Csize_t, (Any,), ci), "?") *
              (ci.max_world == typemax(UInt) ? "" : "(stale)") * (ci.owner === nothing ? "" : "(foreign)"))
        isdefined(ci, :next) || break
        ci = ci.next
    end
    join(out, ",")
end
for line in eachline(ARGS[1])
    m = match(r"precompile\((.*)\)\s*(# recompile)?$", line)
    m === nothing && continue
    occursin("Main.", m[1]) && continue
    tt = try Core.eval(@__MODULE__, Meta.parse(m[1])) catch e; println("ERR  ", typeof(e), " :: ", m[1][1:min(end,150)]); continue end
    println(rpad(status(tt), 28), " ", m[1][1:min(end,200)])
end
