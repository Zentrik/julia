# Methods of Base.Precompilation functions, defined from a module whose code is interpreted (no JIT cost in the driver).
module PCSI
Base.Experimental.@compiler_options compile=min optimize=0 infer=false
import ..Precompilation
using Base: CoreLogging, PkgId, UUID, SHA1, StaleCacheKey, parsed_toml,
            project_file_manifest_path, get_deps, preferences_names,
            base_project, isdefined
for n in names(Precompilation; all=true, imported=true)
    s = string(n)
    (startswith(s, "#") || n in (:eval, :include, :PCSI, :Precompilation)) && continue
    Core.eval(PCSI, Expr(:import, Expr(:(:), Expr(:., :., :., :Precompilation), Expr(:., n))))
end
include(joinpath(@__DIR__, "pcs_acquire_i.jl"))
include(joinpath(@__DIR__, "pcs_spawn_i.jl"))
end
