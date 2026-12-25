# Load the patched definitions of the printbuf worktree into a running julia of the base build:
#   include("overlay.jl")   (set ENV["PB_OVERLAY"]="0" to skip, for the reference run)
# Only top-level expressions that differ from the original file are evaluated.
module PBOverlay
const WT = "/opt/jl/wt/src-printbuf"
const ORIG = joinpath(@__DIR__, "orig")
function toplevel_exprs(path)
    ex = Meta.parseall(read(path, String); filename=path, mod=Base)
    return Any[e for e in ex.args if !(e isa LineNumberNode)]
end
nolines(e) = e isa LineNumberNode ? nothing : e isa Expr ? Expr(e.head, Any[nolines(a) for a in e.args]...) : e
key(e) = string(nolines(e))
function overlay!(mod::Module, rel::String; verbose=false)
    old = Set(key(e) for e in toplevel_exprs(joinpath(ORIG, rel)))
    n = 0
    for e in toplevel_exprs(joinpath(WT, rel))
        if !(key(e) in old)
            verbose && println(stderr, "overlay ", rel, ": ", first(key(e), 100))
            Core.eval(mod, e); n += 1
        end
    end
    return n
end
function apply(; verbose=false)
    n = 0
    for rel in ("base/show.jl", "base/arrayshow.jl", "base/dict.jl", "base/set.jl", "base/namedtuple.jl",
                "base/iostream.jl", "base/stream.jl", "base/strings/io.jl", "base/multimedia.jl", "base/errorshow.jl")
        isfile(joinpath(ORIG, rel)) || continue
        m = rel == "base/multimedia.jl" ? Base.Multimedia : Base
        n += overlay!(m, rel; verbose)
    end
    if isfile(joinpath(ORIG, "base/filesystem.jl"))
        n += overlay!(Base.Filesystem, "base/filesystem.jl"; verbose)
    end
    return n
end
end
if get(ENV, "PB_OVERLAY", "1") != "0"
    n = Base.CoreLogging.with_logger(Base.CoreLogging.NullLogger()) do
        PBOverlay.apply(verbose = get(ENV, "PB_VERBOSE", "0") == "1")
    end
    get(ENV, "PB_VERBOSE", "0") == "1" && println(stderr, "overlay: ", n, " expressions")
end
