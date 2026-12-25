# env: none
# Front end: parse and lower a large real source file (no evaluation), and reflection.
#= def =#
function frontend()
    src = read(joinpath(Sys.BINDIR, "..", "share", "julia", "base", "abstractarray.jl"), String)
    ex = Meta.parseall(src; filename = "abstractarray.jl"); n = 0
    for e in ex.args
        e isa Expr || continue
        l = Meta.lower(Base, e); n += l isa Expr ? length(l.args) : 1
    end
    return n
end
#= first =#
frontend(); ms = methods(sum); length(ms); which(sum, (Vector{Int},)); c = code_typed(sum, (Vector{Float64},)); length(c); fieldnames(typeof(1:2)); hasmethod(push!, (Vector{Int}, Int))
#= second =#
frontend(); ms = methods(sum); length(ms); which(sum, (Vector{Int},)); c = code_typed(sum, (Vector{Float64},)); length(c); fieldnames(typeof(1:2)); hasmethod(push!, (Vector{Int}, Int))
