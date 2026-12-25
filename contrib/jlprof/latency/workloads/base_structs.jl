# env: none
# User code that no package image can hold: new types, generic functions, closures, iteration protocol.
#= def =#
abstract type Shape end
struct Circle{T<:Real} <: Shape; r::T; end
struct Rect{T<:Real} <: Shape; w::T; h::T; end
struct Poly{N,T} <: Shape; pts::NTuple{N,Tuple{T,T}}; end
area(c::Circle) = pi * c.r^2
area(r::Rect) = r.w * r.h
area(p::Poly{N}) where {N} = abs(sum(p.pts[i][1] * p.pts[mod1(i + 1, N)][2] - p.pts[mod1(i + 1, N)][1] * p.pts[i][2] for i in 1:N)) / 2
scale(c::Circle, k) = Circle(c.r * k); scale(r::Rect, k) = Rect(r.w * k, r.h * k); scale(p::Poly, k) = Poly(map(q -> (q[1] * k, q[2] * k), p.pts))
Base.show(io::IO, s::Shape) = print(io, nameof(typeof(s)), "(area=", round(area(s); digits = 2), ")")
struct Grid{T}; data::Matrix{T}; end
Base.iterate(g::Grid, i = 1) = i > length(g.data) ? nothing : (g.data[i], i + 1)
Base.length(g::Grid) = length(g.data); Base.eltype(::Type{Grid{T}}) where {T} = T
Base.getindex(g::Grid, i, j) = g.data[i, j]
mutable struct Account; owner::String; balance::Float64; log::Vector{Tuple{Symbol,Float64}}; end
deposit!(a::Account, x) = (a.balance += x; push!(a.log, (:dep, x)); a)
withdraw!(a::Account, x) = x > a.balance ? throw(ArgumentError("insufficient")) : (a.balance -= x; push!(a.log, (:wd, x)); a)
function simulate(n)
    shapes = Shape[Circle(1.0), Rect(2, 3), Poly(((0.0, 0.0), (1.0, 0.0), (1.0, 1.0))), Circle(2), Rect(1.5f0, 2.5f0)]
    total = sum(area, shapes); big = filter(s -> area(s) > 3, shapes); names = join(map(string, shapes), ", ")
    g = Grid(rand(n, n)); acc = 0.0; for v in g; acc += v; end; m = maximum(g); c = collect(Iterators.take(g, 5)); z = g[2, 3]
    a = Account("ann", 10.0, []); foreach(x -> deposit!(a, x), 1:5); withdraw!(a, 3); ok = try withdraw!(a, 1e6); false catch e; e isa ArgumentError end
    byarea = sort(shapes; by = area); d = Dict(typeof(s) => area(scale(s, 2)) for s in shapes); t = map(s -> (s, area(s)), shapes)
    return total + length(big) + length(names) + acc + m + sum(c) + z + a.balance + ok + area(byarea[1]) + sum(values(d)) + length(t)
end
#= first =#
simulate(8)
#= second =#
simulate(8)
