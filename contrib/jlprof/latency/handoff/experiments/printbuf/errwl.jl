# an uncaught error in a script: what does reporting it compile?
struct Rec; v::Vector{Float64}; d::Dict{Symbol,Any}; end
inner(r::Rec, k) = r.d[k] + r.v[10]
outer(r, ks...) = map(k -> inner(r, k), ks)
outer(Rec([1.0, 2.0], Dict{Symbol,Any}(:a => 1)), :a, :b)
