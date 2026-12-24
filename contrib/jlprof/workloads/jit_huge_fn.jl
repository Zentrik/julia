# A few very large straight-line/branchy functions: superlinear passes show up here.
function mk(n)
    b = Expr(:block)
    for i in 1:n
        push!(b.args, :(if x > $(i / 7); y = muladd(y, x, $(i * 0.1)); z += $(i) ⊻ unsafe_trunc(Int, y); else; v[(z & 7) + 1] += y; end))
    end
    :(function (x::Float64, v::Vector{Float64}); y = x; z = 0; $b; (y, z); end)
end
for n in (500, 1000, 2000, 4000)
    f = eval(mk(n)); t = @elapsed Base.invokelatest(f, 1.5, zeros(8)); println("n=$n $t")
end
