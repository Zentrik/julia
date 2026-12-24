# Many small, similar functions: per-method overhead of lowering/inference/codegen/JIT linking.
for i in 1:1500
    f = eval(:(function (x::Vector{Float64}, d::Dict{Int,String})
        s = 0.0
        for v in x; s += sin(v) * $i; end
        d[$i] = string(s)
        return length(d)
    end))
    Base.invokelatest(f, [1.0, 2.0], Dict{Int,String}())
end
