function f1(x)
    y = x + 1
    return y * 2
end
@noinline g1(v) = sum(v) + length(v)
function h1(n)
    s = 0.0
    for i in 1:n
        s += sqrt(i)
    end
    @assert s >= 0
    return s
end
function w1(x)
    x < 0 && @warn "negative" x
    return abs(x)
end
function e1(x)
    x > 10 && error("too big: ", x)
    return x
end
k1() = (@__FILE__, @__LINE__)
r = (f1(3), g1([1,2,3]), h1(10), w1(2), e1(1), k1()[2])
println(r)
