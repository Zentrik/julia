macro cm(x, flag=false)
    y = x
    if flag
        y = :(1 + $x)
    end
    for i in 1:2
        y = :($y + $i)
    end
    return esc(y)
end
f(a) = @cm a
g(a) = @cm a true
println(f(1), " ", g(1))
