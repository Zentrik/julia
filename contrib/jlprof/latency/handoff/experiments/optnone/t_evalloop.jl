for op in (:a, :b)
    @eval $op(x::Int) = x + 1
end
println(a(1) + b(2))
s = 0
for i in 1:10
    global s += i
end
println(s)
