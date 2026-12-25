mutable struct AT; @atomic x::Int; end
f(a, i) = @atomic a.x += i
a = AT(0)
println(f(a, 3), " ", f(a, 4))
