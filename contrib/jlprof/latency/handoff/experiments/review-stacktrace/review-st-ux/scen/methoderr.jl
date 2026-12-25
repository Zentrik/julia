f(x::Int) = x
g(x) = f(x) + 1
h(xs) = map(g, xs)
h(["a", "b"])
