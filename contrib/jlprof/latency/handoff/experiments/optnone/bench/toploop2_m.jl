# A more typical package-style top-level loop: nested iteration, a begin block with three interpolated definitions.
N = parse(Int, get(ARGS, 1, "40"))
m1 = Module(:L)
Core.eval(m1, :(struct W{T}; x::T; end))
mk(k) = Meta.parse("""
for (T, S) in ((:Int, :Float64), (:Int32, :Float32)), (op, name) in ((:+, :add$k), (:-, :sub$k), (:*, :mul$k))
    fname = Symbol(name, :_, T)
    @eval begin
        \$fname(a::W{\$T}, b::W{\$S}) = W(\$op(a.x, b.x))
        \$fname(a::W{\$T}, b::Number) = W(\$op(a.x, b))
        \$fname(a::Number, b::W{\$T}) = W(\$op(a, b.x))
    end
end
""")
Core.eval(m1, mk(0))      # warm up generic paths
exs = [mk(k) for k in 1:N]
t0 = time_ns()
for e in exs; Core.eval(m1, e); end
t = (time_ns() - t0) / 1e6
W = getglobal(m1, :W)
@assert Base.invokelatest(getglobal(m1, :mul3_Int), Base.invokelatest(W, 3), 4).x == 12
println("@@ ms_per_loop ", round(t/N, digits=3))
