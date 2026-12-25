# Behaviour of top-level loops with `@eval`: the output must be the same in base and variant.
module M1
out = Any[]
for (i, op) in enumerate((:a, :b, :c))
    @eval $op(x::Int) = x + $i
    push!(out, getglobal(@__MODULE__, op)(10))    # new definition visible in the same iteration
end
acc = 0
for k in 1:5
    global acc
    @eval const $(Symbol(:K, k)) = $k * 2
    acc += getglobal(@__MODULE__, Symbol(:K, k))
end
r = let s = 0
    for T in (:Int8, :Int16), f in (:f1, :f2)
        @eval begin
            $f(x::$T) = sizeof(x)
        end
        s += getglobal(@__MODULE__, f)(getglobal(Base, T)(1))
    end
    s
end
# a loop with a ccall and an @eval (always compiled)
n = 0
for j in 1:3
    global n
    @eval $(Symbol(:g, j))() = $j
    n += ccall(:strlen, Csize_t, (Cstring,), "abc" ^ j)
end
# nested module-qualified eval and while loop
i = 0
while i < 3
    global i += 1
    @eval Base.Main.M1 $(Symbol(:h, i))() = $i
end
struct S; x::Int; end
for fld in (:x,)
    @eval getf(s::S) = s.$fld
end
end
using .M1
println(M1.out, " ", M1.acc, " ", M1.r, " ", M1.n, " ", M1.h3(), " ", M1.K4, " ", M1.g2(), " ", M1.getf(M1.S(7)), " ", M1.c(1))
# numeric loops: must stay compiled and give the same results
s = 0
for i in 1:1000
    global s += i
end
t = 0.0
for i in 1:1000, j in 1:3
    global t += sqrt(i) * j
end
println(s, " ", round(t, digits=3))
