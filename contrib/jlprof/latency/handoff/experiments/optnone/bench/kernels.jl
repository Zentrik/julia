# Run-time speed of top-level loops (each `let` block is one thunk), for the optnone / interpreter guard.
# Prints `@@ name ns` = wall time of the whole thunk (compile included) over the iteration count; the counts are
# high enough that compile time is small against run time.
const NSCALE = parse(Float64, get(ARGS, 1, "1"))
const N1 = round(Int, 20_000_000 * NSCALE)
const A = rand(1000); const B = zeros(1000)
const NREP = round(Int, 20_000 * NSCALE)
const NCOLL = round(Int, 300_000 * NSCALE)
const WORDS = [string("w", i % 97) for i in 1:1000]
const NSTR = round(Int, 300 * NSCALE)

t0 = time_ns()
let s = 0.0
    for i in 1:N1
        s += sqrt(i) * 1.5
    end
    s
end
println("@@ scalar_float_ns_per_iter ", round((time_ns() - t0) / N1, digits=2))

t0 = time_ns()
let a = A, b = B
    for r in 1:NREP
        @inbounds for i in eachindex(a)
            b[i] = a[i] * 2.0 + 1.0
        end
    end
end
println("@@ array_axpy_ns_per_elem ", round((time_ns() - t0) / (NREP * 1000), digits=3))

t0 = time_ns()
let total = 0
    for n in 1:NCOLL
        x = n; steps = 0
        while x != 1
            x = iseven(x) ? x >> 1 : 3x + 1
            steps += 1
        end
        total += steps
    end
    total
end
println("@@ collatz_ns_per_start ", round((time_ns() - t0) / NCOLL, digits=2))

t0 = time_ns()
let d = Dict{String,Int}(), words = WORDS
    for r in 1:NSTR
        for w in words
            d[w] = get(d, w, 0) + 1
        end
    end
    length(d)
end
println("@@ dict_count_ns_per_word ", round((time_ns() - t0) / (NSTR * 1000), digits=2))

t0 = time_ns()
g = 0.0
for i in 1:round(Int, 2_000_000 * NSCALE)
    global g += sqrt(i) * 1.5
end
println("@@ global_update_ns_per_iter ", round((time_ns() - t0) / round(Int, 2_000_000 * NSCALE), digits=2))
