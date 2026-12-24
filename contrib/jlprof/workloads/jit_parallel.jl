# Fixed total amount of independent compilation, spread over the default threadpool:
# how well do inference and codegen scale, and which locks do threads wait on?
const N = 800
@eval module M; $([:(function $(Symbol(:f, i))(x::Vector{Float64}, d::Dict{Int,String})
    s = 0.0
    for v in x; s += sin(v) * $i; end
    d[$i] = string(s, $i)
    return sort!(map(y -> y + $i, x))
end) for i in 1:N]...); end
const T = Tuple{Vector{Float64}, Dict{Int,String}}
fs = [getglobal(M, Symbol(:f, i)) for i in 1:N]
infer(f) = Base.code_typed(f, T)
precompile(fs[1], (Vector{Float64}, Dict{Int,String}))
function phase(name, g, r)
    t = @elapsed Threads.@threads :greedy for i in r; g(fs[i]); end
    println("$name threads=$(Threads.nthreads()) $(round(t, digits=3))s")
end
phase("infer", f -> infer(f), 2:N)
phase("compile", f -> precompile(f, (Vector{Float64}, Dict{Int,String})), 2:N)
