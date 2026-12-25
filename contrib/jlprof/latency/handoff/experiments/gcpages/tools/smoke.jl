# allocation churn over many pool size classes with content checks after collections
function churn(n)
    keep = Vector{Any}()
    s = 0
    for i in 1:n
        x = (i, string(i), [i, i + 1], Ref(i), (i, 2.0, :a), Dict(i => i), ntuple(j -> i + j, 1 + i % 30))
        i % 97 == 0 && push!(keep, x)
        s += x[1]
    end
    for (j, x) in enumerate(keep)
        i = 97j
        (x[1] == i && x[2] == string(i) && x[3] == [i, i + 1] && x[4][] == i && x[6][i] == i && x[7][1] == i + 1) || error("corrupt object $i")
    end
    return s, length(keep)
end
n = parse(Int, get(ARGS, 1, "200000"))
a = churn(n); GC.gc(); b = churn(n); GC.gc(true); c = churn(n)
a == b == c || error("mismatch")
println("ok ", a, " gc=", Base.gc_num().pause, " maxrss_mb=", Sys.maxrss() >> 20)
