# env: none
#= def =#
function conc()
    ch = Channel{Int}(32); results = Int[]; lk = ReentrantLock()
    prod = Threads.@spawn (for i in 1:100; put!(ch, i); end; close(ch))
    cons = [Threads.@spawn(for v in ch; lock(lk) do; push!(results, v^2); end; end) for _ in 1:3]
    wait(prod); foreach(wait, cons)
    s = @sync begin; ts = [@async(sum(1:i)) for i in 1:10]; sum(fetch, ts); end
    a = asyncmap(x -> x + 1, 1:20); c = Threads.Atomic{Int}(0); Threads.@threads for i in 1:100; Threads.atomic_add!(c, i); end
    t = Timer(0.001); wait(t); e = Base.Event(); @async notify(e); wait(e)
    return sum(results) + s + sum(a) + c[]
end
#= first =#
conc()
#= second =#
conc()
