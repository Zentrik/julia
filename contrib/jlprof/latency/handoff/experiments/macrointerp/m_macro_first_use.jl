const N = 200
t0 = time_ns()
for i in 1:N
    @eval macro $(Symbol("m", i))(x, y...)
        z = x isa Expr ? x.args : Any[x]
        ex = Expr(:call, :+, esc(x), $i)
        for a in y
            push!(ex.args, esc(a))
        end
        return :(let v = $ex; v * length($(QuoteNode(z))); end)
    end
end
t1 = time_ns()
exprs = Any[Meta.parse("@m$i f(a) b c") for i in 1:N]
loc = LineNumberNode(1, :none)
w = Base.get_world_counter()
lowerall(exprs, w, loc) = (for e in exprs; Core._lower(Main, e, w, false, loc); end)
precompile(lowerall, (Vector{Any}, UInt, LineNumberNode))
Core._lower(Main, :(g(x) = let v = x + 1; v * 2; end), w, false, loc)  # warm generic lowering paths
ta = time_ns(); lowerall(exprs, w, loc); tb = time_ns(); lowerall(exprs, w, loc); tc = time_ns()
println("define $N macros: $(round((t1-t0)/1e6, digits=1)) ms ($(round((t1-t0)/1e3/N, digits=1)) us each)")
println("first use (lower): $(round((tb-ta)/1e6, digits=1)) ms; second use: $(round((tc-tb)/1e6, digits=1)) ms; first-use overhead per macro: $(round((tb-ta-(tc-tb))/1e3/N, digits=1)) us")
println("@@ define_ms ", round((t1-t0)/1e6, digits=2))
println("@@ first_ms ", round((tb-ta)/1e6, digits=2))
println("@@ second_ms ", round((tc-tb)/1e6, digits=2))
