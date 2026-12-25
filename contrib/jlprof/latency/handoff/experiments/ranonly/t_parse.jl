src = read("/opt/jl/wt/src-ranonly/Compiler/src/precompile.jl", String)
ex = Meta.parseall(src; filename="precompile.jl")
bad = [a for a in ex.args if a isa Expr && a.head in (:error, :incomplete)]
println("parse errors: ", length(bad)); foreach(println, bad)
a = findfirst("# Experiment: which code of a package image gets native code.", src)
b = findfirst("# TODO: take the image kind as an argument", src)
open("block.jl", "w") do io; write(io, src[first(a):first(b)-1]); end
println("block bytes: ", first(b)-first(a))
