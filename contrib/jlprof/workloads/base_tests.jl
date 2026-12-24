# Real-world compile-heavy code: Base's own test files, which compile far more than they run.
using Test, Random, LinearAlgebra
cd(joinpath(Sys.BINDIR, "..", "share", "julia", "test"))
for f in ARGS
    m = Module(); Core.eval(m, :(using Test, Random, LinearAlgebra))
    try; Base.include(m, abspath("$f.jl")); catch e; println(f, ": ", sprint(showerror, e)[1:min(end, 200)]); end
end
