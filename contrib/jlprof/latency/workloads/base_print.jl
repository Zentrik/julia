# env: none
#= load =#
using Printf
#= def =#
function showall(io)
    show(io, MIME"text/plain"(), rand(4, 4)); show(io, MIME"text/plain"(), Dict(:a => 1, :b => [1, 2])); show(io, MIME"text/plain"(), (a = 1, b = "x", c = 2.5))
    show(io, MIME"text/plain"(), [1 // 2, 3 // 4]); show(io, MIME"text/plain"(), 1:10); show(io, MIME"text/plain"(), Set([1, 2, 3])); println(io, 1.0, " ", 1f0, " ", big(2)^100, " ", 3 + 4im)
    @printf(io, "%5.2f %d %s %e\n", pi, 42, "str", 1e10); println(io, [1.5, 2.5], (1, "a"), :sym, 'c', nothing, missing, Int32(7), 0x1f)
    show(io, MIME"text/plain"(), sin); show(io, MIME"text/plain"(), Vector{Union{Missing,Int}}); show(io, MIME"text/plain"(), ["a" "b"; "c" "d"]); print(io, repr("esc\"aped\n"), string(1.5e-7), 12345678901234)
end
#= first =#
showall(IOBuffer()); x = [1.0 2.0; 3.0 4.0]; @show x; display(x); println(stdout, (1, 2.0, "three"))
#= second =#
showall(IOBuffer()); x = [1.0 2.0; 3.0 4.0]; @show x; display(x); println(stdout, (1, 2.0, "three"))
