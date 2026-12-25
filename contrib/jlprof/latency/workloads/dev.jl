# env: dev
#= load =#
using BenchmarkTools
#= first =#
b = @benchmark sum($(rand(100))) samples = 10 evals = 10; show(devnull, MIME"text/plain"(), b)
#= second =#
b = @benchmark sum($(rand(100))) samples = 10 evals = 10; show(devnull, MIME"text/plain"(), b)
