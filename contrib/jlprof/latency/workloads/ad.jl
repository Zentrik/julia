# env: ad
#= load =#
using StaticArrays, ForwardDiff, Zygote
#= def =#
f(x) = sum(abs2, x) * x[1]
#= first =#
ForwardDiff.hessian(f, rand(3)); ForwardDiff.gradient(f, @SVector rand(3)); Zygote.gradient(f, rand(3))
#= second =#
ForwardDiff.hessian(f, rand(3)); ForwardDiff.gradient(f, @SVector rand(3)); Zygote.gradient(f, rand(3))
