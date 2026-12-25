# env: sci
#= load =#
using LinearSolve, NonlinearSolve, Optimization, OptimizationOptimJL
#= def =#
using LinearAlgebra: I
nlf(u, p) = u .* u .- p
rosen(u, p) = (p[1] - u[1])^2 + p[2] * (u[2] - u[1]^2)^2
#= first =#
solve(LinearProblem(rand(4, 4) + 4I, rand(4))); solve(NonlinearProblem(nlf, [1.0, 1.0], 2.0))
solve(OptimizationProblem(OptimizationFunction(rosen, Optimization.AutoForwardDiff()), zeros(2), [1.0, 100.0]), LBFGS())
#= second =#
solve(LinearProblem(rand(4, 4) + 4I, rand(4))); solve(NonlinearProblem(nlf, [1.0, 1.0], 2.0))
solve(OptimizationProblem(OptimizationFunction(rosen, Optimization.AutoForwardDiff()), zeros(2), [1.0, 100.0]), LBFGS())
