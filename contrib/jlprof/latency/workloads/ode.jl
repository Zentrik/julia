# env: ode
#= load =#
using OrdinaryDiffEq
#= def =#
decay!(du, u, p, t) = (du .= -u)
#= first =#
solve(ODEProblem(decay!, [1.0, 2.0], (0.0, 1.0)), Tsit5()); solve(ODEProblem(decay!, [1.0, 2.0], (0.0, 1.0)), Rodas5P())
#= second =#
solve(ODEProblem(decay!, [1.0, 2.0], (0.0, 1.0)), Tsit5()); solve(ODEProblem(decay!, [1.0, 2.0], (0.0, 1.0)), Rodas5P())
