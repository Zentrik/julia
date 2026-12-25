# env: mtk
#= load =#
using ModelingToolkit
using ModelingToolkit: t_nounits as t, D_nounits as D
#= first =#
@variables x(t) y(t); @parameters a b
@named sys = System([D(x) ~ a * x - x * y, D(y) ~ -b * y + x * y], t); ss = mtkcompile(sys)
prob = ODEProblem(ss, [x => 1.0, y => 1.0, a => 1.5, b => 3.0], (0.0, 1.0)); prob.f(prob.u0, prob.p, 0.0)
#= second =#
@variables x(t) y(t); @parameters a b
@named sys = System([D(x) ~ a * x - x * y, D(y) ~ -b * y + x * y], t); ss = mtkcompile(sys)
prob = ODEProblem(ss, [x => 1.0, y => 1.0, a => 1.5, b => 3.0], (0.0, 1.0)); prob.f(prob.u0, prob.p, 0.0)
