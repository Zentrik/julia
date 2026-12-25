# env: jump
#= load =#
using JuMP, HiGHS
#= first =#
m = Model(HiGHS.Optimizer); set_silent(m); @variable(m, 0 <= x[1:3] <= 1); @constraint(m, sum(x) <= 2)
@objective(m, Max, x[1] + 2x[2] + x[3]); optimize!(m); value.(x)
#= second =#
m = Model(HiGHS.Optimizer); set_silent(m); @variable(m, 0 <= x[1:3] <= 1); @constraint(m, sum(x) <= 2)
@objective(m, Max, x[1] + 2x[2] + x[3]); optimize!(m); value.(x)
