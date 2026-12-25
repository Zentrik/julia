# env: sym
#= load =#
using Symbolics
#= first =#
@variables x y; ex = (x + y)^3 * sin(x); d = Symbolics.derivative(ex, x); s = simplify(d); string(s); substitute(s, Dict(x => 1.0, y => 2.0))
#= second =#
@variables x y; ex = (x + y)^3 * sin(x); d = Symbolics.derivative(ex, x); s = simplify(d); string(s); substitute(s, Dict(x => 1.0, y => 2.0))
