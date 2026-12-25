# env: units
#= load =#
using Unitful, Measurements, IntervalArithmetic
#= first =#
a = 1u"m" + 3u"cm"; uconvert(u"km", a); string(a * 2u"s^-1"); m = (1.0 ± 0.1) * 2 + sin(3.0 ± 0.2); string(m); i = interval(1, 2) + interval(3, 4) * interval(-1, 1); string(i)
#= second =#
a = 1u"m" + 3u"cm"; uconvert(u"km", a); string(a * 2u"s^-1"); m = (1.0 ± 0.1) * 2 + sin(3.0 ± 0.2); string(m); i = interval(1, 2) + interval(3, 4) * interval(-1, 1); string(i)
