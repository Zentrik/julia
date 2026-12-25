# env: stats
#= load =#
using Distributions, StatsBase, GLM
#= first =#
d = fit(Normal, randn(100)); x = rand(Gamma(2.0, 1.5), 100); quantile(d, 0.9); pdf.(d, x); mean_and_std(x)
countmap(rand(1:5, 100)); m = lm(hcat(ones(100), randn(100)), randn(100)); coef(m); show(devnull, MIME"text/plain"(), m)
#= second =#
d = fit(Normal, randn(100)); x = rand(Gamma(2.0, 1.5), 100); quantile(d, 0.9); pdf.(d, x); mean_and_std(x)
countmap(rand(1:5, 100)); m = lm(hcat(ones(100), randn(100)), randn(100)); coef(m); show(devnull, MIME"text/plain"(), m)
