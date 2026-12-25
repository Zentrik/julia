# env: makie
#= load =#
using CairoMakie
#= first =#
fig = lines(rand(10)); save(tempname() * ".png", fig)
#= second =#
fig = lines(rand(10)); save(tempname() * ".png", fig)
