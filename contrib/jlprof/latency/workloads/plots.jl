# env: plots
#= load =#
ENV["GKSwstype"] = "100"
using Plots
#= first =#
p = plot(rand(10)); savefig(p, tempname() * ".png")
#= second =#
p = plot(rand(10)); savefig(p, tempname() * ".png")
