# env: none
# Latency of starting workers and running the first remote calls.
#= load =#
using Distributed
#= first =#
ps = addprocs(2; exeflags = "--startup-file=no"); @everywhere sq(x) = x^2
r = pmap(sq, 1:10); f = remotecall_fetch(() -> myid(), ps[1]); s = @distributed (+) for i in 1:100; i; end
#= second =#
r = pmap(sq, 1:10); f = remotecall_fetch(() -> myid(), ps[1]); s = @distributed (+) for i in 1:100; i; end; rmprocs(ps)
