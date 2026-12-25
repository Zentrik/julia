# env: plots
# Package manager latency without network: status of a 170-package environment, and what an up-to-date precompile check costs.
#= load =#
using Pkg
#= first =#
Pkg.status(; io = devnull); Pkg.status(; mode = Pkg.PKGMODE_MANIFEST, io = devnull); d = Pkg.dependencies(); length(d); Pkg.project().path
#= second =#
Pkg.status(; io = devnull); Pkg.status(; mode = Pkg.PKGMODE_MANIFEST, io = devnull); d = Pkg.dependencies(); length(d); Pkg.project().path
