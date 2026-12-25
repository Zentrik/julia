# Print the scheduler's own priority (source bytes + tallest chain of dependents) for every package of the active project.
const P = Base.Precompilation
env = P.ExplicitEnv()
graph = P.build_dep_graph(env, false, false, Base.PkgId[])
dd = graph.direct_deps
specs = Dict{Base.PkgId,Union{Nothing,Base.PkgLoadSpec}}(pkg => Base.locate_package_load_spec(pkg) for pkg in keys(dd))
pr = P.SchedulePriorities(dd, specs)
rows = [(P.schedule_priority(pr, pkg), pr.cost[pkg], replace(P.full_name(graph.ext_to_parent, pkg), " → " => ">"), length(dd[pkg])) for pkg in keys(dd)]
sort!(rows; rev=true)
for (h, c, n, nd) in rows
    println(n, "\t", round(Int, h), "\t", round(Int, c), "\t", nd)
end
