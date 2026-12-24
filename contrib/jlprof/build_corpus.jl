# Build one environment out of the most-downloaded packages that can be installed together.
# usage: julia --project=ENVDIR build_corpus.jl ranked.txt N
# ranked.txt: one package per line, tab separated, name first (see README for the source of the ranking)
using Pkg
names = [String(split(l, '\t')[1]) for l in eachline(ARGS[1])][1:parse(Int, ARGS[2])]
stdlibs = Set(name for (name, _) in values(Pkg.Types.stdlibs()))
filter!(!in(stdlibs), names)
skipped = String[]
function add(batch)
    isempty(batch) && return
    try
        Pkg.add(batch; io=devnull)
        println("ok ", join(batch, " ")); flush(stdout)
    catch e
        if length(batch) == 1
            push!(skipped, batch[1])
            println("SKIP ", batch[1], ": ", first(replace(sprint(showerror, e), '\n' => ' '), 160)); flush(stdout)
        else
            m = length(batch) ÷ 2
            add(batch[1:m]); add(batch[m+1:end])
        end
    end
end
foreach(add, Iterators.partition(names, 32))
println("direct: ", length(Pkg.project().dependencies), "  total: ", length(Pkg.dependencies()), "  skipped: ", join(skipped, " "))
