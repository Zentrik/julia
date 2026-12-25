# env: data
#= load =#
using DataFrames, CSV
#= first =#
df = DataFrame(a = 1:9, b = string.(1:9), c = rand(9)); io = IOBuffer(); CSV.write(io, df)
df2 = CSV.read(seekstart(io), DataFrame); g = combine(groupby(df2, :b), :a => sum, :c => maximum)
j = innerjoin(df2, g, on = :b); sort!(j, :c); show(devnull, MIME"text/plain"(), j)
#= second =#
df = DataFrame(a = 1:9, b = string.(1:9), c = rand(9)); io = IOBuffer(); CSV.write(io, df)
df2 = CSV.read(seekstart(io), DataFrame); g = combine(groupby(df2, :b), :a => sum, :c => maximum)
j = innerjoin(df2, g, on = :b); sort!(j, :c); show(devnull, MIME"text/plain"(), j)
