# env: tables
#= load =#
using Tables, PrettyTables, Arrow, JSON3, StructTypes
#= def =#
struct Rec; a::Int; b::String; c::Vector{Float64}; end
StructTypes.StructType(::Type{Rec}) = StructTypes.Struct()
#= first =#
t = (a = [1, 2, 3], b = ["x", "y", "z"], c = [1.5, 2.5, 3.5]); pretty_table(devnull, t); io = IOBuffer(); Arrow.write(io, t)
t2 = Arrow.Table(seekstart(io)); sum(t2.a); s = JSON3.write(Rec(1, "x", [1.0, 2.0])); JSON3.read(s, Rec); Tables.rowtable(t)
#= second =#
t = (a = [1, 2, 3], b = ["x", "y", "z"], c = [1.5, 2.5, 3.5]); pretty_table(devnull, t); io = IOBuffer(); Arrow.write(io, t)
t2 = Arrow.Table(seekstart(io)); sum(t2.a); s = JSON3.write(Rec(1, "x", [1.0, 2.0])); JSON3.read(s, Rec); Tables.rowtable(t)
