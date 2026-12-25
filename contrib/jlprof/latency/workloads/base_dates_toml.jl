# env: none
#= load =#
using Dates, TOML, UUIDs, Random
#= first =#
n = now(); s = Dates.format(n, "yyyy-mm-dd HH:MM:SS"); d = DateTime("2020-01-31T10:00:00") + Month(1) + Day(3) - Hour(5); dayofweek(d); Date(d) - Date(2000, 1, 1)
string(d); string(Dates.canonicalize(Millisecond(123456789))); r = Date(2020):Month(1):Date(2021); length(collect(r))
t = TOML.parse("a = 1\n[b]\nc = [1, 2, 3]\nd = \"x\"\ne = 2020-01-01\n"); io = IOBuffer(); TOML.print(io, t); u = uuid4(); string(u); UUID(string(u)); randstring(8)
#= second =#
n = now(); s = Dates.format(n, "yyyy-mm-dd HH:MM:SS"); d = DateTime("2020-01-31T10:00:00") + Month(1) + Day(3) - Hour(5); dayofweek(d); Date(d) - Date(2000, 1, 1)
string(d); string(Dates.canonicalize(Millisecond(123456789))); r = Date(2020):Month(1):Date(2021); length(collect(r))
t = TOML.parse("a = 1\n[b]\nc = [1, 2, 3]\nd = \"x\"\ne = 2020-01-01\n"); io = IOBuffer(); TOML.print(io, t); u = uuid4(); string(u); UUID(string(u)); randstring(8)
