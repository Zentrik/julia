# env: none
# Typical scripting: text in, numbers out, at top level with globals like most scripts.
#= first =#
text = join(("line $i,$(i * 1.5),tag$(i % 7)" for i in 1:2000), "\n")
rows = [split(l, ',') for l in eachline(IOBuffer(text))]
vals = [parse(Float64, r[2]) for r in rows]
counts = Dict{String,Int}()
for r in rows; counts[r[3]] = get(counts, r[3], 0) + 1; end
top = sort!(collect(counts); by = last, rev = true)[1:3]
hits = count(l -> occursin(r"line 1\d+,", l), eachline(IOBuffer(text)))
out = IOBuffer(); for (k, v) in top; println(out, rpad(k, 8), lpad(v, 6), "  ", round(sum(vals) / v; digits = 2)); end
s = String(take!(out)); replace(s, "tag" => "T"); uppercase(first(s, 5)); string(hits, " hits, max ", maximum(vals))
#= second =#
text = join(("line $i,$(i * 1.5),tag$(i % 7)" for i in 1:2000), "\n")
rows = [split(l, ',') for l in eachline(IOBuffer(text))]
vals = [parse(Float64, r[2]) for r in rows]
counts = Dict{String,Int}()
for r in rows; counts[r[3]] = get(counts, r[3], 0) + 1; end
top = sort!(collect(counts); by = last, rev = true)[1:3]
hits = count(l -> occursin(r"line 1\d+,", l), eachline(IOBuffer(text)))
out = IOBuffer(); for (k, v) in top; println(out, rpad(k, 8), lpad(v, 6), "  ", round(sum(vals) / v; digits = 2)); end
s = String(take!(out)); replace(s, "tag" => "T"); uppercase(first(s, 5)); string(hits, " hits, max ", maximum(vals))
