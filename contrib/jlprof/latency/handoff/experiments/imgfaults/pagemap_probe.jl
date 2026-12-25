# Which pages of an image heap mapping are resident, and which are private copies (written)?
# usage: julia pagemap_probe.jl [substring of mapping name, default sys.so.ji] ; prints one line per matching mapping
function probe(pat)
    out = []
    for l in eachline("/proc/self/maps")
        occursin(pat, l) || continue
        r = split(l)[1]; a, b = parse.(UInt, split(r, '-'); base=16)
        n = Int((b - a) >> 12)
        buf = Vector{UInt64}(undef, n)
        open("/proc/self/pagemap") do io
            seek(io, (a >> 12) * 8); read!(io, buf)
        end
        present = [(x >> 63) & 1 == 1 for x in buf]
        anon = [(x >> 63) & 1 == 1 && (x >> 61) & 1 == 0 for x in buf]
        push!(out, (l, a, n, present, anon))
    end
    out
end
function summarize(tag, pat; prefix=1255)
    for (l, a, n, present, anon) in probe(pat)
        w = findall(anon)
        inpre = count(<=(prefix), w)
        println("@@map ", tag, " ", split(l)[1], " ", split(l)[2], " pages=", n, " resident=", count(present), " private=", length(w),
                " private_in_first_", prefix, "=", inpre, " private_beyond=", length(w) - inpre,
                " last_private_page=", isempty(w) ? 0 : w[end] - 1)
    end
end
if abspath(PROGRAM_FILE) == @__FILE__
    summarize("start", length(ARGS) > 0 ? ARGS[1] : "sys.so.ji")
end
