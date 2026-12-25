let acc = 0, words = ["a", "bb", "ccc"], d = Dict{String,Int}()
    for k in 1:2
        d[string(words[1], 0)] = length(words[1]) + k + 0
        acc += get(d, string("bb", 0), 0) + parse(Int, string(k + 0))
        d[string(words[2], 1)] = length(words[2]) + k + 1
        acc += get(d, string("bb", 1), 1) + parse(Int, string(k + 1))
    end
    acc
end
