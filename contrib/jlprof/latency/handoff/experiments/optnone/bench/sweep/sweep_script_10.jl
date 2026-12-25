let acc = 0, words = ["a", "bb", "ccc"], d = Dict{String,Int}()
    for k in 1:2
        d[string(words[1], 0)] = length(words[1]) + k + 0
        acc += get(d, string("bb", 0), 0) + parse(Int, string(k + 0))
        d[string(words[2], 1)] = length(words[2]) + k + 1
        acc += get(d, string("bb", 1), 1) + parse(Int, string(k + 1))
        d[string(words[3], 2)] = length(words[3]) + k + 2
        acc += get(d, string("bb", 2), 2) + parse(Int, string(k + 2))
        d[string(words[1], 3)] = length(words[1]) + k + 3
        acc += get(d, string("bb", 3), 3) + parse(Int, string(k + 3))
        d[string(words[2], 4)] = length(words[2]) + k + 4
        acc += get(d, string("bb", 4), 4) + parse(Int, string(k + 4))
        d[string(words[3], 5)] = length(words[3]) + k + 5
        acc += get(d, string("bb", 5), 5) + parse(Int, string(k + 5))
        d[string(words[1], 6)] = length(words[1]) + k + 6
        acc += get(d, string("bb", 6), 6) + parse(Int, string(k + 6))
        d[string(words[2], 7)] = length(words[2]) + k + 7
        acc += get(d, string("bb", 7), 7) + parse(Int, string(k + 7))
        d[string(words[3], 8)] = length(words[3]) + k + 8
        acc += get(d, string("bb", 8), 8) + parse(Int, string(k + 8))
        d[string(words[1], 9)] = length(words[1]) + k + 9
        acc += get(d, string("bb", 9), 9) + parse(Int, string(k + 9))
    end
    acc
end
