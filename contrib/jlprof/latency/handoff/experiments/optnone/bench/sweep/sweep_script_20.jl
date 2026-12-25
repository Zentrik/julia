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
        d[string(words[2], 10)] = length(words[2]) + k + 10
        acc += get(d, string("bb", 10), 10) + parse(Int, string(k + 10))
        d[string(words[3], 11)] = length(words[3]) + k + 11
        acc += get(d, string("bb", 11), 11) + parse(Int, string(k + 11))
        d[string(words[1], 12)] = length(words[1]) + k + 12
        acc += get(d, string("bb", 12), 12) + parse(Int, string(k + 12))
        d[string(words[2], 13)] = length(words[2]) + k + 13
        acc += get(d, string("bb", 13), 13) + parse(Int, string(k + 13))
        d[string(words[3], 14)] = length(words[3]) + k + 14
        acc += get(d, string("bb", 14), 14) + parse(Int, string(k + 14))
        d[string(words[1], 15)] = length(words[1]) + k + 15
        acc += get(d, string("bb", 15), 15) + parse(Int, string(k + 15))
        d[string(words[2], 16)] = length(words[2]) + k + 16
        acc += get(d, string("bb", 16), 16) + parse(Int, string(k + 16))
        d[string(words[3], 17)] = length(words[3]) + k + 17
        acc += get(d, string("bb", 17), 17) + parse(Int, string(k + 17))
        d[string(words[1], 18)] = length(words[1]) + k + 18
        acc += get(d, string("bb", 18), 18) + parse(Int, string(k + 18))
        d[string(words[2], 19)] = length(words[2]) + k + 19
        acc += get(d, string("bb", 19), 19) + parse(Int, string(k + 19))
    end
    acc
end
