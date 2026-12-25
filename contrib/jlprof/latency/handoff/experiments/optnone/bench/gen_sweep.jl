# Generate thunks of growing size: a @testset with a 2-iteration loop around K pairs of @test lines (kind=test),
# or a let block with K lines of dynamic scripting work in a loop (kind=script).
dir = ARGS[1]
for K in (1, 2, 5, 10, 20, 40, 80, 160)
    open(joinpath(dir, "sweep_test_$K.jl"), "w") do io
        println(io, "@testset \"big\" begin\n    for k in 1:2")
        for i in 0:K-1
            println(io, "        @test k + $i == $i + k")
            println(io, "        @test string(k, $i) isa String")
        end
        println(io, "    end\nend")
    end
    open(joinpath(dir, "sweep_script_$K.jl"), "w") do io
        println(io, "let acc = 0, words = [\"a\", \"bb\", \"ccc\"], d = Dict{String,Int}()\n    for k in 1:2")
        for i in 0:K-1
            println(io, "        d[string(words[$(i % 3 + 1)], $i)] = length(words[$(i % 3 + 1)]) + k + $i")
            println(io, "        acc += get(d, string(\"bb\", $i), $i) + parse(Int, string(k + $i))")
        end
        println(io, "    end\n    acc\nend")
    end
end
