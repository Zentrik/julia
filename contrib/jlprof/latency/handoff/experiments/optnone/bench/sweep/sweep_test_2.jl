@testset "big" begin
    for k in 1:2
        @test k + 0 == 0 + k
        @test string(k, 0) isa String
        @test k + 1 == 1 + k
        @test string(k, 1) isa String
    end
end
