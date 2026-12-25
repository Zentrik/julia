@testset "big" begin
    for k in 1:2
        @test k + 0 == 0 + k
        @test string(k, 0) isa String
        @test k + 1 == 1 + k
        @test string(k, 1) isa String
        @test k + 2 == 2 + k
        @test string(k, 2) isa String
        @test k + 3 == 3 + k
        @test string(k, 3) isa String
        @test k + 4 == 4 + k
        @test string(k, 4) isa String
        @test k + 5 == 5 + k
        @test string(k, 5) isa String
        @test k + 6 == 6 + k
        @test string(k, 6) isa String
        @test k + 7 == 7 + k
        @test string(k, 7) isa String
        @test k + 8 == 8 + k
        @test string(k, 8) isa String
        @test k + 9 == 9 + k
        @test string(k, 9) isa String
    end
end
