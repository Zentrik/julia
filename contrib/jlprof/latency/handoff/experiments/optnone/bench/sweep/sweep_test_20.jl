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
        @test k + 10 == 10 + k
        @test string(k, 10) isa String
        @test k + 11 == 11 + k
        @test string(k, 11) isa String
        @test k + 12 == 12 + k
        @test string(k, 12) isa String
        @test k + 13 == 13 + k
        @test string(k, 13) isa String
        @test k + 14 == 14 + k
        @test string(k, 14) isa String
        @test k + 15 == 15 + k
        @test string(k, 15) isa String
        @test k + 16 == 16 + k
        @test string(k, 16) isa String
        @test k + 17 == 17 + k
        @test string(k, 17) isa String
        @test k + 18 == 18 + k
        @test string(k, 18) isa String
        @test k + 19 == 19 + k
        @test string(k, 19) isa String
    end
end
