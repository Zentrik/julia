# env: none
#= load =#
using Test
#= first =#
redirect_stdout(devnull) do
    @testset "outer" begin
        @test 1 + 1 == 2; @test [1, 2] ≈ [1.0, 2.0]; @test_throws ErrorException error("x"); @test occursin("a", "abc")
        @testset "inner $i" for i in 1:3; @test i > 0; @test isa(i, Int); end
        @test_broken 1 == 2; @test_skip false; @test sum(1:10) == 55 broken = false; @inferred sin(1.0)
    end
end
#= second =#
redirect_stdout(devnull) do
    @testset "outer" begin
        @test 1 + 1 == 2; @test [1, 2] ≈ [1.0, 2.0]; @test_throws ErrorException error("x"); @test occursin("a", "abc")
        @testset "inner $i" for i in 1:3; @test i > 0; @test isa(i, Int); end
        @test_broken 1 == 2; @test_skip false; @test sum(1:10) == 55 broken = false; @inferred sin(1.0)
    end
end
