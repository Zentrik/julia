using Test
tf(x) = x > 1 ? error("tf boom") : x
ts = @testset "demo" begin
    @test tf(2) == 2
    @test_throws ArgumentError tf(3)
    @test 1 == 2
    tf(5)
end
