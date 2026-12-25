using Test
# Stack frame of the big thunk: frame address seen by a callee of a small compiled thunk minus the one seen by a
# callee of the big thunk (both thunks are entered through the same runtime frames).
@noinline frameaddr() = Base.llvmcall(("""declare ptr @llvm.frameaddress.p0(i32)
define i64 @entry() #0 {
  %p = call ptr @llvm.frameaddress.p0(i32 0)
  %i = ptrtoint ptr %p to i64
  ret i64 %i
}
attributes #0 = { noinline }""", "entry"), Int64, Tuple{})
frameaddr()
SPREF = 0; SPBIG = 0
for _ in 1:1
    global SPREF = frameaddr()
end
@testset "big" begin
    for k in 1:2
        global SPBIG = frameaddr()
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
        @test k + 20 == 20 + k
        @test string(k, 20) isa String
        @test k + 21 == 21 + k
        @test string(k, 21) isa String
        @test k + 22 == 22 + k
        @test string(k, 22) isa String
        @test k + 23 == 23 + k
        @test string(k, 23) isa String
        @test k + 24 == 24 + k
        @test string(k, 24) isa String
        @test k + 25 == 25 + k
        @test string(k, 25) isa String
        @test k + 26 == 26 + k
        @test string(k, 26) isa String
        @test k + 27 == 27 + k
        @test string(k, 27) isa String
        @test k + 28 == 28 + k
        @test string(k, 28) isa String
        @test k + 29 == 29 + k
        @test string(k, 29) isa String
        @test k + 30 == 30 + k
        @test string(k, 30) isa String
        @test k + 31 == 31 + k
        @test string(k, 31) isa String
        @test k + 32 == 32 + k
        @test string(k, 32) isa String
        @test k + 33 == 33 + k
        @test string(k, 33) isa String
        @test k + 34 == 34 + k
        @test string(k, 34) isa String
        @test k + 35 == 35 + k
        @test string(k, 35) isa String
        @test k + 36 == 36 + k
        @test string(k, 36) isa String
        @test k + 37 == 37 + k
        @test string(k, 37) isa String
        @test k + 38 == 38 + k
        @test string(k, 38) isa String
        @test k + 39 == 39 + k
        @test string(k, 39) isa String
        @test k + 40 == 40 + k
        @test string(k, 40) isa String
        @test k + 41 == 41 + k
        @test string(k, 41) isa String
        @test k + 42 == 42 + k
        @test string(k, 42) isa String
        @test k + 43 == 43 + k
        @test string(k, 43) isa String
        @test k + 44 == 44 + k
        @test string(k, 44) isa String
        @test k + 45 == 45 + k
        @test string(k, 45) isa String
        @test k + 46 == 46 + k
        @test string(k, 46) isa String
        @test k + 47 == 47 + k
        @test string(k, 47) isa String
        @test k + 48 == 48 + k
        @test string(k, 48) isa String
        @test k + 49 == 49 + k
        @test string(k, 49) isa String
        @test k + 50 == 50 + k
        @test string(k, 50) isa String
        @test k + 51 == 51 + k
        @test string(k, 51) isa String
        @test k + 52 == 52 + k
        @test string(k, 52) isa String
        @test k + 53 == 53 + k
        @test string(k, 53) isa String
        @test k + 54 == 54 + k
        @test string(k, 54) isa String
        @test k + 55 == 55 + k
        @test string(k, 55) isa String
        @test k + 56 == 56 + k
        @test string(k, 56) isa String
        @test k + 57 == 57 + k
        @test string(k, 57) isa String
        @test k + 58 == 58 + k
        @test string(k, 58) isa String
        @test k + 59 == 59 + k
        @test string(k, 59) isa String
    end
end

println("@@ thunk_frame_bytes ", SPREF - SPBIG)
