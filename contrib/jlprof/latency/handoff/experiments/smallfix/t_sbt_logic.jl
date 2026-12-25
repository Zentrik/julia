using Test
const JuliaLowering = Base.JuliaLowering
const JuliaSyntax = Base.JuliaSyntax
using .JuliaLowering: compress_sbt, uncompress_sbt, SourceByteTable, add_debuginfo!
test_mod = Module()
@testset "SourceByteTable keeps the line starts that its spans touch" begin
    # ten lines of four bytes ("abc\n"): line `l` starts at byte `4l-3`
    text = "abc\n"^10
    for (first_index, first_line) in ((1, 1), (1001, 77))
        src = Base.SourceCode(JuliaSyntax.SourceFile(text; filename="some_file.jl",
                                                     first_index, first_line))
        # line numbers and bytes relative to the start of `text`
        function line_table(spans...)
            sbt = SourceByteTable(src, Tuple{Int32,Int32}[s .+ (first_index - 1) for s in spans])
            @test sbt.file === :var"some_file.jl"
            (sbt.line_offset - (first_line - 1), sbt.line_starts .- (first_index - 1))
        end
        @test line_table((1, 3)) == (1, [1])              # in the first line
        @test line_table((38, 39)) == (10, [37])          # in the last line
        @test line_table((40, 40)) == (10, [37])          # the last newline
        @test line_table((17, 20)) == (5, [17])           # a whole line
        @test line_table((18, 18)) == (5, [17])
        @test line_table((20, 21)) == (5, [17, 21])       # over the end of a line
        @test line_table((6, 7), (14, 30)) == (2, [5, 9, 13, 17, 21, 25, 29])
        @test line_table((2, 39), (10, 11)) == (1, collect(1:4:37))
    end

    # The location of a statement does not depend on the source around it
    nlines = 300
    JuliaLowering.include_string(test_mod, join(("f_on_line_$i() = $i" for i in 1:nlines), "\n"),
                                 "many_lines.jl")
    for i in (1, 2, nlines ÷ 2, nlines - 1, nlines)
        m = only(methods(getglobal(test_mod, Symbol(:f_on_line_, i))))
        sbt = uncompress_sbt(m.debuginfo)
        @test sbt.line_offset == i
        @test length(sbt.line_starts) == 1
        sl = Base.Compiler.source_location(m.debuginfo, 1)
        @test (sl.line, sl.line_end) == (i, i)
        @test sl.col == 1
        i == 2 && println(sl, " ", sbt)
    end
end
