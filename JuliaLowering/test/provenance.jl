using JuliaLowering: compress_sbt, uncompress_sbt, SourceByteTable,
    add_debuginfo!

test_mod = Module()

function test_byte_precise(di::Core.DebugInfo, nstmts::Int)
    for i in 1:nstmts
        sl = Base.Compiler.source_location(di, i)
        @test sl.byte > 0      context=di
        @test sl.byte_end > 0  context=di
        @test sl.col > 0       context=di
        @test sl.col_end > 0   context=di
        @test sl.line > 0      context=di
        @test sl.line_end > 0  context=di
    end
end

@testset "SourceByteTable roundtrip" begin
    st_thunk = jl_lower(test_mod, JuliaSyntax.parsestmt(SyntaxTree, "1 + 2 - \n 3"); edition=JL_NEW_EDITION)
    st = st_thunk[1]
    JuliaLowering.@jl_assert head(st_thunk) === :thunk &&
        head(st) === :code_info (st_thunk, "fix this brittle test")
    add_debuginfo!(st)
    csbt = st.meta[:debuginfo]
    usbt = uncompress_sbt(csbt)
    cusbt = compress_sbt(usbt)
    @test csbt isa Core.DebugInfo
    @test usbt isa SourceByteTable
    @test cusbt isa String
    @test cusbt === csbt.linetable

    @test length(usbt.spans) <= numchildren(st[2]) # lhs is unique locs
    test_byte_precise(csbt, numchildren(st[2]))
end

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
        @test sl.col == length("f_on_line_$i() = ") + 1    # the body, `$i`
    end
end

@testset "Attaching DebugInfo to methods" begin
    local f = JuliaLowering.include_string(test_mod, """
    function f_with_debuginfo(x)
        show(x)
        map(a->a+1, x)
    end
    """)
    di = methods(f)[1].debuginfo
    @test di.linetable isa String
    let nstmts = length(Base._uncompressed_ir(methods(f)[1]).code)
        test_byte_precise(di, nstmts)
    end
end

@testset "Assignments sunk into blocks are located at their last expressions" begin
    function frames_to(f, name)
        frames = try
            Base.invokelatest(f, 1)
            @test false=="expected error"
        catch
            stacktrace(catch_backtrace())
        end
        return frames[1:findfirst(x->x.func===name, frames)]
    end

    let f = JuliaLowering.include_string(test_mod, """
        function f_assign_block_value(x)
            v = begin
                y = x
                sin(y, "a")
            end
            return v
        end
        """)
        fl = Base.StackTraces.frame_location(last(frames_to(f, :f_assign_block_value)))
        @test (fl.line, fl.col) == (4, 9)
    end
    let f = JuliaLowering.include_string(test_mod, raw"""
        macro assign_block(ex)
            quote
                v = $(esc(ex))
                v
            end
        end
        function f_assign_block(x)
            @assign_block begin
                y = x
                sin(y, "a")
            end
        end
        """)
        frames = frames_to(f, :f_assign_block)
        @test frames[end-1].func === Symbol("macro expansion")
        @test Base.StackTraces.frame_location(frames[end-1]).line == 10
    end
    let f = JuliaLowering.eval(test_mod, Meta.parse("""
        function f_assign_block_parsed(x)
            @assign_block begin
                y = x
                sin(y, "a")
            end
        end
        """))
        frames = frames_to(f, :f_assign_block_parsed)
        @test frames[end-1].func === Symbol("macro expansion")
        @test Base.StackTraces.frame_location(frames[end-1]).line == 4
    end
    let f = JuliaLowering.eval(
            test_mod,
            Expr(:function, Expr(:call, :f_assign_block_expr, :x),
                 Expr(:block,
                      LineNumberNode(100, :myfile),
                      Expr(:(=), :v, Expr(:block,
                                          LineNumberNode(200, :myfile),
                                          :(y = x),
                                          LineNumberNode(300, :myfile),
                                          :(sin(y, "a")))),
                      :v)))
        fl = Base.StackTraces.frame_location(last(frames_to(f, :f_assign_block_expr)))
        @test fl.line == 300
    end
end

@testset "Stack traces can read our debuginfo" begin
    f_errors = JuliaLowering.eval(
        test_mod,
        Expr(:function, Expr(:call, :func_throws_at_myfile_200),
             Expr(:block,
                  LineNumberNode(100, :myfile),
                  LineNumberNode(200, :myfile),
                  Expr(:call, :error, "foo"),
                  LineNumberNode(300, :myfile),
                  :(return y * 2))))
    frames = try
        f_errors()
        @test false=="expected error"
    catch err
        stacktrace(catch_backtrace())
    end
    myframe_i = findfirst(x->x.func==:func_throws_at_myfile_200, frames)
    @test myframe_i == 2
    # TODO: line field may disappear
    @test frames[myframe_i].line == 200
end
