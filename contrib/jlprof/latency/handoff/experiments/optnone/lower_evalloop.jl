ex = Meta.parse("for op in (:a, :b)\n @eval \$op(x::Int) = x + 1\nend")
l = Meta.lower(Main, ex)
thk = l.args[1]::Core.CodeInfo
for (i, st) in enumerate(thk.code)
    print(i, ": ")
    if st isa Expr
        print("Expr(:", st.head, ") ")
        for a in st.args
            print(" [", typeof(a), "] ")
            show(IOContext(stdout, :limit=>true), a isa Core.SSAValue || a isa GlobalRef || a isa QuoteNode && !(a.value isa Base.JuliaLowering.SyntaxTree) ? a : summary(a))
        end
        println()
    else
        println(typeof(st), " ", st isa Core.GotoNode || st isa Core.GotoIfNot || st isa Core.SSAValue || st isa Core.SlotNumber || st isa Core.ReturnNode || st isa GlobalRef ? st : summary(st))
    end
end
println("---- numeric loop with global")
ex2 = Meta.parse("for i in 1:10\n global s += i\nend")
l2 = Meta.lower(Main, ex2)
for (i, st) in enumerate(l2.args[1].code); println(i, ": ", st); end
