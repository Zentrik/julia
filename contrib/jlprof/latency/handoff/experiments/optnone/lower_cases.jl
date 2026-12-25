function show_lowered(title, str)
    ex = Meta.parse(str)
    l = Meta.lower(Main, ex)
    thk = l.args[1]::Core.CodeInfo
    code = thk.code
    println("=== ", title, "  (", length(code), " stmts)")
    # find loops: backward branches
    back = Tuple{Int,Int}[]
    for (i, st) in enumerate(code)
        if st isa Core.GotoNode && st.label <= i; push!(back, (st.label, i)); end
        if st isa Core.GotoIfNot && st.dest <= i; push!(back, (st.dest, i)); end
    end
    lw = [i for (i, st) in enumerate(code) if st isa Expr && st.head === :latestworld]
    println("  backward branches (target, from): ", back, "   latestworld at: ", lw,
            "   inside loop: ", [i for i in lw if any(t <= i <= f for (t, f) in back)])
    for (i, st) in enumerate(code)
        s = try
            sprint(show, st; context=:limit=>true)
        catch
            "<unprintable>"
        end
        length(s) > 110 && (s = first(s, 110) * "...")
        println("   ", i, ": ", s)
    end
end
show_lowered("closure in loop", "let s = 0.0\n for i in 1:10\n s += sum(x -> x * i, (1.0, 2.0))\n end\n s\n end")
show_lowered("global decl in nested loop", "for j in 1:3\n for i in 1:10\n global s2 += i\n end\n end")
show_lowered("include in loop", "for f in String[]\n include(f)\n end")
show_lowered("comprehension in loop", "let s = 0\n for i in 1:10\n s += sum([i * j for j in 1:3])\n end\n s\n end")
show_lowered("global assigned let", "r1 = let s = 0.0\n for i in 1:10\n s += sqrt(i) * 1.5\n end\n s\n end")
