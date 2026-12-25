# Size (lowered statements) of every top-level thunk of a file, without running it:
# prints the thunks that today would be compiled (loops, no definitions) with their statement count.
using Test
function has_loop(code)
    for (i, st) in enumerate(code)
        (st isa Core.GotoNode && st.label <= i) && return true
        (st isa Core.GotoIfNot && st.dest <= i) && return true
    end
    false
end
function scan(file)
    m = Module(); Core.eval(m, :(using Test, Random, LinearAlgebra))
    ex = Meta.parseall(read(file, String); filename=file)
    rows = []
    line = 0
    for e in ex.args
        e isa LineNumberNode && (line = e.line; continue)
        (e isa Expr && e.head in (:module, :using, :import, :export)) && continue
        l = try Meta.lower(m, e) catch; nothing end
        (l isa Expr && l.head === :thunk) || continue
        ci = l.args[1]
        push!(rows, (line, length(ci.code), has_loop(ci.code)))
    end
    rows
end
for f in ARGS
    rows = scan(f)
    loops = sort([r for r in rows if r[3]], by=r->-r[2])
    println(basename(f), ": ", length(rows), " thunks, ", length(loops), " with loops; statements in thunks with loops: total ", sum(r[2] for r in loops; init=0),
            "; largest: ", join(["$(r[2])@L$(r[1])" for r in loops[1:min(end,8)]], " "))
end
