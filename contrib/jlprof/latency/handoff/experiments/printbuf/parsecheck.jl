function haserr(e)
    e isa Expr || return false
    (e.head === :error || e.head === :incomplete) && return true
    return any(haserr, e.args)
end
for f in ARGS
    ex = Meta.parseall(read(f, String); filename = f, mod = Base)
    println(f, ": ", haserr(ex) ? "PARSE ERROR" : "ok")
end
