# An inferred top-level thunk with a typed atomic modify of an integer field: codegen emits a call of
# `julia.atomicmodify.i64.p11`, which only ExpandAtomicModifyPass turns into real code.
# (No assignment to a new global here: that would put a `latestworld` in front of the loop, after which
# inference does not resolve the `+` and the modify becomes a call of the builtin.)
mutable struct AT; @atomic x::Int; end
const a = AT(0)
let s = 0
    for i in 1:100
        @atomic a.x += i
        s += (@atomic a.x)
    end
    println(s, " ", @atomic a.x)
end
