# Guard 1: a macro whose expander itself loops over a large expression (the worst case for an
# interpreted expander: all the work is in the statements of the macro body).
#   @walk ex     : explicit work-stack loop in the macro body, counts nodes and symbols (about 12 dynamic calls per node)
#   @tight n     : a counting loop with nothing but `+` and `<` on boxed integers (the tightest loop a macro body can have)
#   @helper ex   : the same walk done in an ordinary function (not affected by the change)
macro walk(ex)
    n = 0; nsym = 0
    stack = Any[ex]
    while !isempty(stack)
        x = pop!(stack)
        n += 1
        if x isa Expr
            for a in x.args
                push!(stack, a)
            end
        elseif x isa Symbol
            nsym += 1
        end
    end
    return :(($n, $nsym))
end
macro tight(n)
    s = 0; i = 0
    while i < n
        i += 1
        s += i
    end
    return s
end
function walkfn(ex)
    n = 0; nsym = 0
    stack = Any[ex]
    while !isempty(stack)
        x = pop!(stack)
        n += 1
        if x isa Expr
            for a in x.args
                push!(stack, a)
            end
        elseif x isa Symbol
            nsym += 1
        end
    end
    return (n, nsym)
end
macro helper(ex)
    r = walkfn(ex)
    return :($r)
end
# a balanced expression with about `target` nodes: nested calls f(a, b, c, ...)
function bigexpr(target)
    leaves = Any[Symbol("x", i) for i in 1:target ÷ 2]
    while length(leaves) > 1
        nxt = Any[]
        for i in 1:4:length(leaves)
            push!(nxt, Expr(:call, :f, leaves[i:min(i + 3, end)]...))
        end
        leaves = nxt
    end
    leaves[1]
end
