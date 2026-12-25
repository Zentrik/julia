@inline inner(x) = x > 0 ? error("boom $x") : x
@noinline middle(x) = inner(x) + 1
function outer(x)
    y = middle(x)
    return y * 2
end
struct W; v::Int; end
(w::W)(x) = outer(w.v + x)
main() = W(1)(2)
main()
