function mk(n)
    acc = Ref(0)
    return x -> begin
        acc[] += x
        acc[] > n && throw(ArgumentError("closure limit $n"))
        acc[]
    end
end
function drive()
    c = mk(3)
    foreach(c, 1:10)
end
do_it(f) = f()
do_it() do
    drive()
end
