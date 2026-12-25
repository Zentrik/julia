# a plain script file, as run by `julia hello_script.jl`
function main()
    xs = [i^2 for i in 1:10]
    println("sum of squares: ", sum(xs))
end
main()
