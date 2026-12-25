# env: none
# Time to first error message: showing an exception with its stack trace.
#= def =#
inner(x) = sqrt(x)
outer(v) = map(inner, v)
function report(io)
    try
        outer([1.0, -1.0])
    catch e
        showerror(io, e, catch_backtrace())
    end
    try
        Dict(:a => 1)[:b]
    catch e
        Base.display_error(io, e, catch_backtrace())
    end
    try
        undefined_function_xyz(1)
    catch e
        showerror(io, e, catch_backtrace())
    end
    try
        [1, 2, 3][7] + "a"
    catch e
        showerror(io, e, catch_backtrace())
    end
    try
        1 + "a"
    catch e
        showerror(io, e, catch_backtrace())
    end
end
#= first =#
report(IOBuffer())
#= second =#
report(IOBuffer())
