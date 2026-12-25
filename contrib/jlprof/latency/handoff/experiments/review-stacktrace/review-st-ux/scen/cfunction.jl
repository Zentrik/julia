function cmp_cb(a::Ptr{Cint}, b::Ptr{Cint})::Cint
    x = unsafe_load(a); y = unsafe_load(b)
    x == 3 && error("callback saw 3")
    return x < y ? -1 : x > y ? 1 : 0
end
function do_qsort(v)
    cb = @cfunction(cmp_cb, Cint, (Ptr{Cint}, Ptr{Cint}))
    ccall(:qsort, Cvoid, (Ptr{Cint}, Csize_t, Csize_t, Ptr{Cvoid}), v, length(v), sizeof(Cint), cb)
    v
end
jlcb(x) = x > 1 ? throw(BoundsError([1], x)) : x
function via_jl_call(x)
    # jl_apply_generic through a ccall into the runtime
    ccall(:jl_apply_generic, Any, (Any, Ptr{Any}, UInt32), jlcb, Any[x], 1)
end
try
    via_jl_call(5)
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
try
    ccall(:jl_throw, Union{}, (Any,), ErrorException("thrown from ccall jl_throw"))
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
try
    ccall(:jl_error, Union{}, (Cstring,), "from jl_error")
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
do_qsort(Cint[5, 3, 1, 4])
