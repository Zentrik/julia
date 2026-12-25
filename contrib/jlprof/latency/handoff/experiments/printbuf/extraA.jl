# Variant A: `with_printbuf` specialized on the function and the value (static call of the printing code)
Core.eval(Base, quote
@noinline function with_printbuf(f::F, @nospecialize(io::IO), args...) where {F}
    ctx = printbuf(io)
    if ctx === nothing
        f(io, args...)
    else
        try
            f(ctx, args...)
        finally
            flush_printbuf(ctx)
        end
    end
    return nothing
end
end)
