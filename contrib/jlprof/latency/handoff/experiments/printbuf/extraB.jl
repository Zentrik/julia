# Variant B: A + the buffer of the last finished print is used again (one slot, taken with an atomic swap)
include(joinpath(@__DIR__, "extraA.jl"))
Core.eval(Base, quote
mutable struct PrintBufSlot
    @atomic buf::Union{Nothing,IOBuffer}
end
const printbuf_slot = PrintBufSlot(nothing)
@noinline function printbuf(@nospecialize(io::IO))
    sink = io isa IOContext ? io.io : io
    use_printbuf(sink)::Bool || return nothing
    buf = @atomicswap printbuf_slot.buf = nothing
    buf === nothing && (buf = IOBuffer(sizehint=256))
    dict = ioproperties(io)::ImmutableDict{Symbol,Any}
    return IOContext{IOBuffer}(buf, ImmutableDict{Symbol,Any}(dict, :printbuf, PrintBuf(buf, sink)))
end
@noinline function with_printbuf(f::F, @nospecialize(io::IO), args...) where {F}
    ctx = printbuf(io)
    if ctx === nothing
        f(io, args...)
    else
        try
            f(ctx, args...)
        finally
            flush_printbuf(ctx)
            length(ctx.io.data) <= 4096 && (@atomic printbuf_slot.buf = ctx.io)
        end
    end
    return nothing
end
end)
