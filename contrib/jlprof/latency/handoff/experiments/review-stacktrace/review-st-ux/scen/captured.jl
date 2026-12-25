using Serialization
cf2(x) = x > 0 ? throw(ArgumentError("captured $x")) : x
cf1(x) = cf2(x) + 1
try
    cf1(1)
catch e
    bt = catch_backtrace()
    ce = CapturedException(e, bt)
    showerror(stdout, ce); println()
    println(length(ce.processed_bt), " processed frames")
    io = IOBuffer(); serialize(io, ce); seekstart(io); ce2 = deserialize(io)
    showerror(stdout, ce2); println()
    te = try; fetch(@async cf1(1)); catch err; err; end
    io = IOBuffer(); serialize(io, te.task.result); seekstart(io)
    showerror(stdout, deserialize(io)); println()
    st = stacktrace(bt)
    io = IOBuffer(); serialize(io, st); seekstart(io); st2 = deserialize(io)
    println(st == st2, " ", length(st))
    println(sprint(Base.show_backtrace, st2))
    # StackTraces helpers on skipped traces
    println(StackTraces.remove_frames!(copy(st), :cf2)[1])
    println(first(StackTraces.remove_frames!(copy(st), Main)))
    println(any(f -> StackTraces.is_top_level_frame(f), st))
    println([StackTraces.frame_method_or_module(f) isa Union{Method,Module} for f in st[1:3]])
end
