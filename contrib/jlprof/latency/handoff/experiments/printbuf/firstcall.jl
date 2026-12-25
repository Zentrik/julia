# First-call cost (compile time) of showing one kind of value on stdout. usage: julia firstcall.jl KIND
kind = ARGS[1]
struct S1; a::Int; b::Vector{Float64}; c::String; end
g(x) = error("boom")
function geterr()
    try
        g(1)
    catch e
        return e, catch_backtrace()
    end
end
const mime = MIME"text/plain"()
work(::Val{:expr}) = (show(stdout, mime, :(function f(x::Int; y = 1); z = x + y * 2; return [z, z^2]; end)); println(stdout, :(a + b)))
work(::Val{:methods}) = show(stdout, mime, methods(sin))
work(::Val{:func}) = (show(stdout, mime, sin); show(stdout, mime, x -> x + 1))
work(::Val{:error}) = ((e, bt) = geterr(); showerror(IOContext(stdout, :limit => true), e, bt))
work(::Val{:disperr}) = ((e, bt) = geterr(); Base.display_error(stdout, e, bt))
work(::Val{:struct}) = (show(stdout, mime, S1(1, [1.5], "s")); println(stdout, S1(2, [2.5], "t")))
work(::Val{:codeinfo}) = show(stdout, mime, first(code_lowered(sin, (Float64,))))
work(::Val{:string}) = (show(stdout, mime, "a string\n"); show(stdout, mime, 1.5); show(stdout, mime, 42); show(stdout, mime, :sym); show(stdout, mime, 'c'))
work(::Val{:array}) = (show(stdout, mime, [1.5 2.5; 3.5 4.5]); show(stdout, mime, [1, 2, 3]))
work(::Val{:dict}) = (show(stdout, mime, Dict(:a => 1)); show(stdout, mime, (1, "a")); show(stdout, mime, Vector{Int}))
Base.cumulative_compile_timing(true)
c0 = Base.cumulative_compile_time_ns()[1]; t0 = time_ns()
work(Val(Symbol(kind)))
c1 = Base.cumulative_compile_time_ns()[1]; t1 = time_ns()
println(stderr, "\n@@ compile_ms ", round((c1 - c0) / 1e6, digits = 1)); println(stderr, "\n@@ wall_ms ", round((t1 - t0) / 1e6, digits = 1))
