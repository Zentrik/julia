# errors that involve runtime (C) frames between Julia frames
struct BadShow end
Base.show(io::IO, ::BadShow) = error("show failed")
mutable struct Fin; x::Int; end
macro show_err(ex)
    quote
        try
            $(esc(ex))
        catch
            Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
        end
    end
end
@show_err string(BadShow())
@show_err sprint(show, MIME"text/plain"(), [BadShow()])
@show_err eval(:(undefined_var_xyz + 1))
@show_err include_string(Main, "1 +\n")
@show_err Core.eval(Main, Expr(:call, :error, "from eval"))
@show_err Meta.parse("(1,2")
@show_err @eval begin
    function redef_me() error("in @eval-defined fn") end
    redef_me()
end
@show_err macroexpand(Main, :(@nonexistent_macro 1))
@show_err getfield(1, :x)
@show_err Core.Intrinsics.bitcast(Int8, 1.0)
@show_err ccall(:jl_typeassert, Cvoid, (Any, Any), 1, String)
@show_err Base.typeassert(1, String)
@show_err tuple(1, 2)[3]
@show_err Core.throw_inexacterror(:convert, Int8, 300)
@show_err applicable_missing_fn(1)
@show_err (() -> throw(InterruptException()))()
@show_err finalizer(x -> error("finalizer"), Fin(1)) === nothing && error("after finalizer registration")
@show_err Base.require(Main, :NoSuchPackageXyz)
