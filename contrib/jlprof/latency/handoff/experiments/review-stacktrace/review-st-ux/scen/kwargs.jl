kwf(a; b::Int=1, c="x", rest...) = b > 1 ? throw(DomainError(b, "too big")) : a
kwouter(; kw...) = kwf(1; kw...)
splat(args...; kw...) = kwouter(; kw...)
try
    kwf(1; b="notint")
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
try
    kwf(1; b=2, zzz=3)
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
splat(1, 2; b=5, c="y")
