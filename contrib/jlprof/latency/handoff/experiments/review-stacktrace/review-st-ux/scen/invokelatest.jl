il_target(x) = sqrt(x)
il_mid(x) = Base.invokelatest(il_target, x)
il_top(x) = Base.invoke_in_world(Base.get_world_counter(), il_mid, x)
try
    @invokelatest il_mid(-1.0)
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
try
    invoke(il_target, Tuple{Any}, -2.0)
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
try
    Core._apply_iterate(iterate, il_target, (-4.0,))
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
il_top(-3.0)
