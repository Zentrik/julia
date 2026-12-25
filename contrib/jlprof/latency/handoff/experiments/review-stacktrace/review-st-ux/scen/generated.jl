@generated function gen_body(x)
    return :(error("in generated body for ", $(string(x))))
end
@generated function gen_gen(x)
    error("in generator for $x")
end
caller1() = gen_body(1)
caller2() = gen_gen(1.0)
try
    caller1()
catch
    Base.display_error(stdout, Base.scrub_repl_backtrace(current_exceptions()))
end
caller2()
