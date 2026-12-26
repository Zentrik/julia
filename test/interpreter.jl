# This file is a part of Julia. License is MIT: https://julialang.org/license

using Test

# interpreted but inferred/optimized top-level expressions with vars
let code = """
           while true
               try
                   this_is_undefined_29213
                   ed = 0
                   break
               finally
                   break
               end
           end
           print(42)
           """
    @test read(`$(Base.julia_cmd()) --startup-file=no --compile=min -e $code`, String) == "42"
end

let code = "Threads.atomic_add!(Threads.Atomic{Int}(40), 2)"
    @test read(`$(Base.julia_cmd()) --startup-file=no --compile=min -E $code`, String) == "40\n"
end

let p = Pipe(),
    c = pipeline(`$(Base.julia_cmd()) --startup-file=no --compile=min -E 'error()'`, stderr=p)
    proc = run(c, wait=false)
    # skip anything printed before the error, such as an objcache warning (#62800)
    while !eof(p) && !occursin("ERROR:", readline(p)) end
    @test readline(p) == "Stacktrace:"
    wait(proc)
    close(p)
end

# Test generated function behavior in interpreter
@test success(pipeline(`$(Base.julia_cmd()) --compile=min -E 'include("staged.jl")'`; stderr))

# Test contextual execution mechanism in interpreter (#54360)
let compiler_contextual_test = escape_string(joinpath(@__DIR__,"../Compiler/test/contextual.jl"))
    @test success(pipeline(`$(Base.julia_cmd()) --compile=min -E "include(\"$compiler_contextual_test\")"`; stderr))
end

let code = """
    f(args...) = args
    f(1)
    mi = first(Base.method_instances(f, Tuple{Int}, Base.get_world_counter()))
    ci = ccall(:jl_new_codeinst, Ref{Core.CodeInstance},
        (Any, Any, Any, Any, Any, Any, Int32, UInt, UInt, UInt32, Any, Any, Any),
        mi, nothing, Any, Any, nothing, nothing,
        Int32(0), UInt(1), typemax(UInt), UInt32(0), nothing, nothing, Core.svec())
    @assert invoke(f, ci, 42) === (42,)
    print("ok")
    """
    @test read(`$(Base.julia_cmd()) --startup-file=no --compile=min -e $code`, String) == "ok"
end

# Calls of a macro expander that has no code yet run in the interpreter, unless its body or
# the user asks for the compiler
let code = """
    const interp = unsafe_load(cglobal(:jl_fptr_interpret_call_addr, Ptr{Cvoid}))
    isinterpreted(f) = only(methods(f)).unspecialized.cache.invoke === interp
    ex(m, args...) = macroexpand(Main, Expr(:macrocall, m, LineNumberNode(1, :none), args...))
    macro plain(x)
        return esc(x)
    end
    macro loop(n)
        s = 0
        for i in 1:n
            try
                isodd(i) && error("odd")
                s += i
            catch
                s += 1
            end
        end
        return s
    end
    macro vararg(xs...)
        return Expr(:tuple, map(esc, xs)...)
    end
    macro ccalls(x)
        ccall(:jl_gc_safepoint, Cvoid, ())
        return x
    end
    macro forced(x)
        Base.Experimental.@force_compile
        return x
    end
    macro hinted(x)
        return x
    end
    var"@sparam"(::LineNumberNode, ::Module, ::T) where {T} = QuoteNode(T)
    macro fails(x)
        error("no expansion")
    end
    @assert ex(Symbol("@plain"), 1) === 1 && isinterpreted(var"@plain")
    @assert ex(Symbol("@loop"), 100) === 2550 + 50 && isinterpreted(var"@loop")
    @assert ex(Symbol("@vararg"), 1, 2) == :((1, 2)) && isinterpreted(var"@vararg")
    @assert ex(Symbol("@sparam"), 1) == QuoteNode(Int) && isinterpreted(var"@sparam")
    @assert ex(Symbol("@sparam"), :a) == QuoteNode(Symbol)
    @assert ex(Symbol("@ccalls"), 1) === 1 && !isinterpreted(var"@ccalls")
    @assert ex(Symbol("@forced"), 1) === 1 && !isinterpreted(var"@forced")
    # `precompile` still makes native code, which later calls use
    @assert precompile(var"@hinted", (LineNumberNode, Module, Int))
    @assert ex(Symbol("@hinted"), 1) === 1 && !isinterpreted(var"@hinted")
    # the expander's frame is in the backtrace
    frames = try
        ex(Symbol("@fails"), 1)
    catch
        stacktrace(catch_backtrace())
    end
    @assert any(fr -> fr.func === Symbol("@fails") && !fr.from_c, frames)
    # redefinition
    @eval macro plain(x)
        return 2
    end
    @assert ex(Symbol("@plain"), 1) === 2
    print("ok")
    """
    cmd = `$(Base.julia_cmd()) --startup-file=no --compile=yes --track-allocation=none`
    @test read(`$cmd -e $code`, String) == "ok"
end
