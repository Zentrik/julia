const C = Base.Compiler
Core.eval(C, Meta.parseall(read("block.jl", String); filename="block.jl"))
@noinline cold(x) = (println(devnull, x); x + 1)
@noinline thrower(x) = throw(ArgumentError(string("bad ", x)))
@noinline helper(x) = x * 2.5 + sin(x)
function hot(x, flag)
    x < 0 && thrower(x)
    y = helper(x)
    if flag
        y += cold(x)
    end
    return y
end
function looper(xs)
    s = 0.0
    for x in xs
        s += helper(x)
    end
    return s
end
neverret(x) = (helper(x); thrower(x))
function test()
    world = Base.get_world_counter()
    for (f, tt) in ((hot, (Float64, Bool)), (looper, (Vector{Float64},)), (neverret, (Float64,)))
        ci = only(code_typed(f, tt))[1]
        t = C.stmts_throw_only(ci.code)
        l = C.stmts_likely_to_run(ci.code)
        println(f)
        for (i, s) in enumerate(ci.code)
            println("  ", t[i] ? "T" : " ", l[i] ? "L" : " ", " ", s)
        end
    end
    mi = Base.method_instance(hot, (Float64, Bool))
    mi2 = Base.method_instance(neverret, (Float64,))
    r = C.typeinf_ext_toplevel(Any[mi, mi2], UInt[world], false, true)
    codeinfos = r[1]
    println("codeinfos: ", [C.get_ci_mi(x).def.name for x in codeinfos if x isa Core.CodeInstance])
    reasons = IdDict{Core.MethodInstance,UInt8}(mi => C.image_root_reason(mi), mi2 => 0x03)
    println("reason(hot) = ", reasons[mi], " flagbit=", C.mi_precompile_flag(mi), " precompile=", mi.precompile)
    mkpath("tdump")
    for policy in (0, 1, 2)
        ext = Any[]
        kept = C.apply_image_policy(copy(codeinfos), ext, reasons, policy, policy == 0 ? "tdump" : "", Any[Main])
        println("policy ", policy, ": kept ", [C.get_ci_mi(x).def.name for x in kept if x isa Core.CodeInstance],
                " skipped ", [(C.get_ci_mi(x).def.name, typeof(x.inferred)) for x in ext])
    end
    for f in readdir("tdump"; join=true)
        print(read(f, String))
    end
end
Base.invokelatest(test)
