using Base.StackTraces
const results = Tuple{String,Bool,Int,Int}[]
function check(name, bt)
    a = stacktrace(bt)
    full = stacktrace(bt, true)
    b = filter(fr -> !fr.from_c, full)
    # stricter than ==: also compare linfo, pointer, pc
    same = a == b && length(a) == length(b) && all(i -> a[i].linfo === b[i].linfo && a[i].pointer == b[i].pointer && a[i].pc == b[i].pc, eachindex(a))
    push!(results, (name, same, length(a), length(full)))
    same || (println("MISMATCH in ", name); foreach(println, a); println("--"); foreach(println, b))
end
@noinline leaf() = backtrace()
# 1. plain + dynamic dispatch through jfptr wrappers
@noinline dyn(f) = f()
check("dynamic", dyn(Base.inferencebarrier(leaf)))
# 2. sysimage higher-order functions (map, sort, foreach, mapreduce), kwcall, invokelatest, apply
check("map", map(x -> leaf(), Any[1])[1])
check("sort_by", (r = Ref{Any}(); sort!(Any[2, 1]; by = x -> (r[] = leaf(); x)); r[]))
check("invokelatest", Base.invokelatest(leaf))
check("apply_iterate", Core._apply_iterate(iterate, (args...) -> leaf(), (1, 2)))
check("invoke", invoke(dyn, Tuple{Any}, leaf))
# 3. opaque closure
oc = Base.Experimental.@opaque () -> leaf()
check("opaque_closure", oc())
check("opaque_closure_dyn", Base.inferencebarrier(oc)())
# 4. cfunction callback from C (qsort)
const cb_bt = Ref{Any}()
cmp_cb(a::Ptr{Cint}, b::Ptr{Cint})::Cint = (cb_bt[] = leaf(); Cint(0))
v = Cint[3, 1, 2]
ccall(:qsort, Cvoid, (Ptr{Cint}, Csize_t, Csize_t, Ptr{Cvoid}), v, 3, 4, @cfunction(cmp_cb, Cint, (Ptr{Cint}, Ptr{Cint})))
check("cfunction_qsort", cb_bt[])
# 5. task
check("task", fetch(@async leaf()))
check("threads_spawn", fetch(Threads.@spawn leaf()))
# 6. exception thrown by the runtime (C) and by Base
check("catch_runtime_error", try; Core.throw_methoderror(leaf, 1, 2); catch; catch_backtrace(); end)
check("catch_base_error", try; parse(Int, "x"); catch; catch_backtrace(); end)
check("catch_undefvar", try; Core.eval(Main, :(undefined_variable_xyz + 1)); catch; catch_backtrace(); end)
check("catch_eval_include", try; include_string(Main, "error(\"boom\")"); catch; catch_backtrace(); end)
# 7. generated function + macro expansion + inlining
@generated gen(x) = :(leaf())
check("generated", gen(1))
@inline inl1() = leaf(); @inline inl2() = inl1(); @noinline outer() = inl2()
check("inlined", outer())
# 8. interpreter frames
check("interpreter", Core.eval(Main, :(let; local x = leaf(); x; end)))
check("toplevel", leaf())
# 9. finalizer / atexit-like callbacks through the runtime
r = Ref{Any}(); mutable struct Fin; x::Int; end
let o = Fin(1); finalizer(_ -> (r[] = leaf()), o); finalize(o); end
check("finalizer", r[])
for (n, s, la, lf) in results
    println(rpad(n, 22), s ? "ok   " : "FAIL ", " julia frames=", la, " all frames=", lf)
end
println(all(x -> x[2], results) ? "ALL OK" : "SOME FAILED")
