# Inference + Julia-level optimizer only, no LLVM: re-infer the compiler with itself.
const C = Base.Compiler
n = 0
for r in 1:3, name in names(C; all=true)
    isdefined(C, name) || continue
    f = getglobal(C, name); f isa Function || continue
    parentmodule(f) === C || continue
    for m in methods(f)
        m.sig isa DataType || continue
        interp = C.NativeInterpreter(Base.get_world_counter())
        mi = C.specialize_method(m, m.sig, Core.svec())
        try; C.typeinf_code(interp, mi, true); global n += 1; catch; end
    end
end
println("inferred $n")
