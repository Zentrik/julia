mutable struct Fin; x::Int; end
function mk()
    finalizer(x -> error("finalizer failed for $(x.x)"), Fin(42))
    nothing
end
mk(); mk()
GC.gc(); GC.gc()
atexit(() -> error("atexit hook failed"))
Base.depwarn("old thing is deprecated", :mk)
dep_inner() = Base.depwarn("dep_inner is deprecated, use other", :dep_inner)
dep_outer() = dep_inner()
dep_outer()
println("done")
