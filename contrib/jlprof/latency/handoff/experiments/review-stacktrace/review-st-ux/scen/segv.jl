@noinline crash(p) = unsafe_load(p)
@noinline lvl(p) = crash(p) + 1
lvl(Ptr{Int}(8))
