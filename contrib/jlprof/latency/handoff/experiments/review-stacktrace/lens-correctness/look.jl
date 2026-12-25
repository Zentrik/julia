# look.jl MODE OUT (LIB LIST)...   MODE: "0", "1", "01" (skip values looked up per address, in that order), prefix "r" = reverse address order
using Libdl
mode = ARGS[1]; out = ARGS[2]
rev = startswith(mode, "r"); skips = [parse(Int, c) for c in lstrip(mode, 'r')]
function loadbase(path)
    rp = realpath(path)
    lo = typemax(UInt)
    for l in eachline("/proc/self/maps")
        endswith(l, rp) || continue
        lo = min(lo, parse(UInt, split(l, '-')[1], base=16))
    end
    lo == typemax(UInt) && error("not mapped: $rp")
    return lo
end
norm(s) = replace(String(s), r"^/opt/jl/(build|wt/st)/" => "/J/")
function fmt(fr)
    ci = fr[4]
    cis = ci === nothing ? "-" : string(typeof(ci).name.name, ":", ci isa Core.CodeInstance ? string(Base.get_ci_mi(ci).def isa Method ? Base.get_ci_mi(ci).def.name : :toplevel) : "?")
    string(fr[1], "@", norm(fr[2]), ":", fr[3], " ci=", cis, " C=", Int(fr[5]), " inl=", Int(fr[6]), " pc=", fr[7])
end
io = open(out, "w")
i = 3
while i < length(ARGS)
    lib, list = ARGS[i], ARGS[i+1]; global i += 2
    isfile(lib) && !occursin("sys.so", lib) && Libdl.dlopen(lib)
    base = loadbase(lib)
    lines = readlines(list)
    rev && reverse!(lines)
    for l in lines
        off, label = split(l, '\t')
        p = Ptr{Cvoid}(base + parse(UInt, off, base=16))
        for s in skips
            frs = ccall(:jl_lookup_code_address, Any, (Ptr{Cvoid}, Cint), p, s)::Core.SimpleVector
            println(io, basename(lib), " ", label, " skip=", s, " n=", length(frs), " :: ", join((fmt(f) for f in frs), " || "))
        end
    end
end
close(io)
