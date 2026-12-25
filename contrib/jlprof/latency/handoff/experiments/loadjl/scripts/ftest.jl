# First measurements for candidates F (prefetch) and B (source-text walk) with a cold page cache,
# on an unmodified build. The caller drops the page cache before starting julia.
# usage: julia ftest.jl MODE "Pkg1, Pkg2" LISTFILE
#   list    load, then write the cache files (.ji and .so) of everything loaded to LISTFILE
#   plain   `using` as it is
#   ji      posix_fadvise(WILLNEED) on every .ji of LISTFILE, then `using`
#   so      the same for every .so
#   jiso    both
#   hdr     no load: open every .ji and read its header (what validation needs at least)
#   walk    no load: open every .ji, parse the header and walk the source text (what validation does today)
const mode = ARGS[1]
const ex = Meta.parse("using " * ARGS[2])
const listfile = ARGS[3]
ioread() = parse(Int, split(first(filter(startswith("read_bytes"), readlines("/proc/self/io"))))[2])
majflt() = parse(Int, split(read("/proc/self/stat", String))[12])
function willneed(path)
    fd = ccall(:open, Cint, (Cstring, Cint), path, 0)
    fd < 0 && return
    ccall(:posix_fadvise, Cint, (Cint, Int64, Int64, Cint), fd, 0, 0, 3) # POSIX_FADV_WILLNEED
    ccall(:close, Cint, (Cint,), fd)
end
function hdr_all(files)
    n = 0
    for p in files
        open(p, "r") do io
            n += Base.read_cache_header(io) !== nothing
        end
    end
    return n
end
function walk_all(files)
    n = 0
    for p in files
        open(p, "r") do io
            Base.read_cache_header(io) === nothing && return
            r = Base._parse_cache_header(io, p)
            n += length(r[2][2])
        end
    end
    return n
end
if mode == "list"
    Core.eval(Main, ex)
    open(listfile, "w") do io
        for (id, o) in Base.pkgorigins
            p = o.cachepath
            p === nothing && continue
            haskey(Base.loaded_modules, id) || continue
            println(io, p)
            so = Base.ocachefile_from_cachefile(p)
            isfile(so) && println(io, so)
        end
    end
    exit()
end
files = readlines(listfile)
jis = filter(endswith(".ji"), files); sos = filter(!endswith(".ji"), files)
r0 = ioread(); f0 = majflt(); t0 = time_ns()
if mode == "hdr"
    hdr_all(jis)
elseif mode == "walk"
    walk_all(jis)
else
    (mode == "ji" || mode == "jiso") && foreach(willneed, jis)
    (mode == "so" || mode == "jiso") && foreach(willneed, sos)
    tp = time_ns()
    println("@@ prefetch_call_ms ", (tp - t0) / 1e6)
    Core.eval(Main, ex)
end
t1 = time_ns()
println("@@ load_ms ", (t1 - t0) / 1e6)
println("@@ disk_read_mb ", (ioread() - r0) / 2^20)
println("@@ majflt ", majflt() - f0)
