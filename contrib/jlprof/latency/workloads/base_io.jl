# env: none
#= def =#
function fileio()
    d = mktempdir(); n = 0
    for i in 1:20; write(joinpath(d, "f$i.txt"), "content $i\n"^50); end
    for (root, dirs, files) in walkdir(d), f in files
        p = joinpath(root, f); n += filesize(p); s = read(p, String); n += count(==('\n'), s); isfile(p) && endswith(p, ".txt") && (n += length(basename(p)))
    end
    open(joinpath(d, "out.bin"), "w") do io; write(io, rand(UInt8, 1000)); write(io, Int32(5)); end
    b = read(joinpath(d, "out.bin")); l = readlines(joinpath(d, "f1.txt")); st = stat(d); mt = mtime(d); cp(joinpath(d, "f1.txt"), joinpath(d, "g.txt")); mv(joinpath(d, "g.txt"), joinpath(d, "h.txt"))
    out = read(`echo hi`, String); ok = success(`true`); e = get(ENV, "HOME", ""); pth = abspath(relpath(d, tempdir()), ".."); sp = splitext(basename(pth))
    rm(d; recursive = true)
    return n + length(b) + length(l) + st.size + length(out) + ok + length(e) + length(sp[1]) + (mt > 0)
end
#= first =#
fileio()
#= second =#
fileio()
