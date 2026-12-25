# For signatures given as Julia expressions (one per line on stdin or in a file), say what the running image holds:
# native / inferred+source / inferred-no-source / no-CI.  Run with --compile=min so the lookup compiles nothing.
function ci_state(@nospecialize(tt))
    world = Base.get_world_counter()
    matches = Base._methods_by_ftype(tt, -1, world)
    (matches === nothing || length(matches) != 1) && return "no-unique-match"
    mm = matches[1]::Core.MethodMatch
    mi = Base.specialize_method(mm.method, mm.spec_types, mm.sparams)
    st = "no-CI"
    if isdefined(mi, :cache)
        ci = mi.cache
        while true
            if ci.owner === nothing && ci.max_world == typemax(UInt)
                if ci.invoke != C_NULL
                    return "native"
                elseif isdefined(ci, :inferred)
                    inf = ci.inferred
                    st = (inf isa String || inf isa Core.CodeInfo) ? "inferred+source" : "inferred-no-source"
                end
            end
            isdefined(ci, :next) || break
            ci = ci.next
        end
    end
    return st
end
const IOB = IOBuffer; const IOC = IOContext{IOBuffer}; const TP = MIME"text/plain"
for line in eachline(length(ARGS) > 0 ? ARGS[1] : stdin)
    s = strip(line); (isempty(s) || startswith(s, "#")) && continue
    st = try ci_state(Core.eval(Main, Meta.parse(s))) catch e; "error: " * sprint(showerror, e)[1:min(end, 80)] end
    println(rpad(st, 18), " ", s)
end
