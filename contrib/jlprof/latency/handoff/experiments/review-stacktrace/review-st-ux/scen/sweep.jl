# Sweep over native code addresses of image CodeInstances and of C symbols.
# ARGS: stride phase outfile  -- methods are selected by objectid(name) % stride == phase, the same ones in every build
using Dates, Printf, Libdl
const STRIDE = parse(Int, get(ARGS, 1, "40"))
const PHASE = parse(Int, get(ARGS, 2, "0"))
const OUT = get(ARGS, 3, "")
const HAS2 = hasmethod(StackTraces.lookup, Tuple{Ptr{Cvoid},Bool})
function collect_cis()
    cis = Core.CodeInstance[]
    Base.visit(Core.methodtable) do m
        m isa Method || return
        objectid(m.name) % STRIDE == PHASE || return
        for mi in Base.specializations(m)
            mi === nothing && continue
            isdefined(mi, :cache) || continue
            ci = mi.cache
            while true
                push!(cis, ci)
                isdefined(ci, :next) || break
                ci = ci.next
            end
        end
    end
    return cis
end
normfile(f::Symbol) = replace(String(f), r"^/opt/jl/(wt/st|build)/" => "<ROOT>/")
key(f) = (f.func, normfile(f.file), endswith(String(f.file), "stacktraces.jl") ? 0 : f.line, f.from_c, f.inlined)
function main()
    cis = collect_cis()
    println("code instances: ", length(cis))
    nimg = 0; nwrap = 0; nspec = 0; mism = 0; nlook = 0; njl = 0; nwrap_c = 0; nwrap_named = 0
    io = OUT == "" ? devnull : open(OUT, "w")
    for i in 1:length(cis)
        ci = cis[i]
        inv = ci.invoke; spec = ci.specptr
        for (kind, p0) in ((:invoke, inv), (:specptr, spec))
            p0 == C_NULL && continue
            for off in (0, 1, 5, 17)
                p = p0 + off
                full = StackTraces.lookup(p)
                nlook += 1
                if kind === :invoke && off == 0
                    # is the invoke pointer inside an image (file is a .so of julia) ?
                    if any(f -> f.linfo === ci, full) && all(f -> f.from_c, full)
                        nwrap += 1
                        full[1].func !== Symbol("") && (nwrap_named += 1)
                    end
                elseif kind === :specptr && off == 0
                    any(f -> !f.from_c, full) && (njl += 1)
                end
                if HAS2
                    skip = StackTraces.lookup(p, true)
                    a = filter(f -> !f.from_c, full); b = filter(f -> !f.from_c, skip)
                    ok = length(a) == length(b) && all(j -> a[j] == b[j] && a[j].linfo === b[j].linfo && a[j].pc == b[j].pc && a[j].debuginfo === b[j].debuginfo, eachindex(a))
                    # with skip, frames that are from C must all be from C in the full lookup too
                    ok &= all(f -> f.from_c, skip) == all(f -> f.from_c, full)
                    if !ok
                        mism += 1
                        mism <= 10 && println("MISMATCH ", kind, "+", off, " ", ci.def, "\n   full=", map(key, full), "\n   skip=", map(key, skip))
                    end
                end
                if off == 5 || off == 0
                    println(io, kind, '+', off, '\t', string(ci.def), '\t', map(key, full))
                end
            end
        end
    end
    println("lookups=", nlook, " invoke-wrappers-in-image(from_c with ci)=", nwrap, " (named: ", nwrap_named, ") specptr-with-julia-frames=", njl, " skip-vs-full mismatches=", mism)
    # C symbols
    libs = ["libjulia-internal", "libjulia", "libc.so.6", "libm.so.6", "libstdc++.so.6", "libLLVM", "libjulia-codegen", "libgmp", "libpcre2-8", "libopenlibm", "libz"]
    syms = [:jl_apply_generic, :jl_gc_collect, :jl_throw, :jl_error, :jl_toplevel_eval_in, :jl_eval_string, :jl_call, :jl_alloc_array_1d, :jl_gc_alloc, :jl_f_tuple, :jl_f__apply_iterate, :jl_invoke, :jl_fptr_args, :jl_fptr_sparam, :jl_fptr_interpret_call, :jl_fptr_const_return, :jl_type_infer, :jl_load, :jl_init, :jl_atexit_hook, :jl_lookup_code_address, :jl_backtrace_from_here, :jl_rethrow, :jl_enter_handler, :jl_pop_handler, :jl_switch, :jl_start_task, :jl_egal, :jl_subtype, :jl_get_nth_field, :jl_new_structv, :jl_box_int64, :jl_symbol, :jl_string_to_array, :malloc, :free, :qsort, :memcpy, :strlen, :printf, :dlopen, :pthread_create, :sin, :cos, :exp, :__libc_start_main, :getenv, :strtod, :write, :read, :mmap, :sigaction, :uv_run, :uv_write, :jl_uv_write, :ios_write, :jl_gmp_alloc, :__gmpz_add, :pcre2_match_8, :jl_getFunctionInfo, :jl_dump_native]
    nfound = 0; cm = 0
    handles = [Libdl.dlopen(l) for l in Libdl.dllist() if occursin(r"libjulia|libc\.so|libm\.so|libstdc|libLLVM|libgmp|libpcre|libopenlibm|libz\.|libuv|libgcc", l)]
    println("libs: ", length(handles))
    for s in syms
        p = C_NULL
        for h in handles
            q = Libdl.dlsym_e(h, s)
            q == C_NULL || (p = q; break)
        end
        p == C_NULL && continue
        nfound += 1
        for off in (0, 4, 13, 40)
            full = StackTraces.lookup(p + off)
            println(io, "C ", s, '+', off, '\t', map(key, full))
            if HAS2
                skip = StackTraces.lookup(p + off, true)
                ok = all(f -> f.from_c, full) && length(skip) == 1 && skip[1].from_c && skip[1].func === Symbol("") && skip[1].linfo === nothing && skip[1].pointer == UInt64(p + off)
                ok || (cm += 1; cm <= 10 && println("C MISMATCH ", s, "+", off, " full=", map(key, full), " skip=", map(key, skip), " file=", skip[1].file, " line=", skip[1].line))
            end
        end
    end
    println("C symbols found=", nfound, " C mismatches=", cm)
    # odd addresses
    for p in (C_NULL, Ptr{Cvoid}(1), Ptr{Cvoid}(typemax(UInt)), Ptr{Cvoid}(typemax(UInt) - 1), pointer_from_objref(Ref(1)), Ptr{Cvoid}(pointer(zeros(4))), Ptr{Cvoid}(cglobal(:jl_options)), Ptr{Cvoid}(cglobal(:jl_nothing)))
        full = StackTraces.lookup(p)
        println(io, "ODD\t", map(key, full))
        if HAS2
            skip = StackTraces.lookup(p, true)
            (map(key, full) == map(key, skip) || all(f -> f.from_c, full) && length(skip) == 1 && skip[1].from_c) || println("ODD MISMATCH full=", map(key, full), " skip=", map(key, skip))
        end
    end
    io === devnull || close(io)
end
t0 = time(); main(); println("elapsed ", round(time() - t0, digits=1), " s")
