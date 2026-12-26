# This file is a part of Julia. License is MIT: https://julialang.org/license

compile_hint(@nospecialize(argt::Type)) = ccall(:jl_compile_hint, Int32, (Any,), hint_call_signature(argt)) != 0

# Utility functions for type manipulation
function count_union_components(t::Union)
    count = 0
    while true
        count += 1
        t = t.b
        if !isa(t, Union)
            count += 1
            break
        end
    end
    return count
end

function nth_union_component(t::Union, n::Int)
    current = 1
    while current < n && isa(t, Union)
        current += 1
        t = t.b
    end
    if current == n
        return isa(t, Union) ? t.a : t
    else
        error("Index out of bounds for Union type")
    end
end

# Port of _compile_all_tvar_union
# f(...) where {T<:Union{...}} is a common pattern
function compile_all_tvar_union(methsig)
    tvarslen = unionall_depth(methsig)
    if tvarslen == 0
        return compile_hint(methsig)
    end

    sigbody = methsig
    env = Vector{Any}(undef, 2 * tvarslen)
    idx = Vector{Int}(undef, tvarslen)

    # Initialize environment
    for i in 1:tvarslen
        if !isa(sigbody, UnionAll)
            return false
        end
        idx[i] = 1
        var = sigbody.var
        env[2*i - 1] = var

        # Get upper bound
        tv = var
        while isa(tv, TypeVar)
            tv = tv.ub
        end

        # Any as TypeVar is common and not useful here to try to analyze further
        if isabstracttype(tv) && !isType(tv)
            return false
        end

        env[2*i] = tv
        sigbody = sigbody.body
    end

    all_success = true
    incr = false

    while !incr
        # Generate all combinations
        for i in 1:tvarslen
            incr = true
            tv = env[2*i - 1]
            while isa(tv, TypeVar)
                tv = tv.ub
            end

            if isa(tv, Union)
                l = count_union_components(tv)
                j = idx[i]
                env[2*i] = nth_union_component(tv, j)
                j += 1

                if incr
                    if j > l
                        idx[i] = 1
                    else
                        idx[i] = j
                        incr = false
                    end
                end
            end
        end

        # Try to instantiate and compile
        sig = try
                ccall(:jl_instantiate_type_with, Any, (Any, Ptr{Any}, Cint),
                        sigbody, env, tvarslen)
            catch
                nothing
            end
        if isa(sig, DataType) && ccall(:jl_has_concrete_subtype, Cint, (Any,), sig) != 0
            success = compile_hint(sig)
            all_success = all_success && success
        else
            all_success = false
        end
    end

    return all_success
end

# Port of _compile_all_union
function compile_all_union(sig)
    sigbody = unwrap_unionall(sig)::DataType

    if !isa(sigbody, Type) || !isa(sigbody, DataType)
        return compile_all_tvar_union(sig)
    end

    count_unions = 0
    union_size = 1
    params = sigbody.parameters

    for ty in params
        if isa(ty, Union)
            count_unions += 1
            union_size *= count_union_components(ty)
        elseif isa(ty, DataType) &&
               ((!isconcretetype(ty) || iskindtype(ty)) && !isType(ty))
            return false  # no amount of union splitting will help
        end
    end

    if union_size <= 1 || union_size > 8
        return compile_all_tvar_union(sig)
    end

    idx = zeros(Int, count_unions)
    all_success = true

    incr = false
    while !incr
        # Generate parameter combinations
        new_params = Vector{Any}(undef, length(params))
        idx_ctr = 1
        incr = true

        for (i, ty) in enumerate(params)
            if isa(ty, Union)
                l = count_union_components(ty)
                j = idx[idx_ctr]
                new_params[i] = nth_union_component(ty, j + 1)  # 1-based indexing
                j += 1

                if incr
                    if j >= l
                        idx[idx_ctr] = 0
                    else
                        idx[idx_ctr] = j
                        incr = false
                    end
                end
                idx_ctr += 1
            else
                new_params[i] = ty
            end
        end

        # Create new signature and try to compile
        # Reconstruct tuple type
        new_sigbody = Tuple{new_params...}
        # Rewrap in UnionAll if needed
        methsig = rewrap_unionall(new_sigbody, sig)
        success = compile_all_tvar_union(methsig)
        all_success = all_success && success
    end
    return all_success
end

# Complete method collection implementation
function collect_all_method_defs(newmodules)
    allmeths = Any[]
    worklist = newmodules === nothing ? nothing : newmodules::Vector{Any}

    function method_visitor(@nospecialize(method))
        method = method::Method
        if worklist !== nothing
            found = false
            for mod in worklist
                if mod === method.module
                    found = true
                    break
                end
            end
            found || return true
        end
        if isdefined(method, :external_mt)
            return true  # Continue iteration
        end
        push!(allmeths, method)
        return true
    end

    # Always visit the global method table first
    visit(method_visitor, Core.methodtable)

    return allmeths
end

function infer_all_method_defs!(all::Bool, allmeths, world::UInt, worklist)
    # Process collected methods and create method instances
    for m in allmeths
        m = m::Method

        # Skip macro methods unless specifically requested
        if !all && !iszero(ccall(:jl_method_is_macro, Cint, (Any,), m))
            continue
        end

        if !isdefined(m, :source)
            continue
        end

        # Check if this method has a single compilable specialization
        if isa(m.sig, DataType) && isa_compileable_sig(m.sig, Core.svec(), m)
            # Method has a single compilable specialization, e.g. its definition
            # signature is concrete. in this case we can just hint it.
            ccall(:jl_compile_method_sig, Cvoid, (Any, Any, Any, Csize_t),
                  m, hint_call_signature(m.sig), Core.svec(), world)
        else
            # Try to create leaf signatures using union expansion from the signature declaration and compile those
            compile_all_union(m.sig)

            if all
                # Also compile fully generic fallback if requested
                unspec = ccall(:jl_get_unspecialized, Any, (Any,), m)
                if unspec !== nothing
                    push!(worklist, unspec)
                end

            end
        end
    end
end

struct CCallableConflict <: Exception
    msg::String
end

# Add the C entry point requested for `method` with `@ccallable` to `worklist`, unless the
# method has been deleted or replaced since. The output can only define each C symbol once,
# so it is an error for two methods to request the same name.
function enqueue_ccallable!(worklist, names::IdDict{Symbol,Method}, method::Method)
    isdefined(method, :ccallable) || return
    ccallable = method.ccallable
    ccallable === nothing && return
    ReinferUtils.method_is_latest_which(method) || return
    ft = unwrap_unionall(ccallable[2]).parameters[1]::DataType
    name = length(ccallable) > 2 ? Symbol(ccallable[3]::String) : ft.name.singletonname
    prev = get(names, name, method)
    if prev !== method
        throw(CCallableConflict(string("@ccallable: the C symbol \"", name, "\" is defined by both `",
            prev.module, ".", prev.name, "` at ", prev.file, ":", prev.line, " and `",
            method.module, ".", method.name, "` at ", method.file, ":", method.line)))
    end
    names[name] = method
    push!(worklist, ccallable)
    return
end

function enqueue_specializations!(all::Bool, newmethods, worklist)
    ccallable_names = IdDict{Symbol,Method}()
    for method in newmethods
        method = method::Method

        # skip all macros
        if !all && !iszero(ccall(:jl_method_is_macro, Cint, (Any,), method))
            continue
        end

        # Check for special methods that should always be compiled
        if (method.name === :__init__ || isdefined(method, :ccallable)) && isdispatchtuple(method.sig)
            # Get method instance for __init__ methods and @ccallable functions
            mi = specialize_method(method, method.sig, Core.svec())::MethodInstance
            push!(worklist, mi)
        else
            # Process existing specializations
            specializations = method.specializations
            if isa(specializations, Core.SimpleVector)
                for i = 1:length(specializations)
                    mi = specializations[i]
                    if mi !== nothing
                        enqueue_specialization!(all, worklist, mi::MethodInstance)
                    end
                end
            elseif isa(specializations, MethodInstance)
                enqueue_specialization!(all, worklist, specializations)
            end
        end

        # Handle ccallable methods
        enqueue_ccallable!(worklist, ccallable_names, method)
    end
end

function enqueue_specialization!(all::Bool, worklist, mi::MethodInstance)
    if mi.precompile
        push!(worklist, mi)
        return true
    end
    codeinst = isdefined(mi, :cache) ? mi.cache : nothing
    while codeinst !== nothing
        do_compile = false
        if codeinst.owner !== nothing
            # This code instance is from a foreign interpreter, so we skip it
        elseif use_const_api(codeinst) # Check if invoke is jl_fptr_const_return
            do_compile = true
        elseif codeinst.invoke != C_NULL
            do_compile = true
        elseif !do_compile && isdefined(codeinst, :inferred)
            inferred = codeinst.inferred
            # Check compilation options and inlining cost
            if (all || inferred === nothing ||
                ((isa(inferred, String) || isa(inferred, CodeInfo) || isa(inferred, UInt8)) &&
                 ccall(:jl_ir_inlining_cost, UInt16, (Any,), inferred) == typemax(UInt16)))
                do_compile = true
            end
        end
        if do_compile
            push!(worklist, mi)
            return true
        end
        # Move to the next code instance in the chain
        codeinst = isdefined(codeinst, :next) ? codeinst.next : nothing
    end
    return true
end

# Experiment: which code of a package image gets native code.
#
# JULIA_IMAGE_POLICY=default|nothrowonly|ranonly chooses what `collect_and_infer_code` hands
# to codegen for a package image. JULIA_IMAGE_DUMP=<dir> writes a line for every
# CodeInstance that the default policy compiles: why it is compiled and how large it is.
# JULIA_IMAGE_KEEP_IR=0 drops the source of the code that a policy leaves out (it is kept
# otherwise, so that it compiles without inference when first called). All are read when an
# image is written.
const IMAGE_POLICY_DEFAULT = 0
const IMAGE_POLICY_NOTHROWONLY = 1 # leave out callees reached only where their caller throws
const IMAGE_POLICY_RANONLY = 2     # only what ran, constants and what `precompile` asked for

function image_getenv(name::String)
    p = ccall(:getenv, Ptr{UInt8}, (Cstring,), name)
    return p == C_NULL ? "" : unsafe_string(p)
end

function image_policy()
    policy = image_getenv("JULIA_IMAGE_POLICY")
    policy == "nothrowonly" && return IMAGE_POLICY_NOTHROWONLY
    policy == "ranonly" && return IMAGE_POLICY_RANONLY
    return IMAGE_POLICY_DEFAULT
end

# Why a MethodInstance is queued for the image (see enqueue_specialization!), the strongest
# reason if several apply
const IMAGE_ROOT_NONE  = 0x00 # it is not: other queued code reaches it
const IMAGE_ROOT_INFER = 0x01 # inferred only, and its source is not inlineable
const IMAGE_ROOT_MIBIT = 0x02 # the runtime set `precompile`, but no compiled code is left
const IMAGE_ROOT_FLAG  = 0x03 # `precompile` (or a compile hint) asked for it
const IMAGE_ROOT_CONST = 0x04 # it returns a constant
const IMAGE_ROOT_RAN   = 0x05 # it was compiled before the image is written

# JL_MI_FLAGS_MASK_PRECOMPILED, which `precompile` sets and the runtime does not (the field
# holds several bits but is declared as a Bool, so read the byte)
mi_precompile_flag(mi::MethodInstance) =
    (unsafe_load(Ptr{UInt8}(pointer_from_objref(mi)) + fieldoffset(MethodInstance, 7)) & 0x01) != 0x00

function image_root_reason(mi::MethodInstance)
    reason = IMAGE_ROOT_NONE
    codeinst = isdefined(mi, :cache) ? mi.cache : nothing
    while codeinst !== nothing
        if codeinst.owner !== nothing
            # from a foreign interpreter
        elseif use_const_api(codeinst)
            reason = max(reason, IMAGE_ROOT_CONST)
        elseif codeinst.invoke != C_NULL
            reason = max(reason, IMAGE_ROOT_RAN)
        elseif isdefined(codeinst, :inferred)
            inferred = codeinst.inferred
            if (inferred === nothing ||
                ((isa(inferred, String) || isa(inferred, CodeInfo) || isa(inferred, UInt8)) &&
                 ccall(:jl_ir_inlining_cost, UInt16, (Any,), inferred) == typemax(UInt16)))
                reason = max(reason, IMAGE_ROOT_INFER)
            end
        end
        codeinst = isdefined(codeinst, :next) ? codeinst.next : nothing
    end
    if mi.precompile
        reason = max(reason, mi_precompile_flag(mi) ? IMAGE_ROOT_FLAG : IMAGE_ROOT_MIBIT)
    end
    return reason
end

# The reason of each MethodInstance that `worklist` gives to compile
function image_root_reasons(worklist::Vector{Any}, world::UInt)
    reasons = IdDict{MethodInstance,UInt8}()
    for item in worklist
        item isa MethodInstance || continue
        reason = image_root_reason(item)
        mi = process_method_instance_for_compilation(item, world)
        mi === nothing && continue
        mi === item || (reason = max(reason, image_root_reason(mi)))
        reasons[mi] = max(reason, get(reasons, mi, IMAGE_ROOT_NONE))
    end
    return reasons
end

"""
    stmts_throw_only(code::Vector{Any}) -> Vector{Bool}

Whether each statement of `code` is in a block that only leads to a throw: no path from it
reaches a return. In code that never returns, these are the blocks that every path leaves
through an `unreachable`, so not those of a loop that may run forever.
"""
function stmts_throw_only(code::Vector{Any})
    blocks = compute_basic_blocks(code).blocks
    nblocks = length(blocks)
    returns = fill(false, nblocks) # a return can be reached from the block
    work = Int[]
    for b = 1:nblocks
        term = code[last(blocks[b].stmts)]
        if isa(term, ReturnNode) && isdefined(term, :val)
            returns[b] = true
            push!(work, b)
        end
    end
    throws = fill(false, nblocks)
    if !isempty(work)
        while !isempty(work)
            for pred in blocks[pop!(work)].preds
                if pred != 0 && !returns[pred]
                    returns[pred] = true
                    push!(work, pred)
                end
            end
        end
        for b = 1:nblocks
            throws[b] = !returns[b]
        end
    else
        changed = true
        while changed
            changed = false
            for b = nblocks:-1:1
                throws[b] && continue
                succs = blocks[b].succs
                if isempty(succs)
                    term = code[last(blocks[b].stmts)]
                    only_throws = isa(term, ReturnNode) && !isdefined(term, :val)
                else
                    only_throws = true
                    for succ in succs
                        only_throws &= throws[succ]
                    end
                end
                if only_throws
                    throws[b] = changed = true
                end
            end
        end
    end
    stmts = fill(false, length(code))
    for b = 1:nblocks
        throws[b] || continue
        for i in blocks[b].stmts
            stmts[i] = true
        end
    end
    return stmts
end

# Classes of the CodeInstances that the default policy compiles. Those up to
# IMAGE_CLASS_MIBIT are compiled under every policy.
const IMAGE_CLASS_RAN     = 0x01 # compiled before the image is written
const IMAGE_CLASS_RANWAIT = 0x02 # given to the JIT, which has not compiled it yet
const IMAGE_CLASS_CONST   = 0x03 # returns a constant (no native code)
const IMAGE_CLASS_RANMI   = 0x04 # another CodeInstance of its MethodInstance was compiled
const IMAGE_CLASS_FLAG    = 0x05 # `precompile` asked for it
const IMAGE_CLASS_MIBIT   = 0x06 # the runtime asked for it, no compiled code is left
const IMAGE_CLASS_INFER   = 0x07 # inferred only, and not inlineable
const IMAGE_CLASS_EDGE    = 0x08 # only reached from other compiled code
const IMAGE_CLASS_NAMES = ("ran", "ranwait", "const", "ranmi", "flag", "mibit", "infer", "edge")

function image_class(ci::CodeInstance, reason::UInt8)
    use_const_api(ci) && return IMAGE_CLASS_CONST
    if ci_has_invoke(ci)
        return iszero(ccall(:jl_is_compiled_codeinst, Cint, (Any,), ci)) ? IMAGE_CLASS_RANWAIT : IMAGE_CLASS_RAN
    end
    reason >= IMAGE_ROOT_CONST && return IMAGE_CLASS_RANMI
    reason == IMAGE_ROOT_FLAG && return IMAGE_CLASS_FLAG
    reason == IMAGE_ROOT_MIBIT && return IMAGE_CLASS_MIBIT
    reason == IMAGE_ROOT_INFER && return IMAGE_CLASS_INFER
    return IMAGE_CLASS_EDGE
end

# Code left out of the native code is compiled when it is first called. Store its source
# compressed, which is the form an image with native code keeps (see should_store_source
# in staticdata.c), unless inference already did.
function keep_skipped_source!(ci::CodeInstance, src::CodeInfo)
    def = get_ci_mi(ci).def
    def isa Method || return
    inferred = @atomic :monotonic ci.inferred
    inferred isa String && return
    inferred isa CodeInfo && (src = inferred)
    # the compressed form names the edges of the CodeInstance by their index
    isdefined(ci, :edges) && src.edges === ci.edges || return
    @atomic :release ci.inferred = ccall(:jl_compress_ir, String, (Any, Any), def, src)
    return
end

function dump_image_code(dir::String, modules::Vector{Any}, cis::Vector{CodeInstance},
                         srcs::Vector{CodeInfo}, class::Vector{UInt8}, nsites::Vector{Int},
                         nthrowsites::Vector{Int}, nlikelysites::Vector{Int},
                         keep_nothrow::Vector{Bool}, keep_ran::Vector{Bool})
    io = Base.IOBuffer()
    for k = 1:length(cis)
        ci = cis[k]
        mi = get_ci_mi(ci)
        def = mi.def
        src = srcs[k]
        external = def isa Method && ccall(:jl_object_in_image, UInt8, (Any,), def) != 0
        Base.print(io, Base.string(UInt(pointer_from_objref(ci)); base = 16), '\t',
                   IMAGE_CLASS_NAMES[class[k]], '\t', length(src.code), '\t',
                   nsites[k], '\t', nthrowsites[k], '\t', nlikelysites[k], '\t',
                   Int(keep_nothrow[k]), '\t', Int(keep_ran[k]), '\t', Int(external), '\t',
                   Int(ci_from_image(ci)), '\t', Int(src.inlining_cost), '\t')
        try
            if def isa Method
                Base.print(io, def.module, '\t', def.name, '\t', mi.specTypes)
            else
                Base.print(io, def, "\ttoplevel\t")
            end
        catch
            Base.print(io, "?\t?\t?")
        end
        Base.print(io, '\n')
    end
    name = isempty(modules) ? "none" : string(nameof(modules[1]::Module))
    path = string(dir, "/", name, ".", ccall(:getpid, Cint, ()), ".cis.tsv")
    Base.open(path, "w") do f
        Base.write(f, Base.take!(io))
    end
    return
end

# Apply JULIA_IMAGE_POLICY to the code collected for a package image: returns the
# `codeinfos` to compile, and adds the CodeInstances left out to `ext_cis`, which the image
# stores without native code. `reasons` is from `image_root_reasons`.
function apply_image_policy(codeinfos::Vector{Any}, ext_cis::Vector{Any},
                            reasons::IdDict{MethodInstance,UInt8}, policy::Int, dumpdir::String,
                            modules::Vector{Any})
    # the CodeInstances that the default policy compiles, and their source
    cis = CodeInstance[]
    srcs = CodeInfo[]
    index = IdDict{CodeInstance,Int}()
    mi_index = IdDict{MethodInstance,Int}()
    i = 1
    while i <= length(codeinfos)
        item = codeinfos[i]
        if item isa CodeInstance
            push!(cis, item)
            push!(srcs, codeinfos[i + 1]::CodeInfo)
            index[item] = length(cis)
            get!(mi_index, get_ci_mi(item), length(cis))
            i += 2
        else
            i += 1
        end
    end
    n = length(cis)
    class = Vector{UInt8}(undef, n)
    for k = 1:n
        class[k] = image_class(cis[k], get(reasons, get_ci_mi(cis[k]), IMAGE_ROOT_NONE))
    end

    # The `:invoke` call sites between them: whether each is in a block that only leads to
    # a throw, and whether it is likely to run when its caller does (as for the JIT)
    need_likely = policy == IMAGE_POLICY_RANONLY || !isempty(dumpdir)
    callees = Vector{Vector{Int}}(undef, n)
    inthrow = Vector{Vector{Bool}}(undef, n)
    islikely = Vector{Vector{Bool}}(undef, n)
    nsites = fill(0, n)
    nthrowsites = fill(0, n)
    nlikelysites = fill(0, n)
    for k = 1:n
        code = srcs[k].code
        throws = stmts_throw_only(code)
        likely = need_likely ? stmts_likely_to_run(code) : throws
        callees[k] = Int[]
        inthrow[k] = Bool[]
        islikely[k] = Bool[]
        for j = 1:length(code)
            stmt = code[j]
            isexpr(stmt, :(=)) && (stmt = stmt.args[2])
            modify = isexpr(stmt, :invoke_modify)
            modify || isexpr(stmt, :invoke) || continue
            edge = stmt.args[1]
            edge isa CodeInstance || continue
            callee = get(index, edge, 0)
            # codegen also links a call to an equivalent CodeInstance that it compiles
            callee == 0 && (callee = get(mi_index, get_ci_mi(edge), 0))
            (callee == 0 || callee == k) && continue
            site_throws = !modify && throws[j]
            site_likely = modify || (need_likely && likely[j])
            push!(callees[k], callee)
            push!(inthrow[k], site_throws)
            push!(islikely[k], site_likely)
            nsites[callee] += 1
            site_throws && (nthrowsites[callee] += 1)
            site_likely && (nlikelysites[callee] += 1)
        end
    end

    # nothrowonly leaves out what some throwing call site reaches, and no chain of other
    # call sites from code that is kept
    work = Int[]
    viathrow = fill(false, n)
    for k = 1:n
        for s = 1:length(callees[k])
            callee = callees[k][s]
            if inthrow[k][s] && !viathrow[callee]
                viathrow[callee] = true
                push!(work, callee)
            end
        end
    end
    while !isempty(work)
        for callee in callees[pop!(work)]
            if !viathrow[callee]
                viathrow[callee] = true
                push!(work, callee)
            end
        end
    end
    keep_nothrow = fill(false, n)
    for k = 1:n
        if class[k] <= IMAGE_CLASS_MIBIT || !viathrow[k]
            keep_nothrow[k] = true
            push!(work, k)
        end
    end
    while !isempty(work)
        k = pop!(work)
        for s = 1:length(callees[k])
            callee = callees[k][s]
            if !inthrow[k][s] && !keep_nothrow[callee]
                keep_nothrow[callee] = true
                push!(work, callee)
            end
        end
    end

    # ranonly keeps what ran, constants and what `precompile` asked for, and what they call
    # where it is likely to run: what the JIT compiles when asked to compile them
    keep_ran = fill(false, n)
    for k = 1:n
        if class[k] <= IMAGE_CLASS_MIBIT
            keep_ran[k] = true
            push!(work, k)
        end
    end
    while !isempty(work)
        k = pop!(work)
        for s = 1:length(callees[k])
            callee = callees[k][s]
            if islikely[k][s] && !keep_ran[callee]
                keep_ran[callee] = true
                push!(work, callee)
            end
        end
    end

    isempty(dumpdir) || dump_image_code(dumpdir, modules, cis, srcs, class, nsites, nthrowsites,
                                        nlikelysites, keep_nothrow, keep_ran)
    policy == IMAGE_POLICY_DEFAULT && return codeinfos

    keep = policy == IMAGE_POLICY_RANONLY ? keep_ran : keep_nothrow
    keep_ir = image_getenv("JULIA_IMAGE_KEEP_IR") != "0"
    kept = Any[]
    i = 1
    k = 0
    while i <= length(codeinfos)
        item = codeinfos[i]
        if item isa CodeInstance
            k += 1
            if keep[k]
                push!(kept, item)
                push!(kept, codeinfos[i + 1])
            else
                keep_ir && keep_skipped_source!(item, srcs[k])
                push!(ext_cis, item)
            end
            i += 2
        else
            push!(kept, item)
            i += 1
        end
    end
    return kept
end

# TODO: take the image kind as an argument instead of reading the `--output-*` options
generating_package_image() = JLOptions().incremental != 0

function _collect_and_infer_code(worlds::Vector{UInt}; trim::Bool, compile_all::Bool)
    isempty(worlds) && throw(ArgumentError("no world to infer the code in"))
    worlds = sort!(copy(worlds)) # oldest first
    latestworld = worlds[end]

    # TODO: Downstream method collection behavior still depends implicitly on whether
    # this is for pkgimage versus sysimage generation (e.g. collect "newly-inferred",
    # infer_all_method_defs!, etc). We should fix this to expose these policy differences
    # as explicit knobs and use package versus system image only to determine the output
    # format / serialization (not policy).
    package_image = generating_package_image()
    modules = ccall(:jl_image_worklist, Any, ())::Vector{Any}
    init_order = ccall(:jl_image_init_order, Any, (Any,), modules)::Vector{Any}
    worklist = package_image ? modules : nothing

    package_image && (trim || compile_all) &&
        throw(ArgumentError("only a system image can be trimmed or compile all methods"))

    # Step 1: Precompile all __init__ methods that will be required
    for mod in init_order
        if Core.invoke_in_world(latestworld, isdefined, mod, :__init__)
            f = Core.invoke_in_world(latestworld, getglobal, mod, :__init__)
            # Get module compile setting
            setting = ccall(:jl_get_module_compile, Cint, (Any,), mod)
            # When trimming, the entrypoint list is the only thing that keeps `__init__`
            # alive so keep them regardless of compile option
            if setting != JL_OPTIONS_COMPILE_OFF && (trim || setting != JL_OPTIONS_COMPILE_MIN)
                tt = Tuple{Core.Typeof(f)}
                compile_hint(tt)
                trim && add_entrypoint(tt)
            end
        end
    end

    # Step 2: Collect all method definitions, filtered by worklist if provided
    newmethods = collect_all_method_defs(worklist)

    # Step 3: Collect set of method instances that seem worth compiling
    ext_foreign_cis = []
    on_load_callbacks = []
    specialization_worklist = []
    image_reasons = nothing
    if !trim
        if worklist === nothing
            infer_all_method_defs!(compile_all, newmethods, latestworld, specialization_worklist)
        else
            # Compute new_used using queue_used with global newly_inferred
            new_used = ccall(:jl_compute_new_used_ci, Any, ())
            if new_used !== nothing
                for i in 1:length(new_used::Vector{Any})
                    ci = new_used[i]
                    if ci isa MethodInstance
                        push!(specialization_worklist, ci)
                    elseif ci isa CodeInstance
                        if ci.owner !== nothing
                            # enqueue_specialization will skip over CIs from foreign interpreters
                            # and currently will visit at most one (do_compile) CI per method instance
                            if ci.max_world === typemax(UInt)
                                push!(ext_foreign_cis, ci)
                            end
                        else
                            enqueue_specialization!(compile_all, specialization_worklist, get_ci_mi(ci))
                        end
                    end
                end
            end
        end
        enqueue_specializations!(compile_all, newmethods, specialization_worklist)

        if package_image && (image_policy() != IMAGE_POLICY_DEFAULT ||
                             !isempty(image_getenv("JULIA_IMAGE_DUMP")))
            # before inference adds to what is compiled
            image_reasons = image_root_reasons(specialization_worklist, latestworld)
        end

        # Process the specialization worklist and prepare final tocompile worklist
        tocompile = []
        for item in specialization_worklist
            if isa(item, Core.MethodInstance)
                processed_mi = process_method_instance_for_compilation(item, latestworld)
                if processed_mi !== nothing
                    push!(tocompile, processed_mi)
                end
            else
                # Handle SimpleVector (ccallable entries)
                push!(tocompile, item::Core.SimpleVector)
            end
        end
    else # trimming mode
        # array of MethodInstances and ccallable aliases to include in the output
        tocompile = []
        ccallable_names = IdDict{Symbol,Method}()

        # Process entrypoint method instances
        for mi in _entrypoint_mis
            # Add the method instance to compile list
            push!(tocompile, mi)

            # Check if this method has a ccallable annotation
            enqueue_ccallable!(tocompile, ccallable_names, mi.def::Method)
        end

        # Similar to `__init__()` any (::LazyLibraryCallback)() methods are special and
        # eagerly compiled under trim, so that they can be invoked dynamically. They are
        # compiled after everything else, so that the code only they reach is known.
        matches = _compileable_methods(InternalMethodTable(latestworld), Core.LazyLibraryCallback)
        if matches !== nothing
            for match in matches
                mi = match.second
                mi === nothing || push!(on_load_callbacks, mi)
            end
        end
    end

    # Step 4: Perform type inference on tocompile to create codeinfos
    # and the ordered CodeInstances to place in the method caches of
    # the output image.
    codeinfos, ci_order, on_load_callback_cis = typeinf_ext_toplevel(tocompile, worlds, trim, package_image;
                                                                     callbacks = on_load_callbacks)
    if image_reasons !== nothing
        # experiment (JULIA_IMAGE_POLICY): leave some of it to be compiled when first called.
        # The method caches of the image (`ci_order`) keep what is left out.
        hook = image_getenv("JULIA_IMAGE_POLICY_HOOK")
        if isempty(hook)
            codeinfos = apply_image_policy(codeinfos::Vector{Any}, ext_foreign_cis, image_reasons,
                                           image_policy(), image_getenv("JULIA_IMAGE_DUMP"), modules)
        else
            # development aid: a file whose value is a replacement for `apply_image_policy`
            f = invokelatest(Base.include_string, Core.Main, Base.read(hook, String), hook)
            codeinfos = invokelatest(f, codeinfos, ext_foreign_cis, image_reasons, image_policy(),
                                     image_getenv("JULIA_IMAGE_DUMP"), modules)::Vector{Any}
        end
    end
    return ImageCode(codeinfos, ci_order, ext_foreign_cis, package_image, on_load_callback_cis)

end

struct ImageCode
    codeinfos::Vector{Any}
    ci_order::Vector{Any}        # CIs to store in the method caches, in order
    ext_foreign_cis::Vector{Any} # CIs of foreign interpreters to add to a package image
    package_image::Bool # whether this code links other images' code
    # CIs that only the on-load callbacks of `LazyLibrary`s reach (under `--trim`)
    on_load_callback_cis::IdSet{CodeInstance}
end
ImageCode(codeinfos, ci_order, ext_foreign_cis, package_image) =
    ImageCode(codeinfos, ci_order, ext_foreign_cis, package_image, IdSet{CodeInstance}())

# empty code (used e.g. for images with no native code)
ImageCode() = ImageCode(Any[], Any[], Any[], generating_package_image())

image_code_as_svec(code::ImageCode) = Core.svec(code.codeinfos, code.ci_order, code.ext_foreign_cis)

"""
    Compiler.wait_for_other_tasks()

Wait for all other tasks, pending I/O and timers to finish. Must run on the first thread.
"""
wait_for_other_tasks() = ccall(:jl_task_wait_empty, Cvoid, ())

"""
    Compiler.collect_and_infer_code(worlds; trim, compile_all) -> ImageCode

Collect and infer the code to store in the image being written, in each of `worlds`.
Throws `CCallableConflict` if names collide between `@ccallable`s.

Collection policy is semi-configurable, although it differs implicitly for pkgimages vs.
sysimages. For a sysimage, `trim` keeps only the code reachable from `entrypoint`s and
`compile_all` adds every method with a "compileable" signature (see `isa_compileable_sig`)
"""
function collect_and_infer_code(worlds::Vector{UInt}; trim::Bool, compile_all::Bool)
    typeinf_world = unsafe_load(cglobal(:jl_typeinf_world, UInt))
    start = ccall(:jl_typeinf_timing_begin, UInt64, ())
    try
        return Base.invoke_in_world(typeinf_world, _collect_and_infer_code, worlds; trim,
                                    compile_all)
    finally
        ccall(:jl_typeinf_timing_end, Cvoid, (UInt64, Cint), start, 0)
    end
end

"""
    Compiler.NativeCode

The native code of an image, from [`Compiler.create_native`](@ref).

`NativeCode()` can be used to create a dummy object (no native code) if emitting
a heap-only image.
"""
mutable struct NativeCode
    ptr::Ptr{Cvoid}
    const use_method_roots::Bool
    consumed::Bool # `write_image!` destroys the Module in ptr
    function NativeCode(ptr::Ptr{Cvoid}, use_method_roots::Bool)
        native = new(ptr, use_method_roots, false)
        ptr == C_NULL || Base.finalizer(free_native, native)
        return native
    end
end
NativeCode() = NativeCode(C_NULL, false)

function free_native(native::NativeCode)
    native.ptr == C_NULL || ccall(:jl_free_native, Cvoid, (Ptr{Cvoid},), native.ptr)
    native.ptr = C_NULL
    return nothing
end

"""
    Compiler.create_native(code::ImageCode; use_method_roots = true,
                           link_policy = Pair{ForeignCallID,LinkPolicy}[]) -> NativeCode

Generate the native code for `code`. With `use_method_roots=false`, the code will not embed
references to any existing objects in the method roots tables. This allows the tables to be
safely dropped / stripped downstream (by `strip_ir`).

`link_policy` pairs IDs from [`Compiler.foreign_calls(code)`](@ref Compiler.foreign_calls)
with a [`Compiler.LinkPolicy`](@ref). Each ID may appear at most once. Unlisted foreign
calls default to `:lazy`.
"""
function create_native(code::ImageCode; use_method_roots::Bool = true,
                       link_policy::Vector{Pair{ForeignCallID,LinkPolicy}} =
                           Pair{ForeignCallID,LinkPolicy}[])
    # Translate the link policy to the right format for codegen
    links = Any[]
    if !isempty(link_policy)
        calls = foreign_calls(code)
        validate_link_policy(calls, link_policy)
        for (id, policy) in link_policy
            symbol = link_symbol(calls[id], policy)
            symbol === nothing || push!(links, Core.svec(id.owner, id.k, symbol, policy.mode))
        end
    end
    ptr = ccall(:jl_create_native, Ptr{Cvoid}, (Any, Cint, Cint, Any), code.codeinfos, code.package_image,
                use_method_roots, links)
    return NativeCode(ptr, use_method_roots)
end

"""
    Compiler.SerializedHeap

The serialized heap of an image, from [`Compiler.serialize_heap`](@ref).
"""
mutable struct SerializedHeap
    ptr::Ptr{Cvoid} # C_NULL once it is written
    const udeps::Any
    const split::Bool
    const native::NativeCode
    function SerializedHeap(ptr::Ptr{Cvoid}, @nospecialize(udeps), split::Bool, native::NativeCode)
        heap = new(ptr, udeps, split, native)
        Base.finalizer(free_serialized_heap, heap)
        return heap
    end
end

function free_serialized_heap(heap::SerializedHeap)
    heap.ptr == C_NULL || ccall(:jl_free_serialized_heap, Cvoid, (Ptr{Cvoid},), heap.ptr)
    heap.ptr = C_NULL
    return nothing
end

"""
    Compiler.serialize_heap(code, native = NativeCode(); split = false,
                            trim = false, strip_ir = false, strip_metadata = false,
                            compress = false,
                            preserve_method_caches = false) -> SerializedHeap

Serialize the heap of an image, based on the provided CIs and (optional) native code.

Must run on the first thread, and waits for other tasks (see
[`Compiler.wait_for_other_tasks`](@ref)).

The method caches of the image are rebuilt to hold the CIs in `code`. With
`preserve_method_caches`, they are saved as they are in this process instead (system images
without native code only, and `code` must be empty).

Precompilation semantics typically require `atexit` side effects have run before
serialization, so most builds expect `Base.__finish_build()` to run before calling this
function (although the serializer does not care).

The `split` argument is used to choose between a combined image file (heap embedded in
shared library) or split to its own `ji` file. `compress` is only supported for a
`split` image. The `trim` argument enables assorted pruning behavior in the serializer
(for bindings + method cache pruning), dropping heap objects considered "unreachable"
from the provided `code`. More work is still needed to make this operation entirely sound.
"""
function serialize_heap(code::ImageCode, native::NativeCode = NativeCode();
                        split::Bool = false, trim::Bool = false, strip_ir::Bool = false,
                        strip_metadata::Bool = false, compress::Bool = false,
                        preserve_method_caches::Bool = false)
    preserve_method_caches &&
        !(isempty(code.codeinfos) && isempty(code.ci_order) && isempty(code.ext_foreign_cis)) &&
        error("`preserve_method_caches` needs empty `code`")
    native.consumed && error("the native code was written already")
    native.ptr != C_NULL && strip_ir && native.use_method_roots &&
        error("stripping the IR of an image needs its native code generated with `use_method_roots = false`")
    data = ccall(:jl_serialize_heap, Any, (Any, Ptr{Cvoid}, Cint, Cint, Cint, Cint, Cint, Cint),
                 image_code_as_svec(code), native.ptr, trim, split, strip_ir,
                 strip_metadata, compress, preserve_method_caches)::SimpleVector
    return SerializedHeap(data[1]::Ptr{Cvoid}, data[2], split, native)
end

"""
    Compiler.write_image!(heap, native = NativeCode(); ji, o, bc, unopt_bc, asm)

Write `heap`, and the `native` code it was serialized with, to the given files.

The provided heap and native code are freed during this process (to minimize peak RSS).
They cannot be serialized twice.
"""
function write_image!(heap::SerializedHeap, native::NativeCode = NativeCode();
                      ji::Union{String,Nothing} = nothing, o::Union{String,Nothing} = nothing,
                      bc::Union{String,Nothing} = nothing,
                      unopt_bc::Union{String,Nothing} = nothing,
                      asm::Union{String,Nothing} = nothing)
    heap.ptr == C_NULL && error("the heap was written already")
    native.consumed && error("the native code was written already")
    has_native = native.ptr != C_NULL
    heap.native === native || (heap.native.ptr == C_NULL && !has_native) ||
        error("the heap must be written with the native code it was serialized with")
    if o !== nothing || bc !== nothing || unopt_bc !== nothing || asm !== nothing
        has_native || error("an `o`, `bc`, `unopt_bc` or `asm` file needs native code")
    else
        has_native && error("native code needs an `o`, `bc`, `unopt_bc` or `asm` file")
    end
    if heap.split || !has_native
        ji === nothing && error("a split image, or one without native code, needs a `ji` file")
    else
        ji === nothing || error("only the heap of a split image is written to a `ji` file")
    end
    function path(p::Union{String,Nothing})
        p === nothing && return Ptr{UInt8}(C_NULL)
        Base.containsnul(p) && throw(ArgumentError("a path must not contain NUL characters"))
        return p
    end
    ji, o, bc, unopt_bc, asm = path(ji), path(o), path(bc), path(unopt_bc), path(asm)
    # both belong to the callee from here, also if it throws
    heap_ptr, native_ptr = heap.ptr, native.ptr
    heap.ptr = native.ptr = C_NULL
    native.consumed = has_native
    ccall(:jl_write_image, Cvoid,
          (Ptr{Cvoid}, Any, Ptr{Cvoid}, Ptr{UInt8}, Ptr{UInt8}, Ptr{UInt8}, Ptr{UInt8}, Ptr{UInt8}),
          heap_ptr, heap.udeps, native_ptr, ji, o, bc, unopt_bc, asm)
    return nothing
end

enable_finalizers(b::Bool) =
    ccall(:jl_gc_enable_finalizers, Cvoid, (Ptr{Cvoid}, Cint), C_NULL, b ? 1 : 0)

function wait_and_disable_finalizers()
    wait_for_other_tasks() # wait for most work to finish (except possibly finalizers)
    ccall(:jl_gc_collect, Cvoid, (Cint,), 1) # full
    ccall(:jl_gc_collect, Cvoid, (Cint,), 2) # incremental, to sweep finalizers
    enable_finalizers(false) # disable finalizers, which could otherwise schedule new tasks
    wait_for_other_tasks()   # then make sure we have finished all existing work
    return nothing
end

# Write the image requested by the `--output-*` options, once the program returns (see
# `jl_write_compiler_output`)
function write_compiler_output()
    opts = JLOptions()
    path(p::Ptr{UInt8}) = p == C_NULL ? nothing : unsafe_string(p)
    ji, o, bc = path(opts.outputji), path(opts.outputo), path(opts.outputbc)
    unopt_bc, asm = path(opts.outputunoptbc), path(opts.outputasm)
    incremental = opts.incremental != 0
    emit_native = o !== nothing || bc !== nothing || unopt_bc !== nothing || asm !== nothing
    # run atexit hooks before waiting, since they may close handles that keep the event loop alive
    isdefined(Base, :__finish_build) && invokelatest(Base.__finish_build)
    wait_and_disable_finalizers()
    # a system image without native code saves its method caches as they are
    preserve_method_caches = !incremental && !emit_native &&
        ccall(:jl_precompile_suppressed, Cint, ()) == 0
    code = if preserve_method_caches
        ImageCode()
    elseif ccall(:jl_precompile_suppressed, Cint, ()) != 0
        ImageCode() # the package asked for its image to store no code
    else
        compile_all = !incremental && opts.compile_enabled == Base.JL_OPTIONS_COMPILE_ALL
        latest = get_world_counter()
        typeinf_world = unsafe_load(cglobal(:jl_typeinf_world, UInt))
        # A system image also keeps the code of the compiler, for its own world
        worlds = !incremental && typeinf_world ∉ (0, latest) ?
            UInt[typeinf_world, latest] : UInt[latest]
        try
            collect_and_infer_code(worlds; trim = false, compile_all)
        catch exc
            exc isa CCallableConflict || rethrow()
            # Report the conflict without the backtrace of the compiler
            Core.println(Core.stderr, "ERROR: ", exc.msg)
            invokelatest(invokelatest(getglobal, Base, :exit), 1)
        end
    end

    strip_ir = opts.strip_ir != 0
    native = emit_native ? create_native(code; use_method_roots = !strip_ir) : NativeCode()

    # Emit a split image (heap in the .ji) if both are requested
    split = ji !== nothing && emit_native
    heap = serialize_heap(code, native; split, strip_ir,
                          strip_metadata = opts.strip_metadata != 0,
                          compress = split && opts.compress_sysimage != 0,
                          preserve_method_caches)
    write_image!(heap, native; ji, o, bc, unopt_bc, asm)

    enable_finalizers(true)

    return nothing
end

# Helper function to process method instances for compilation
function process_method_instance_for_compilation(mi::MethodInstance, world::UInt)
    method = mi.def::Method
    if !(isdefined(method, :unspecialized) && mi === method.unspecialized)
        if !isa_compileable_sig(mi.specTypes, mi.sparam_vals, method)
            # Try to get a compileable specialization
            mi = ccall(:jl_get_specialization1, Any, (Any, Csize_t),
                         mi.specTypes, world)::Union{Nothing,MethodInstance}
        end
    end
    return mi
end

const _entrypoint_mis = Vector{MethodInstance}()

# Add a method signature as an entrypoint for compilation.
function add_entrypoint(types::Type)
    world = get_world_counter()
    # Get the method instance for this signature
    mi = ccall(:jl_get_compile_hint_specialization, Any,
                   (Any, Csize_t),
                   types, world)
    if mi === nothing
        return false
    end
    push!(_entrypoint_mis, mi::MethodInstance)
    return true
end

function add_ccallable_entrypoints!()
    visit(Core.methodtable) do method
        method = method::Method
        if isdefined(method, :ccallable)
            # Add the ccallable tuple signature
            ccallable_sig = method.ccallable[2]  # Second element is the signature
            add_entrypoint(ccallable_sig)
        end
        return true
    end
end
