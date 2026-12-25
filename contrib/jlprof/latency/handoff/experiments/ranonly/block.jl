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

