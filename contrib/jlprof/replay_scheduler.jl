# replay_scheduler.jl images.csv CORES SCALE [early] [oracle]
# Run the real scheduler of Base.Precompilation as if this machine had CORES cores, to see how a precompile run would go
# on a larger one. Every package build only sleeps, for as long as it computed in the run that images.csv is from
# (`precompile_stats.py --csv`), times SCALE to account for the cost of profiling. It takes and returns tokens of the
# precompile jobserver like the code that compiles an image (add_output in src/aotcompile.cpp). When more is running than
# there are cores, all of it slows down.
#   early    compile each image while its package is still running, instead of afterwards
#   oracle   start the packages in the order of their measured instead of their estimated costs
# Use an empty first depot and the environment that was measured, for example
#   JULIA_DEPOT_PATH=$(mktemp -d):DEPOT: JULIA_PROJECT=ENV julia --startup-file=no replay_scheduler.jl images.csv 32 1.0
# JULIA_NUM_PRECOMPILE_TASKS works as usual. Runs take as long as the real ones would, but several can run at once.
using Pkg
const N = parse(Int, ARGS[2]); const SCALE = parse(Float64, ARGS[3]); const V = Set(ARGS[4:end])
const JOBS = let (header, rows...) = split.(readlines(ARGS[1]), ',')
    col(name) = findfirst(==(name), header)
    num(r, name) = SCALE * parse(Float64, r[col(name)])
    # seconds of: one thread before the image is compiled, linking, and compiling the image
    Dict(String(r[col("pkg")]) => (num(r, "cpu") - num(r, "link") - num(r, "image: codegen"), num(r, "link"), num(r, "image: codegen")) for r in rows)
end
const busy = Threads.Atomic{Float64}(0.0); const unknown = String[]; const LOG = Tuple{String,Float64,Float64}[]; const T0 = Ref(0.0)
const active = Threads.Atomic{Int}(0)
function work(s) # as long as `s` seconds of computing take when all that is running shares N cores
    Threads.atomic_add!(busy, s); Threads.atomic_add!(active, 1)
    while s > 0.0005
        rate = min(1.0, N / active[]); t = time()
        sleep(min(s / rate, 0.05)); s -= (time() - t) * rate
    end
    Threads.atomic_sub!(active, 1); nothing
end
acquire() = ccall(:jl_precompile_jobserver_acquire, Cint, ()) == 1
release() = ccall(:jl_precompile_jobserver_release, Cvoid, ())
function codegen(cpu, limit, more = Returns(false))
    # shards as in compute_image_shard_count: one per thread if there is enough work, limited by their size
    n = max(ceil(Int, cpu / (13SCALE)), min(limit, floor(Int, cpu / 0.4)), 1)
    n == 1 && return work(cpu)
    w = [0.8 + 0.4 * ((i * 0.618034) % 1) for i in 1:n]; w .*= cpu / sum(w)
    next = Threads.Atomic{Int}(1); held = Ref(0); live = Ref(1); l = ReentrantLock(); ts = Task[]
    spawn() = push!(ts, Threads.@spawn begin
        while (i = Threads.atomic_add!(next, 1)) <= n; work(w[i]); end
        @lock l (live[] -= 1; held[] > 0 && held[] >= live[] && (held[] -= 1; release()))
    end)
    spawn()
    while next[] <= n && length(ts) < min(limit, n)
        got = 0
        while next[] <= n && length(ts) < min(limit, n) && acquire()
            @lock l (held[] += 1; live[] += 1); spawn(); got += 1
        end
        got == 0 && sleep(0.1)
    end
    foreach(wait, ts)
end
function build(pkg)
    j = get(JOBS, pkg.name, nothing)
    j === nothing && (push!(unknown, pkg.name); return nothing)
    t = time() - T0[]
    if "early" in V # pieces of the image become available while the package runs, and compile right away if there is a token
        n = max(1, ceil(Int, j[3] / 0.75)); ready = Threads.Atomic{Int}(0); next = Threads.Atomic{Int}(0)
        claim() = (while true; k = next[]; k < ready[] || return false; Threads.atomic_cas!(next, k, k + 1) == k && return true; end)
        ts = [Threads.@spawn while next[] < n
            if next[] < ready[] && acquire()
                claim() && work(j[3] / n)
                release()
            else
                sleep(0.05)
            end
        end for _ in 1:min(N - 1, n - 1)]
        for i in 1:n; work(j[1] / n); ready[] = i; end
        while claim(); work(j[3] / n); end
        foreach(wait, ts)
    else
        work(j[1]); codegen(j[3], N)
    end
    work(j[2]); push!(LOG, (pkg.name, t, time() - T0[]))
    return nothing
end
@eval Sys EFFECTIVE_CPU_THREADS = $N
@eval Base compilecache(pkg::PkgId, spec::PkgLoadSpec, err::Redirectable, out::Redirectable, keep::Bool = true; kws...) = $build(pkg)
if "oracle" in V # order by measured instead of estimated build times
    costs = Dict{String,Float64}(); 
    @eval Base.Precompilation precompile_cost_estimate(spec::Union{Nothing,Base.PkgLoadSpec}) = spec === nothing ? 1.0 : $(p -> (j = get(JOBS, splitext(basename(p))[1], nothing); j === nothing ? 1.0 : 1e4 * (j[1] + j[2] + j[3] / min(N, 4))))(spec.path)
end
T0[] = time(); Base.invokelatest(Pkg.precompile; io = devnull); t = time() - T0[]
println("cores $N ", join(ARGS[4:end], '+'), " tasks ", get(ENV, "JULIA_NUM_PRECOMPILE_TASKS", string(min(N + 1, 16))), ": ", round(t, digits = 1), " s, cores busy ", round(100busy[] / t / N, digits = 0), "%, built ", length(LOG), ", unknown ", length(unknown))
