#!/usr/bin/env python3
"""Generate pcsched_proto.jl: redefinitions of parts of the precompile driver, to be loaded into the DRIVER process
(`julia -L pcsched_proto.jl -e 'using Pkg; Pkg.precompile()'`). No build is needed: the scheduler runs in the driver.

The function bodies are taken from the Julia source of the build (commit fde6b21ac) and changed only by the exact text
replacements listed below (each must match the expected number of times). With every switch off the redefined functions
behave like the originals (this is the control arm; it also carries the cost of compiling them in the driver).

usage: gen_proto.py [SRC_ROOT [OUT_DIR]]     writes OUT_DIR/pcsched_proto.jl and OUT_DIR/proto/*.jl
"""
import sys

SRC = sys.argv[1] if len(sys.argv) > 1 else "/opt/jl/src"


def function_text(path, head):
    """Source text of the top-level function that starts with the line prefix `head` (ends at the first line `end`)."""
    lines = open(path).read().split("\n")
    i = next(k for k, l in enumerate(lines) if l.startswith(head))
    j = next(k for k in range(i + 1, len(lines)) if lines[k] == "end")
    return "\n".join(lines[i:j + 1]) + "\n"


def sub(text, old, new, count=1):
    n = text.count(old)
    if n != count: sys.exit(f"expected {count} match(es), found {n}: {old!r}")
    return text.replace(old, new)


PC = f"{SRC}/base/precompilation.jl"
LD = f"{SRC}/base/loading.jl"

spawn = function_text(PC, "function spawn_precompile_tasks!(")
spawn = sub(spawn, "    priorities = SchedulePriorities(direct_deps, sourcespecs)\n",
            "    priorities = SchedulePriorities(direct_deps, sourcespecs)\n"
            "    PCS.setup!(s, direct_deps, priorities)\n")
spawn = sub(spawn,
            "                    Base.acquire(s.parallel_limiter; priority=schedule_priority(priorities, pkg), cancel=() -> should_stop(s))\n",
            "                    PCS.ready!(pkg)\n"
            "                    Base.acquire(s.parallel_limiter; priority=PCS.priority(priorities, pkg), cancel=() -> should_stop(s))\n"
            "                    PCS.decide!(pkg)\n")
spawn = sub(spawn, "                                pid > 0 && @lock s.print_lock set_pid!(job, pid)\n",
            "                                pid > 0 && @lock s.print_lock set_pid!(job, pid)\n"
            "                                pid > 0 && PCS.set_pid!(pkg, pid)\n", 2)
spawn = sub(spawn, "                            Base.release(s.parallel_limiter)\n",
            "                            PCS.finished!(pkg)\n"
            "                            Base.release(s.parallel_limiter)\n")

cec = function_text(LD, "function create_expr_cache(")
cec = sub(cec, '    report_timing && (cmd = addenv(cmd, "JULIA_PRECOMP_REPORT_TIMING" => 1))\n',
          '    report_timing && (cmd = addenv(cmd, "JULIA_PRECOMP_REPORT_TIMING" => 1))\n'
          '    cmd = Base.Precompilation.PCS.wrap_cmd(pkg, cmd)\n')

acq = function_text(PC, "function _jobserver_acquire_baseline(")
acq = sub(acq, "    delay = 0.005\n", "    delay = 0.005\n    slept = false\n    PCS.BACKOFF_N[] += 1\n")
acq = sub(acq, "        if r == 1\n            @atomic w.ntokens += 1\n",
          "        if r == 1\n            slept && PCS.backoff!(start_ns)\n            @atomic w.ntokens += 1\n")
acq = sub(acq, "        Base.sleep(delay)\n", "        slept = true\n        Base.sleep(delay)\n")
acq = sub(acq, "        delay = min(2 * delay, 0.1)\n", "        delay = min(2 * delay, PCS.BACKOFF_MAX[])\n")

PCS = r'''
# Helper state of the prototype. Everything is decided in the driver; workers are stock.
module PCS
using Base: PkgId
import ..Precompilation: PrecompileSession, SchedulePriorities, schedule_priority, full_name

const LOCK = ReentrantLock()
const T0 = Ref(0.0)
const NAMES = Dict{PkgId,String}()
const COST = Dict{PkgId,Float64}()       # seconds of an earlier build (timing file), or bytes of source (driver's own estimate)
const HEIGHT = Dict{PkgId,Float64}()     # cost of the package plus the tallest chain of its dependents
const DEPENDENTS = Dict{PkgId,Vector{PkgId}}()
const ACTIVE = Dict{PkgId,Float64}()     # packages between "dependencies done" and "worker finished" -> start time (0: waits for a slot)
const DECISION = Dict{PkgId,Tuple{Int,Int,Bool}}()  # nice, image threads (0: default), image threads without tokens
const PIDS = Dict{PkgId,Int32}()
const EVENTS = String[]
const BACKOFF_N = Ref(0); const BACKOFF_WAITS = Ref(0); const BACKOFF_NS = Ref(UInt64(0)); const BACKOFF_MAX = Ref(0.1)
# switches (read from the environment when a session starts)
const ORACLE = Ref(false)   # heights come from a timing file
const ORDER = Ref(false)    # hand out slots by these heights (otherwise by the driver's own estimate)
const NICE = Ref(0)         # nice value of workers off the critical chain (0: unchanged)
const OFFIMG = Ref(0)       # JULIA_IMAGE_THREADS of workers off the critical chain (0: unchanged)
const FREE = Ref(false)     # workers on the critical chain compile their image with all cores, not rationed by tokens
const RENICE = Ref(false)   # raise a worker back to nice 0 when it becomes critical (needs privilege)
const ALPHA = Ref(0.75)     # a worker is critical if its remaining chain is at least ALPHA times the longest remaining chain
const POLICY = Ref(false)
const HOOKED = Ref(false)

now() = time() - T0[]

function event!(pkg, ev::Symbol, extra::String="")
    name = pkg === nothing ? "" : get(NAMES, pkg, pkg.name)
    @lock LOCK push!(EVENTS, string("{\"t\":", round(now(), digits=3), ",\"pkg\":\"", name, "\",\"ev\":\"", ev, "\"", extra, "}"))
    return nothing
end

function flush!()
    path = get(ENV, "PCSCHED_LOG", "")
    isempty(path) && return
    @lock LOCK begin
        push!(EVENTS, string("{\"t\":", round(now(), digits=3), ",\"pkg\":\"\",\"ev\":\"summary\",\"backoff_calls\":", BACKOFF_N[],
                             ",\"backoff_waits\":", BACKOFF_WAITS[], ",\"backoff_s\":", round(BACKOFF_NS[] / 1e9, digits=3), "}"))
        open(path, "a") do io
            foreach(l -> println(io, l), EVENTS)
        end
        empty!(EVENTS)
    end
end

function oracle_height!(pkg::PkgId, visiting::Set{PkgId})
    haskey(HEIGHT, pkg) && return HEIGHT[pkg]
    pkg in visiting && return 0.0
    push!(visiting, pkg)
    best = 0.0
    for d in get(DEPENDENTS, pkg, PkgId[])
        best = max(best, oracle_height!(d, visiting))
    end
    delete!(visiting, pkg)
    return HEIGHT[pkg] = get(COST, pkg, 0.0) + best
end

function setup!(s::PrecompileSession, direct_deps, priorities::SchedulePriorities)
    @lock LOCK begin
        T0[] == 0.0 && (T0[] = time())
        NICE[] = something(tryparse(Int, get(ENV, "PCSCHED_NICE", "0")), 0)
        OFFIMG[] = something(tryparse(Int, get(ENV, "PCSCHED_OFFIMG", "0")), 0)
        FREE[] = get(ENV, "PCSCHED_FREE", "0") == "1"
        RENICE[] = get(ENV, "PCSCHED_RENICE", "0") == "1"
        ORDER[] = get(ENV, "PCSCHED_ORDER", "0") == "1"
        ALPHA[] = something(tryparse(Float64, get(ENV, "PCSCHED_ALPHA", "0.75")), 0.75)
        BACKOFF_MAX[] = something(tryparse(Float64, get(ENV, "PCSCHED_BACKOFF_MAX", "0.1")), 0.1)
        POLICY[] = NICE[] > 0 || OFFIMG[] > 0 || FREE[] || ORDER[]
        for (pkg, deps) in direct_deps
            NAMES[pkg] = replace(full_name(s.ext_to_parent, pkg), " → " => ">")
            for dep in deps
                v = get!(Vector{PkgId}, DEPENDENTS, dep)
                pkg in v || push!(v, pkg)
            end
        end
        tfile = get(ENV, "PCSCHED_TIMES", "")
        if POLICY[] && !isempty(tfile)
            isfile(tfile) || error("PCSCHED_TIMES: no such file: $tfile")
            secs = Dict{String,Float64}()
            for l in eachline(tfile)
                f = split(l, '\t')
                length(f) >= 2 && (secs[f[1]] = parse(Float64, f[2]))
            end
            ORACLE[] = true
            empty!(HEIGHT)
            for pkg in keys(direct_deps)
                COST[pkg] = get(secs, NAMES[pkg], 0.0)
            end
            visiting = Set{PkgId}()
            for pkg in keys(direct_deps)
                oracle_height!(pkg, visiting)
            end
        end
        if !HOOKED[]
            HOOKED[] = true
            atexit(flush!)
        end
    end
    return nothing
end

# height used for criticality; in the mode without a timing file this is the driver's own priority
function height(priorities::SchedulePriorities, pkg::PkgId)
    ORACLE[] && return get(HEIGHT, pkg, 0.0)
    h = schedule_priority(priorities, pkg)
    @lock LOCK begin
        HEIGHT[pkg] = h
        COST[pkg] = get(priorities.cost, pkg, 1.0)
    end
    return h
end

function priority(priorities::SchedulePriorities, pkg::PkgId)
    POLICY[] || return schedule_priority(priorities, pkg)
    h = height(priorities, pkg)
    return (ORDER[] && ORACLE[]) ? h : schedule_priority(priorities, pkg)
end

function ready!(pkg::PkgId)
    @lock LOCK (ACTIVE[pkg] = 0.0)
    event!(pkg, :ready)
end

# what is left of the chain below `pkg`: its height minus the part of its own cost that has already run
function remaining(pkg::PkgId, t::Float64)
    h = get(HEIGHT, pkg, 0.0)
    t0 = get(ACTIVE, pkg, 0.0)
    (ORACLE[] && t0 > 0.0) || return h
    return h - min(t - t0, 0.9 * get(COST, pkg, 0.0))
end

longest_remaining(t::Float64) = maximum(p -> remaining(p, t), keys(ACTIVE); init=0.0)

# called with the slot (and baseline token) in hand, right before the worker is started
function decide!(pkg::PkgId)
    extra = ""
    tw = get(task_local_storage(), :pcs_tokwait, 0.0)::Float64
    if tw > 0.0
        extra = string(",\"tokwait\":", round(tw, digits=3))
        delete!(task_local_storage(), :pcs_tokwait)
    end
    @lock LOCK begin
        t = time()
        if POLICY[]
            hmax = longest_remaining(t)
            h = remaining(pkg, t)
            crit = h >= ALPHA[] * hmax
            DECISION[pkg] = (crit ? 0 : NICE[], crit ? 0 : OFFIMG[], crit && FREE[])
            extra = string(extra, ",\"crit\":", crit, ",\"h\":", round(h, digits=2), ",\"hmax\":", round(hmax, digits=2))
        end
        ACTIVE[pkg] = t
    end
    event!(pkg, :slot, extra)
    RENICE[] && rebalance!()
end

function set_pid!(pkg::PkgId, pid::Int32)
    @lock LOCK (PIDS[pkg] = pid)
    event!(pkg, :pid, string(",\"pid\":", pid))
end

function finished!(pkg::PkgId)
    @lock LOCK begin
        delete!(ACTIVE, pkg); delete!(PIDS, pkg); delete!(DECISION, pkg)
    end
    event!(pkg, :finished)
    RENICE[] && rebalance!()
end

function setnice(pid::Int32, n::Int)
    for tid in readdir("/proc/$pid/task")
        ccall(:setpriority, Cint, (Cint, Cuint, Cint), 0, parse(Cuint, tid), n)
    end
end

# a running worker that was started at low priority and has become critical gets normal priority back
function rebalance!()
    promoted = PkgId[]
    @lock LOCK begin
        t = time()
        hmax = longest_remaining(t)
        for (pkg, d) in DECISION
            (d[1] > 0 && haskey(PIDS, pkg) && get(ACTIVE, pkg, 0.0) > 0.0) || continue
            if remaining(pkg, t) >= ALPHA[] * hmax
                try
                    setnice(PIDS[pkg], 0)
                    DECISION[pkg] = (0, d[2], d[3])
                    push!(promoted, pkg)
                catch
                end
            end
        end
    end
    foreach(p -> event!(p, :promoted), promoted)
end

function wrap_cmd(pkg::PkgId, cmd::Cmd)
    d = @lock LOCK get(DECISION, pkg, nothing)
    d === nothing && return cmd
    nice, img, free = d
    (nice == 0 && img == 0 && !free) && return cmd
    env = cmd.env === nothing ? String[string(k, "=", v) for (k, v) in ENV] : copy(cmd.env)
    if free
        filter!(x -> !startswith(x, "JULIA_PRECOMPILE_JOBSERVER=") && !startswith(x, "JULIA_IMAGE_THREADS="), env)
        push!(env, string("JULIA_IMAGE_THREADS=", Sys.EFFECTIVE_CPU_THREADS))
    elseif img > 0
        filter!(x -> !startswith(x, "JULIA_IMAGE_THREADS="), env)
        push!(env, string("JULIA_IMAGE_THREADS=", img))
    end
    exec = nice > 0 ? vcat(String["nice", "-n", string(nice)], cmd.exec) : cmd.exec
    return setenv(Cmd(exec), env; dir=cmd.dir)
end

function backoff!(start_ns::UInt64)
    BACKOFF_WAITS[] += 1  # the first try failed and the driver slept at least once
    dt = time_ns() -% start_ns
    BACKOFF_NS[] += dt
    task_local_storage(:pcs_tokwait, dt / 1e9)  # read by decide! in the same task
    return nothing
end

end # module PCS
'''

import os
OUT = sys.argv[2] if len(sys.argv) > 2 else os.path.dirname(os.path.abspath(__file__))
os.makedirs(f"{OUT}/proto", exist_ok=True)
# The scheduler function is large; compiled in the driver it costs about 1.8 s. It is orchestration code, so it is
# defined from a module that asks for the interpreter (the method belongs to the module that evaluates it).
spawn_i = sub(spawn, "function spawn_precompile_tasks!(", "function Precompilation.spawn_precompile_tasks!(")
acq_i = sub(acq, "function _jobserver_acquire_baseline(", "function Precompilation._jobserver_acquire_baseline(")
INTERP = """# Methods of Base.Precompilation functions, defined from a module whose code is interpreted (no JIT cost in the driver).
module PCSI
Base.Experimental.@compiler_options compile=min optimize=0 infer=false
import ..Precompilation
using Base: CoreLogging, PkgId, UUID, SHA1, StaleCacheKey, parsed_toml,
            project_file_manifest_path, get_deps, preferences_names,
            base_project, isdefined
for n in names(Precompilation; all=true, imported=true)
    s = string(n)
    (startswith(s, "#") || n in (:eval, :include, :PCSI, :Precompilation)) && continue
    Core.eval(PCSI, Expr(:import, Expr(:(:), Expr(:., :., :., :Precompilation), Expr(:., n))))
end
include(joinpath(@__DIR__, "pcs_acquire_i.jl"))
include(joinpath(@__DIR__, "pcs_spawn_i.jl"))
end
"""
for name, part in (("pcs_module.jl", PCS.strip() + "\n"), ("pcs_acquire.jl", acq), ("pcs_spawn.jl", spawn), ("pcs_cec.jl", cec),
                   ("pcs_acquire_i.jl", acq_i), ("pcs_spawn_i.jl", spawn_i), ("pcs_interp.jl", INTERP)):
    open(f"{OUT}/proto/{name}", "w").write(part)
HEAD = "# Generated by gen_proto.py from the sources of commit fde6b21ac. Load into the precompile DRIVER with `julia -L`.\n"
open(f"{OUT}/pcsched_proto_jit.jl", "w").write(HEAD +
    "let d = joinpath(@__DIR__, \"proto\")\n"
    "    Base.include(Base.Precompilation, joinpath(d, \"pcs_module.jl\"))   # helper module PCS\n"
    "    Base.include(Base.Precompilation, joinpath(d, \"pcs_acquire.jl\"))  # _jobserver_acquire_baseline\n"
    "    Base.include(Base.Precompilation, joinpath(d, \"pcs_spawn.jl\"))    # spawn_precompile_tasks!\n"
    "    Base.include(Base, joinpath(d, \"pcs_cec.jl\"))                     # create_expr_cache\n"
    "end\n")
open(f"{OUT}/pcsched_proto.jl", "w").write(HEAD +
    "let d = joinpath(@__DIR__, \"proto\")\n"
    "    Base.include(Base.Precompilation, joinpath(d, \"pcs_module.jl\"))   # helper module PCS\n"
    "    Base.include(Base.Precompilation, joinpath(d, \"pcs_interp.jl\"))   # _jobserver_acquire_baseline, spawn_precompile_tasks! (interpreted)\n"
    "    Base.include(Base, joinpath(d, \"pcs_cec.jl\"))                     # create_expr_cache\n"
    "end\n")
print("wrote", f"{OUT}/pcsched_proto.jl", f"{OUT}/pcsched_proto_jit.jl", "and", f"{OUT}/proto/")
