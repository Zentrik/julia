#!/usr/bin/env python3
"""Print a summary of runs in a jlprof database.
usage: analyze.py db.duckdb [run-regex] [--manifest-dir DIR]   (DIR/<env>/Manifest.toml enables critical paths)"""
import argparse, collections, re, tomllib, os, duckdb
ap = argparse.ArgumentParser(); ap.add_argument("db"); ap.add_argument("rx", nargs="?", default=""); ap.add_argument("--manifest-dir", default="/opt/jl/envs")
A = ap.parse_args(); db = duckdb.connect(A.db, read_only=True)

def table(title, sql, *args):
    r = db.execute(sql, args); cols = [d[0] for d in r.description]; rows = r.fetchall()
    if not rows: return rows
    cells = [[f"{v:.2f}" if isinstance(v, float) else re.sub(r"\s+", " ", str(v))[:110] for v in x] for x in rows]
    w = [max(len(c), *(len(x[i]) for x in cells)) for i, c in enumerate(cols)]
    print(f"\n  -- {title}"); print("  " + "  ".join(c.ljust(n) for c, n in zip(cols, w)))
    for x in cells: print("  " + "  ".join(c.ljust(n) for c, n in zip(x, w)))
    return rows

def workers(run):
    """package -> (start, end, cpu seconds) of its image-generating process"""
    out = {}
    for cmd, t0, t1, cpu in db.execute("""WITH p AS (SELECT pid, arg_max(cmd, ts) cmd, min(ts) t0 FROM procs WHERE run=$1 GROUP BY pid),
        e AS (SELECT pid, max(ts) t1 FROM lifecycle WHERE run=$1 AND kind='exit' GROUP BY pid),
        c AS (SELECT pid, count(*) n FROM samples WHERE run=$1 AND kind='cpu' GROUP BY pid)
        SELECT cmd, t0/1e9, t1/1e9, coalesce(n,0)*1.0/(SELECT hz FROM runs WHERE run=$1) FROM p JOIN e USING(pid) LEFT JOIN c USING(pid)""", [run]).fetchall():
        if "--output-" in cmd and (m := re.search(r"compiled/v[\d.]+/([^/ ]+)/", cmd)): out[m[1]] = (t0, t1, cpu)
    return out

def critical_path(run):
    env = re.sub(r"^precompile_|@.*|\.\d+$", "", run); mf = f"{A.manifest_dir}/{env}/Manifest.toml"
    W = workers(run)
    if not W or not os.path.exists(mf): return
    deps = {}
    for name, es in tomllib.load(open(mf, "rb"))["deps"].items():
        for e in es:
            d = e.get("deps", []); deps[name] = list(d)
            wd = e.get("weakdeps", {}); wd = {k: k for k in wd} if isinstance(wd, list) else wd
            for ext, trig in e.get("extensions", {}).items(): deps[ext] = [name] + ([trig] if isinstance(trig, str) else list(trig))
    def alldeps(p, seen):
        for d in deps.get(p, []):
            if d not in seen: seen.add(d); alldeps(d, seen)
        return seen
    cur = max(W, key=lambda p: W[p][1]); path = []
    while cur:
        prev = max((d for d in alldeps(cur, set()) if d in W and d != cur and W[d][1] <= W[cur][0] + 0.5), key=lambda d: W[d][1], default=None)
        path.append((cur, *W[cur], W[cur][0] - (W[prev][1] if prev else 0))); cur = prev
    path.reverse(); onp = sum(e - s for _, s, e, _, _ in path)
    print(f"\n  -- critical path: {len(path)} of {len(W)} images; {onp:.1f}s compiling + {sum(p[4] for p in path):.1f}s waiting to start; sum over all images {sum(e - s for s, e, _ in W.values()):.1f}s")
    for p, s, e, c, g in path: print(f"  {p:28s} start={s:7.2f} dur={e - s:6.2f} cores={c / max(e - s, 1e-9):4.2f} gap_before={g:5.2f}")

for run, wall, u, s, hz in db.execute("SELECT run, wall_s, user_s, sys_s, hz FROM runs ORDER BY run").fetchall():
    if not re.search(A.rx, run): continue
    print(f"\n=== {run}: wall {wall:.2f}s, cpu {u + s:.2f}s ({(u + s) / wall:.2f} cores avg), sys {100 * s / (u + s):.0f}%")
    table("on-CPU time by phase", "SELECT phase, count(*)*1.0/$2 AS cpu_s, 100.0*count(*)/sum(count(*)) OVER () AS pct FROM samples JOIN stacks USING(run,stack_id) WHERE run=$1 AND kind='cpu' GROUP BY 1 HAVING count(*)>4 ORDER BY 2 DESC", run, hz)
    table("cores busy (50ms bins)", """WITH b AS (SELECT ts//50000000 b, count(*)*20.0/$2 c FROM samples WHERE run=$1 AND kind='cpu' GROUP BY 1)
        SELECT least(round(c),8)::INT cores, count(*)*0.05 AS seconds FROM b GROUP BY 1 ORDER BY 1""", run, hz)
    table("top self functions", "SELECT funcs[1] f, dsos[1] dso, count(*)*1.0/$2 cpu_s, 100.0*count(*)/(SELECT count(*) FROM samples WHERE run=$1 AND kind='cpu') pct FROM samples JOIN stacks USING(run,stack_id) WHERE run=$1 AND kind='cpu' GROUP BY ALL ORDER BY 3 DESC LIMIT 15", run, hz)
    table("top inclusive libjulia/Compiler frames", """SELECT f, sum(n)*1.0/$2 cpu_s FROM (SELECT list_distinct(list_filter(list_zip(funcs, dsos), lambda x: x[2] LIKE 'libjulia-%' OR x[2]='sys.so')) fs, count(*) n
        FROM samples JOIN stacks USING(run,stack_id) WHERE run=$1 AND kind='cpu' GROUP BY 1) t, unnest(list_distinct(list_transform(fs, lambda x: x[1]))) u(f) GROUP BY 1 ORDER BY 2 DESC LIMIT 25""", run, hz)
    table("off-CPU waits > 1ms, by first non-kernel, non-libc frame", """SELECT list_filter(list_zip(funcs, dsos), lambda x: x[2] NOT IN ('[kernel]','libc.so.6','ld-linux-x86-64.so.2'))[1][1] waiter, count(*) n, sum(off_ns)/1e9 s, sum(runq_ns)/1e9 runq_s
        FROM offcpu JOIN stacks USING(run,stack_id) WHERE run=$1 AND off_ns>1e6 GROUP BY 1 ORDER BY 3 DESC LIMIT 10""", run)
    table("runnable but waiting for a CPU", "SELECT comm, sum(runq_ns)/1e9 runq_s, count(*) switches FROM switches WHERE run=$1 GROUP BY 1 ORDER BY 2 DESC LIMIT 4", run)
    table("page faults by phase (est. MB touched)", "SELECT phase, count(*)*any_value(fault_period)*4/1024 mb FROM samples JOIN stacks USING(run,stack_id) JOIN runs USING(run) WHERE run=$1 AND kind='fault' GROUP BY 1 ORDER BY 2 DESC LIMIT 6", run)
    table("syscalls by time (excluding waits)", "SELECT name, sum(count)::BIGINT n, sum(ns)/1e9 s FROM syscalls WHERE run=$1 AND name NOT IN ('futex','epoll_wait','epoll_pwait','rt_sigtimedwait','wait4','poll','clock_nanosleep','rt_sigsuspend') GROUP BY 1 ORDER BY 3 DESC LIMIT 8", run)
    table("peak RSS per process", "SELECT pid, max(rss_anon_kb)/1024 anon_mb, max(rss_file_kb)/1024 file_mb FROM metrics WHERE run=$1 GROUP BY 1 ORDER BY 2 DESC LIMIT 3", run)
    if run.startswith("precompile"): critical_path(run)
