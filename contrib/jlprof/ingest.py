#!/usr/bin/env python3
"""Symbolize jlprof run directories and load them all into one DuckDB database.
usage: ingest.py out.duckdb rundir...   (run name = directory name)"""
import bisect, json, os, re, subprocess, sys, hashlib
from concurrent.futures import ThreadPoolExecutor
import duckdb, pandas as pd
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from phases import phase, stage

KINDS = {0: "cpu", 1: "off", 3: "fault"}
CACHE = os.environ.get("JLPROF_SYMCACHE", os.path.expanduser("~/.cache/jlprof"))
SYSCALLS = {}
for l in open("/usr/include/x86_64-linux-gnu/asm/unistd_64.h"):
    if m := re.match(r"#define __NR_(\w+) (\d+)", l): SYSCALLS[int(m[2])] = m[1]

def clean(n):
    m = re.match(r"^(?:julia|japi1|japi3|jfptr|jlsys|jlplt|gfptrjfptr|tojlinvoke|jlcapi)_(.+?)_\d+(?:\.\d+)*$", n)
    if m: n = m[1]
    if "." in n and "::" not in n:  # undo codegen's symbol mangling
        for a, b in (("NOT.", "!"), ("YY.", "#"), ("YY", "#")): n = n.replace(a, b)
    return re.sub(r"\(\.(?:isra|part|constprop|cold|llvm|lto_priv)[^)]*\)|\.(?:isra|part|constprop|cold|llvm)\.\d+|;$", "", n).strip()

def symbolize_dso(path, addrs):
    """addr -> list of (func, file, line), innermost inline first."""
    if not path.startswith("/") or not os.path.exists(path):
        return {a: [(f"[{os.path.basename(path)}]", "", 0)] for a in addrs}
    st = os.stat(path); os.makedirs(CACHE, exist_ok=True)
    cf = f"{CACHE}/{hashlib.sha1(f'{path}{st.st_size}{st.st_mtime_ns}'.encode()).hexdigest()}.json"
    cache = {int(k): v for k, v in json.load(open(cf)).items()} if os.path.exists(cf) else {}
    todo = sorted(set(addrs) - cache.keys())
    if todo:
        p = subprocess.run(["llvm-symbolizer", f"--obj={path}", "--inlines", "--demangle", "--output-style=JSON", "--functions=linkage"],
                           input="\n".join(hex(a) for a in todo), text=True, capture_output=True)
        for a, line in zip(todo, p.stdout.splitlines()):
            sy = json.loads(line).get("Symbol", [])
            cache[a] = [(clean(s["FunctionName"]) or f"[{os.path.basename(path)}]", s["FileName"], s["Line"]) for s in sy] or [(f"[{os.path.basename(path)}]", "", 0)]
        tmp = f"{cf}.{os.getpid()}"; json.dump(cache, open(tmp, "w")); os.replace(tmp, cf)  # atomic: several ingests may share the cache
    return {a: [tuple(x) for x in cache.get(a, [("?", "", 0)])] for a in addrs}

def tsv(d, n, cols):
    f = f"{d}/{n}.tsv"
    if not os.path.getsize(f): return pd.DataFrame(columns=cols)
    return pd.read_csv(f, sep="\t", names=cols, quoting=3, dtype_backend="numpy_nullable")

def load(d, sink):
    run = os.path.basename(d.rstrip("/")); meta = json.load(open(f"{d}/meta.json"))
    dsos = {0: "[kernel]", 0xffff: "[jit]", 0xfffe: "[unmapped]"}
    for l in open(f"{d}/dsos.tsv"): i, p = l.rstrip("\n").split("\t"); dsos[int(i)] = p
    fr = [l.split() for l in open(f"{d}/frames.tsv")]; fr = [(int(a), int(b), int(c, 16)) for a, b, c in fr]
    ks = sorted((int(p[0], 16), p[2]) for p in (l.split() for l in open(f"{d}/kallsyms")) if p[1] in "tTwW")
    kaddr = [k[0] for k in ks]
    by = {}
    for _, ds, a in fr: by.setdefault(ds, set()).add(a)
    res = {}
    with ThreadPoolExecutor(4) as ex:
        futs = {ds: ex.submit(symbolize_dso, dsos[ds], sorted(a)) for ds, a in by.items() if 0 < ds < 0xfffe}
        for ds, f in futs.items(): res[ds] = f.result()
    frames = []
    for fid, ds, a in fr:
        if ds == 0: s = [(ks[bisect.bisect_right(kaddr, a & ~0 | 0xffff << 48) - 1][1], "", 0)]
        elif ds >= 0xfffe: s = [(dsos[ds], "", 0)]
        else: s = res[ds][a]
        for depth, (fn, file, line) in enumerate(s): frames.append((run, fid, depth, fn, file, line, os.path.basename(dsos[ds])))
    F = pd.DataFrame(frames, columns=["run", "frame_id", "inl", "func", "file", "line", "dso"])
    nm = {}
    for r in frames: nm.setdefault(r[1], []).append((r[3], r[6]))
    stacks, S = [], []; cols = ["run", "stack_id", "phase", "stage", "funcs", "dsos"]
    for l in open(f"{d}/stacks.tsv"):
        i, s = l.rstrip("\n").split("\t"); fs = [x for q in s.split() for x in nm[int(q)]]
        t = [k for k, f in enumerate(fs[:8]) if f[0].startswith("bpf_trace_run")]  # our own probe
        if t: fs = fs[t[0] + 1:]
        fns = [f[0] for f in fs]
        stacks.append((run, int(i), phase(fns), stage(fns), fns, [f[1] for f in fs]))
        if len(stacks) == 50000: sink("stacks", pd.DataFrame(stacks, columns=cols)); stacks = []  # bound memory
    S = pd.DataFrame(stacks, columns=cols)
    E = tsv(d, "events", ["kind", "ts", "pid", "tid", "cpu", "comm", "stack_id", "arg", "unwind_end", "stack_bytes"])
    I = tsv(d, "simple", ["kind", "ts", "pid", "tid", "cpu", "comm", "a", "b", "c", "d"])
    E["ts"] -= meta["t0"]; I["ts"] -= meta["t0"]
    E.insert(0, "run", run); E["kind"] = E["kind"].map(KINDS); E = E.sort_values("ts")
    # Pair each switch-out with the thread's next switch-in to get off-cpu durations
    IN = I[I.kind == 2][["ts", "pid", "tid", "cpu", "comm", "a", "b", "c", "d"]].rename(columns={"a": "off_ns", "b": "runq_ns", "c": "state", "d": "waker"})
    IN["out_ts"] = IN.ts - IN.off_ns; IN = IN.sort_values("out_ts")
    O = pd.merge_asof(E[E.kind == "off"].astype({"tid": "int64", "ts": "int64"}), IN[["out_ts", "tid", "off_ns", "runq_ns", "waker"]].astype({"tid": "int64", "out_ts": "int64"}),
                      left_on="ts", right_on="out_ts", by="tid", direction="nearest", tolerance=200_000).drop(columns="out_ts")
    SW = IN.assign(run=run)[["run", "ts", "pid", "tid", "cpu", "comm", "off_ns", "runq_ns", "state", "waker"]]
    X = I[I.kind != 2].assign(run=run); X["kind"] = X["kind"].map({4: "fork", 5: "exec", 6: "exit", 7: "block"})
    P = tsv(d, "procs", ["pid", "ts", "cmd"]).assign(run=run); P["ts"] -= meta["t0"]
    M = tsv(d, "metrics", ["ts", "pid", "rss_anon_kb", "rss_file_kb", "rss_shmem_kb", "threads", "rchar", "wchar", "read_bytes", "write_bytes"]).assign(run=run); M["ts"] -= meta["t0"]
    Y = tsv(d, "syscalls", ["pid", "nr", "count", "ns", "ret_sum", "errors"]).assign(run=run); Y["name"] = Y.nr.map(lambda n: SYSCALLS.get(int(n), str(n)))
    R = pd.DataFrame([{"run": run, **meta}])
    C = E[E.kind != "off"].drop(columns=[])
    return dict(runs=R, frames=F, stacks=S, samples=C, offcpu=O, switches=SW, lifecycle=X, procs=P, metrics=M, syscalls=Y)

if __name__ == "__main__":
    out = sys.argv[1]
    if os.path.exists(out): os.unlink(out)
    db = duckdb.connect(out)
    def sink(name, df):
        db.register("df", df)
        db.execute(f"CREATE TABLE IF NOT EXISTS {name} AS SELECT * FROM df LIMIT 0")
        db.execute(f"INSERT INTO {name} BY NAME SELECT * FROM df"); db.unregister("df")
    for d in sys.argv[2:]:
        for name, df in load(d, sink).items(): sink(name, df)
        print("loaded", d, flush=True)
