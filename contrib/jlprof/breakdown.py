#!/usr/bin/env python3
"""Where the time of a recorded run goes.
usage: breakdown.py DB wall                     core-seconds by stage, and by stage and phase; how many cores are busy, and with what
       breakdown.py DB passes [STAGE]           LLVM passes of a stage (default: "image: codegen")
       breakdown.py DB tree STAGE ROOT [MIN%]   call tree of a stage below the outermost function that matches ROOT
       breakdown.py DB who REGEX...             for each regex: time by stage and by package, and the callers"""
import collections, re, signal, sys, duckdb
signal.signal(signal.SIGPIPE, signal.SIG_DFL)  # allow "| head"
BIN = 10_000_000  # ns
PASS = re.compile(r"(?:^|::|\s)(~?[A-Za-z0-9_]*?)(?:<.*>)?::(run|runImpl|runOnMachineFunction|runOnFunction|runOnModule|runOnLoop|doFinalization|doInitialization)(?:\(|$|\[)")
SKIP = re.compile(r"PassManager|Pass(Model|Concept)$|PassAdaptor$|^MachineFunctionPass$|^NewPM$|^$|OptimizerT|^function_ref|^PMDataManager")

def short(s, n=90):
    s = re.sub(r"\(anonymous namespace\)::|llvm::|std::", "", s)
    return (s if s.startswith("operator()") else re.sub(r"\(.*", "", s))[:n]

def stacks(db, stage=None):
    return db.execute("""WITH c AS (SELECT run, stack_id, pid, count(*) n FROM samples WHERE kind='cpu' GROUP BY ALL)
        SELECT stage, funcs, pid, n FROM c JOIN stacks USING(run, stack_id) WHERE $1 IS NULL OR stage=$1""", [stage]).fetchall()

def packages(db):
    out = {}
    for pid, cmd in db.execute("SELECT pid, arg_max(cmd, ts) FROM procs GROUP BY pid").fetchall():
        m = re.search(r"compiled/v[\d.]+/([^/ ]+)/", cmd); out[pid] = ("lld " if "/lld " in cmd else "") + (m[1] if m else "main process")
    return out

def wall(db, wall_s, hz, cores=4):
    n = db.execute("SELECT count(*) FROM samples WHERE kind='cpu'").fetchone()[0]; cap = cores * wall_s
    print(f"wall {wall_s:.0f}s x {cores} cores = {cap:.0f} core-s, {100 * n / hz / cap:.0f}% busy\n\nstage                 core-s  % of all")
    for s, c in db.execute("SELECT stage, count(*) FROM samples JOIN stacks USING(run,stack_id) WHERE kind='cpu' GROUP BY 1 ORDER BY 2 DESC").fetchall(): print(f"{s:20s} {c / hz:7.1f} {100 * c / hz / cap:8.1f}%")
    print("\nstage                phase                         core-s  % of busy")
    for s, p, c in db.execute("SELECT stage, phase, count(*) FROM samples JOIN stacks USING(run,stack_id) WHERE kind='cpu' GROUP BY 1,2 ORDER BY 3 DESC LIMIT 40").fetchall(): print(f"{s:20s} {p:28s} {c / hz:7.1f} {100 * c / n:8.1f}%")
    pk = packages(db); bins = collections.defaultdict(list)
    for ts, pid, st in db.execute("SELECT ts, pid, stage FROM samples JOIN stacks USING(run,stack_id) WHERE kind='cpu'").fetchall(): bins[ts // BIN].append((pid, st))
    level, at, few = collections.Counter(), collections.defaultdict(collections.Counter), collections.Counter(); total = max(1, int(wall_s * 1e9) // BIN); level[0] = max(0, total - len(bins))
    for x in bins.values():
        k = min(cores, max(1, round(len(x) / (BIN / 1e9 * hz)))); level[k] += 1
        for _, s in x: at[k][s] += 1 / len(x)
        if k <= cores // 2:
            for q in {pk.get(p, "?") for p, _ in x}: few[q] += 1
    print()
    for k in range(cores + 1): print(f"{k} cores busy {100 * level[k] / total:5.1f}% of wall: " + ", ".join(f"{s} {100 * c / sum(at[k].values()):.0f}%" for s, c in at[k].most_common(5)))
    print("while at most half of the cores are busy: " + ", ".join(f"{p} {c * BIN / 1e9:.1f}s" for p, c in few.most_common(8)))

def passes(db, hz, stage):
    by = collections.Counter()
    for _, fs, _, n in stacks(db, stage):
        m = next((m[1] for m in map(PASS.search, fs) if m and not SKIP.search(m[1])), None); by[m or "(no pass)"] += n
    T = sum(by.values()); print(f"{stage}: {T / hz:.0f} core-s")
    for k, v in by.most_common(45): print(f"{100 * v / T:5.1f}% {v / hz:7.1f}s {k}")

def tree(db, hz, stage, root, least=2.0):
    rx = re.compile(root); top = {}; T = 0
    for _, fs, _, n in stacks(db, stage):
        fs = [short(f) for f in reversed(fs)]; i = next((k for k, f in enumerate(fs) if rx.search(f)), None)
        if i is None: continue
        T += n; node = top; last = None
        for f in fs[i:]:
            if f == last: continue
            last = f; e = node.setdefault(f, [0, {}]); e[0] += n; node = e[1]
    print(f"{T / hz:.1f} core-s")
    def show(node, d):
        for k, (n, ch) in sorted(node.items(), key=lambda x: -x[1][0]):
            if 100 * n < least * T: continue
            chain = [k]  # functions that only pass control on are written on one line
            while ch and (b := max(ch.items(), key=lambda x: x[1][0]))[1][0] >= 0.97 * n: chain.append(b[0]); ch = b[1][1]
            print(f"{100 * n / T:5.1f}% {'  ' * d}" + (" > ".join(chain) if len(chain) < 4 else f"{chain[0]} > ..{len(chain) - 2}.. > {chain[-1]}")); show(ch, d + 1)
    show(top, 0)

def who(db, hz, regexes):
    rows = stacks(db); T = sum(r[3] for r in rows); pk = packages(db)
    for r in regexes:
        rx = re.compile(r); memo = {}; stage, pkg, up = collections.Counter(), collections.Counter(), collections.Counter()
        for s, fs, pid, n in rows:
            i = -1
            for k in range(len(fs) - 1, -1, -1):
                h = memo.get(fs[k])
                if h is None: h = memo[fs[k]] = bool(rx.search(fs[k]))
                if h: i = k; break
            if i < 0: continue
            stage[s] += n; pkg[pk.get(pid, "?")] += n; up[" < ".join(short(f, 60) for f in fs[i + 1:i + 5])] += n
        t = sum(stage.values()); print(f"\n{r}: {t / hz:.1f} core-s, {100 * t / T:.2f}% of CPU")
        print("  stages:   " + ", ".join(f"{k} {v / hz:.1f}s" for k, v in stage.most_common(6)) + "\n  packages: " + ", ".join(f"{k} {v / hz:.1f}s" for k, v in pkg.most_common(8)))
        for k, v in up.most_common(6): print(f"  {v / hz:6.1f}s from {k}")

if __name__ == "__main__":
    if len(sys.argv) < 3: sys.exit(__doc__)
    db = duckdb.connect(sys.argv[1], read_only=True); cmd, rest = sys.argv[2], sys.argv[3:]; w, hz = db.execute("SELECT wall_s, hz FROM runs").fetchone()
    if cmd == "wall": wall(db, w, hz, *map(int, rest))
    elif cmd == "passes": passes(db, hz, *(rest or ["image: codegen"]))
    elif cmd == "tree": tree(db, hz, rest[0], rest[1], *map(float, rest[2:]))
    elif cmd == "who": who(db, hz, rest)
    else: sys.exit(__doc__)
