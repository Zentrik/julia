#!/usr/bin/env python3
"""analyze.py TRACEROOT CLASSDIR OUTDIR [--clean CLEAN.jsonl ...] [--envs a,b,...]

Reads the compile traces of every precompile worker (TRACEROOT/ENV/<pid>.trace + .cmd) and the owner classification
of every signature (CLASSDIR/ENV.jsonl from classify.jl) and reports who compiles what more than once.

Classes
  1a  method of Core/Base or of a standard library that is part of the system image, all types from there too
  1b  as 1a, but a standard library with its own image is involved (Dates, Printf, ...)
  2   method of Base or a standard library, at least one type of a package
  3   method of a package
  unknown  the signature could not be evaluated with every package of the environment loaded

Two views
  per environment: a signature is a duplicate if two or more workers of that environment compiled it
  pooled:          the images of all environments, each image (package or extension name) taken once, from the first
                   environment that built it; a signature is a duplicate if two or more images compiled it
"""
import sys, os, re, json, glob, collections, argparse

ap = argparse.ArgumentParser()
ap.add_argument("traceroot"); ap.add_argument("classdir"); ap.add_argument("outdir")
ap.add_argument("--clean", nargs="*", default=[]); ap.add_argument("--envs", default="stats,units,dev,ad,data,plots,tables,web")
ap.add_argument("--top", type=int, default=60)
A = ap.parse_args()
ENVS = A.envs.split(",")
os.makedirs(A.outdir, exist_ok=True)
LINE = re.compile(r"^#=\s*([\d.]+) ms =# precompile\((.*)\)( # recompile)?\s*$")
BASEY = {"core", "base", "sysimg", "stdlib"}


def read_trace(path):
    out = []
    try:
        for l in open(path, errors="replace"):
            m = LINE.match(l.rstrip("\n"))
            if m: out.append((m[2], float(m[1]), bool(m[3])))
            elif l.strip(): out.append((None, 0.0, False))
    except OSError: pass
    return out


def pkg_of(cmdfile):
    s = open(cmdfile).read()
    m = re.search(r"--output-ji (\S+)", s)
    return os.path.basename(os.path.dirname(m[1])) if m else "?"


def manifest_graph(env):
    """-> (deps: name -> set(names), exts: extname -> (parent, [triggers]))"""
    deps, exts = collections.defaultdict(set), {}
    cur = None; sec = None
    try: lines = open(f"/opt/jl/envs/{env}/Manifest.toml").read().splitlines()
    except OSError: return deps, exts
    for l in lines:
        m = re.match(r"^\[\[deps\.([^\]]+)\]\]", l)
        if m: cur = m[1]; sec = None; deps[cur]; continue
        m = re.match(r"^\s*\[deps\.([^.\]]+)\.(\w+)\]", l)
        if m: cur = m[1]; sec = m[2]; continue
        if cur is None: continue
        if sec is None:
            m = re.match(r'^deps = \[(.*)\]', l)
            if m: deps[cur] |= set(re.findall(r'"([^"]+)"', m[1])); continue
        if sec == "deps":
            m = re.match(r'^\s*(\w+) = "', l)
            if m: deps[cur].add(m[1])
        if sec == "extensions":
            m = re.match(r'^\s*(\w+) = (.*)$', l)
            if m: exts[m[1]] = (cur, re.findall(r'"([^"]+)"', m[2]))
    return deps, exts


def closure(deps):
    memo = {}
    def go(n, stack=()):
        if n in memo: return memo[n]
        if n in stack: return set()
        r = set()
        for d in deps.get(n, ()): r.add(d); r |= go(d, stack + (n,))
        memo[n] = r; return r
    return {n: go(n) for n in list(deps)}


def sig_class(d, roots):
    """-> (class, method root, external stdlibs, package owners)"""
    if not d or not d.get("ok") or d.get("method") is None: return "unknown", None, [], []
    kind = lambda r: roots.get(r, {}).get("kind", "pkg")
    mr = d["method"]["root"]; mk = kind(mr)
    tk = {r: kind(r) for r in d["troots"]}
    pk = sorted(r for r, k in tk.items() if k not in BASEY)
    ext = sorted({r for r, k in tk.items() if k == "stdlib"} | ({mr} if mk == "stdlib" else set()))
    if mk in BASEY:
        if not pk: return ("1b" if ext else "1a"), mr, ext, []
        return "2", mr, ext, pk
    return "3", mr, ext, sorted(set(pk) | {mr})


def regex_roots(sig):
    return set(re.findall(r'(?<![\w."#])([A-Za-z_]\w*)\.(?=[A-Za-z_"@#(:!])', sig))


# ---------------------------------------------------------------- load
W = {}          # (env, pid) -> pkg
E = []          # (env, pid, pkg, sig, ms, recompile)
bad = 0
parent = {}     # env -> [(sig, ms, rec)]
for env in ENVS:
    d = os.path.join(A.traceroot, env)
    for c in sorted(glob.glob(d + "/*.cmd")):
        pid = os.path.basename(c)[:-4]; pkg = pkg_of(c); W[(env, pid)] = pkg
        for sig, ms, rec in read_trace(f"{d}/{pid}.trace"):
            if sig is None: bad += 1; continue
            E.append((env, pid, pkg, sig, ms, rec))
    parent[env] = [x for x in read_trace(d + "/parent.trace") if x[0] is not None]

CL = {}         # env -> sig -> record ; ROOTS env -> name -> info
ROOTS = {}
for env in ENVS:
    CL[env] = {}; ROOTS[env] = {}
    p = os.path.join(A.classdir, env + ".jsonl")
    if not os.path.exists(p): continue
    for l in open(p):
        d = json.loads(l)
        if d.get("header"):
            ROOTS[env] = {r["name"]: r for r in d["roots"]}; continue
        CL[env][d["sig"]] = d
CLEAN = {}
for p in A.clean:
    if not os.path.exists(p): continue
    for l in open(p):
        d = json.loads(l)
        if not d.get("header"): CLEAN.setdefault(d["sig"], d)

cls_cache = {}
def cls(env, sig):
    k = (env, sig)
    if k not in cls_cache: cls_cache[k] = sig_class(CL[env].get(sig), ROOTS[env])
    return cls_cache[k]

out = open(os.path.join(A.outdir, "summary.md"), "w")
def P(*a):
    s = " ".join(str(x) for x in a); print(s); out.write(s + "\n")
def fmt(ms): return f"{ms / 1000:8.2f}"
def pct(a, b): return f"{100 * a / b:5.1f}%" if b else "   -  "

# ---------------------------------------------------------------- what the driver printed (verbose=true)
ANSI = re.compile(r"\x1b\[[0-9;?]*[ -/]*[@-~]|\r")
VLINE = re.compile(r"^\s*([\d.]+) (m?s) │\s*([\d.]+)s\s+([\d.]+)s\s+([\d.]+)s │\s*(\d+)\s+([\d.]+)s\s+([\d.]+|-)(?:MB)?\s+(\d+|-)(?:MB)?\s+[✓?✗]\s+(.+?)\s*$")
VERB = {}
def read_verbose(env):
    r = {}
    try: txt = ANSI.sub("", open(os.path.join(A.traceroot, env, "precompile.log"), errors="replace").read())
    except OSError: return r
    for l in txt.splitlines():
        m = VLINE.match(l)
        if not m: continue
        tot = float(m[1]) / (1000 if m[2] == "ms" else 1)
        r[m[10].replace(" → ", ">")] = dict(total=tot, include=float(m[3]), deps=float(m[4]), comp=float(m[5]), methods=int(m[6]),
                                           img=float(m[7]), cache_mb=0.0 if m[8] == "-" else float(m[8]), rss_mb=0 if m[9] == "-" else int(m[9]))
    return r
P("## What the driver reports per environment (precompilepkgs(verbose=true)), and the trace next to it\n")
P("| env | images | sum total s | sum include s | of it deps s | of it compile s | sum image generation s | cache MB | trace sum s | trace / compile |")
P("|---|---|---|---|---|---|---|---|---|---|")
vs = collections.Counter()
for env in ENVS:
    VERB[env] = v = read_verbose(env)
    tr = sum(e[4] for e in E if e[0] == env) / 1000
    c = {k: sum(x[k] for x in v.values()) for k in ("total", "include", "deps", "comp", "img", "cache_mb")}
    P(f"| {env} | {len(v)} | {c['total']:.1f} | {c['include']:.1f} | {c['deps']:.1f} | {c['comp']:.1f} | {c['img']:.1f} | {c['cache_mb']:.0f} | {tr:.1f} | {tr / c['comp'] if c['comp'] else 0:.2f} |")
    for k in c: vs[k] += c[k]
    vs["tr"] += tr; vs["n"] += len(v)
P(f"| **sum** | {vs['n']} | {vs['total']:.1f} | {vs['include']:.1f} | {vs['deps']:.1f} | {vs['comp']:.1f} | {vs['img']:.1f} | {vs['cache_mb']:.0f} | {vs['tr']:.1f} | {vs['tr'] / vs['comp'] if vs['comp'] else 0:.2f} |")
P("")

# ---------------------------------------------------------------- per environment
P("## Per environment (a duplicate = compiled by two or more workers of the same environment)\n")
P("| env | workers | workers that compiled | trace lines | distinct sigs | total s | recompile s | dup sigs | dup s | dup 1a s | dup 1b s | dup 2 s | dup 3 s | dup unknown s | all 1a s | all 1b s |")
P("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
TOT = collections.Counter()
per_env_sig = {}
for env in ENVS:
    ev = [e for e in E if e[0] == env]
    sw = collections.defaultdict(set); st = collections.Counter()
    for _, pid, pkg, sig, ms, rec in ev: sw[sig].add(pid); st[sig] += ms
    per_env_sig[env] = (sw, st)
    total = sum(st.values()); rec = sum(e[4] for e in ev if e[5])
    dup = [s for s in sw if len(sw[s]) >= 2]
    byc = collections.Counter(); allc = collections.Counter()
    for s in sw:
        c = cls(env, s)[0]; allc[c] += st[s]
        if len(sw[s]) >= 2: byc[c] += st[s]
    nw = len([k for k in W if k[0] == env]); nwc = len({e[1] for e in ev})
    P(f"| {env} | {nw} | {nwc} | {len(ev)} | {len(sw)} | {fmt(total)} | {fmt(rec)} | {len(dup)} | {fmt(sum(st[s] for s in dup))} | "
      + " | ".join(fmt(byc[c]) for c in ("1a", "1b", "2", "3", "unknown")) + f" | {fmt(allc['1a'])} | {fmt(allc['1b'])} |")
    TOT["workers"] += nw; TOT["lines"] += len(ev); TOT["total"] += total; TOT["rec"] += rec; TOT["dupn"] += len(dup)
    TOT["dup"] += sum(st[s] for s in dup)
    for c in ("1a", "1b", "2", "3", "unknown"): TOT["dup" + c] += byc[c]; TOT["all" + c] += allc[c]
P(f"| **sum** | {TOT['workers']} | | {TOT['lines']} | | {fmt(TOT['total'])} | {fmt(TOT['rec'])} | {TOT['dupn']} | {fmt(TOT['dup'])} | "
  + " | ".join(fmt(TOT['dup' + c]) for c in ("1a", "1b", "2", "3", "unknown")) + f" | {fmt(TOT['all1a'])} | {fmt(TOT['all1b'])} |")
P(f"| share of total | | | | | 100% | {pct(TOT['rec'], TOT['total'])} | | {pct(TOT['dup'], TOT['total'])} | "
  + " | ".join(pct(TOT['dup' + c], TOT['total']) for c in ("1a", "1b", "2", "3", "unknown"))
  + f" | {pct(TOT['all1a'], TOT['total'])} | {pct(TOT['all1b'], TOT['total'])} |")
P(f"\nunparsed trace lines: {bad}")

# ---------------------------------------------------------------- pooled
first_env = {}
for env in ENVS:
    for (e, pid), pkg in W.items():
        if e == env: first_env.setdefault(pkg, env)
PE = [e for e in E if first_env.get(e[2]) == e[0]]
sw = collections.defaultdict(set); st = collections.Counter(); srec = collections.Counter(); senv = {}
for env, pid, pkg, sig, ms, rec in PE:
    sw[sig].add(pkg); st[sig] += ms; senv.setdefault(sig, env)
    if rec: srec[sig] += 1
def pcls(sig):
    # the class from the first environment that could evaluate the signature
    best = None
    for env in ENVS:
        if sig in CL[env]:
            c = cls(env, sig)
            if c[0] != "unknown": return c
            best = best or c
    return best or ("unknown", None, [], [])
ptotal = sum(st.values())
P("\n## Pooled (every image once; a duplicate = compiled by two or more images)\n")
P(f"images: {len(first_env)}, images that compiled something: {len({e[2] for e in PE})}, trace lines: {len(PE)}, distinct signatures: {len(sw)}, "
  f"total compile time {ptotal / 1000:.1f} s, of it marked recompile {sum(e[4] for e in PE if e[5]) / 1000:.1f} s\n")
P("| class | sigs | time s | share | sigs in 2+ images | their time s | share of total | sigs in 3+ | time s | sigs in 5+ | time s |")
P("|---|---|---|---|---|---|---|---|---|---|---|")
rows = collections.defaultdict(lambda: collections.Counter())
for s in sw:
    c = pcls(s)[0]; n = len(sw[s]); r = rows[c]
    r["n"] += 1; r["t"] += st[s]
    for k in (2, 3, 5):
        if n >= k: r[f"n{k}"] += 1; r[f"t{k}"] += st[s]
allr = collections.Counter()
for c in ("1a", "1b", "2", "3", "unknown"):
    r = rows[c]; allr.update(r)
    P(f"| {c} | {r['n']} | {fmt(r['t'])} | {pct(r['t'], ptotal)} | {r['n2']} | {fmt(r['t2'])} | {pct(r['t2'], ptotal)} | {r['n3']} | {fmt(r['t3'])} | {r['n5']} | {fmt(r['t5'])} |")
r = allr
P(f"| **all** | {r['n']} | {fmt(r['t'])} | 100% | {r['n2']} | {fmt(r['t2'])} | {pct(r['t2'], ptotal)} | {r['n3']} | {fmt(r['t3'])} | {r['n5']} | {fmt(r['t5'])} |")

# unknown: what do the names say
unk = [s for s in sw if pcls(s)[0] == "unknown"]
if unk:
    stdn = set(os.listdir("/opt/jl/build/usr/share/julia/stdlib/v1.15")) | {"Base", "Core"}
    u1 = [s for s in unk if regex_roots(s) <= stdn]
    P(f"\nunknown signatures: {len(unk)}, {sum(st[s] for s in unk) / 1000:.2f} s; of them naming only Base/Core/stdlib modules: {len(u1)}, "
      f"{sum(st[s] for s in u1) / 1000:.2f} s (in 2+ images: {sum(st[s] for s in u1 if len(sw[s]) >= 2) / 1000:.2f} s)")
    errs = collections.Counter()
    for s in unk:
        d = None
        for env in ENVS:
            d = CL[env].get(s) or d
        errs[(d or {}).get("err", "no method" if d and d.get("ok") else "not classified")[:70]] += 1
    for k, v in errs.most_common(8): P(f"  {v:5d}  {k}")

# ---------------------------------------------------------------- class 1 detail
def clean_state(sig):
    d = CLEAN.get(sig)
    if d is None: return "?"
    if not d.get("ok"): return "noeval"
    if d.get("exact_compiled") or d.get("hint_compiled"): return "native"
    if (d.get("exact_nci") or 0) > 0 or (d.get("hint_nci") or 0) > 0: return "inferred"
    if d.get("exact_mi"): return "mi-only"
    return "absent"

c1 = [s for s in sw if pcls(s)[0] in ("1a", "1b")]
c1d = sorted([s for s in c1 if len(sw[s]) >= 2], key=lambda s: -st[s])
P(f"\n## Class 1, pooled: {len(c1)} signatures, {sum(st[s] for s in c1) / 1000:.2f} s; in 2+ images: {len(c1d)}, {sum(st[s] for s in c1d) / 1000:.2f} s\n")
if CLEAN:
    cs = collections.Counter(); ct = collections.Counter(); crec = collections.Counter()
    for s in c1d:
        k = clean_state(s); cs[k] += 1; ct[k] += st[s]
        if srec[s]: crec[k] += 1
    P("State of the class-1 duplicates in a session of the stock build without packages (clean):")
    P("| state | sigs | time s | of them with a `# recompile` line |")
    P("|---|---|---|---|")
    for k, v in cs.most_common(): P(f"| {k} | {v} | {fmt(ct[k])} | {crec[k]} |")
P(f"\nTop {A.top} class-1 signatures compiled by two or more images (pooled):\n")
P("| # | images | time ms | ms per image | class | sysimage state | recompile lines | signature |")
P("|---|---|---|---|---|---|---|---|")
for i, s in enumerate(c1d[:A.top]):
    c = pcls(s)
    P(f"| {i + 1} | {len(sw[s])} | {st[s]:.1f} | {st[s] / len(sw[s]):.1f} | {c[0]}{' ' + ','.join(c[2]) if c[2] else ''} | {clean_state(s)} | {srec[s]} | `{s if len(s) < 260 else s[:257] + '...'}` |")

# external stdlibs in 1b
ex = collections.Counter(); exn = collections.Counter()
for s in c1d:
    c = pcls(s)
    if c[0] == "1b":
        for x in c[2]: ex[x] += st[s]; exn[x] += 1
if ex:
    P("\nClass 1b duplicates by standard library involved (a signature counts for each library it names):\n")
    P("| stdlib | sigs | time s |"); P("|---|---|---|")
    for k, v in ex.most_common(25): P(f"| {k} | {exn[k]} | {fmt(v)} |")

# by function, class 1 duplicates
byf = collections.Counter(); byfn = collections.Counter()
for s in c1d:
    m = re.match(r"Tuple\{(typeof\([^)]*\)|[^,{}]+(?:\{[^}]*\})?)", s)
    f = m[1] if m else "?"
    if f.startswith("typeof(Core.kwcall)"):
        m2 = re.search(r"typeof\(Core\.kwcall\), .*?, (typeof\([^)]*\))", s); f = "kwcall " + (m2[1] if m2 else "?")
    byf[f] += st[s]; byfn[f] += 1
P("\nClass 1 duplicates by function (top 30):\n"); P("| function | sigs | time s |"); P("|---|---|---|")
for k, v in byf.most_common(30): P(f"| `{k}` | {byfn[k]} | {fmt(v)} |")

# ---------------------------------------------------------------- the rest: who owns it
graphs = {env: manifest_graph(env) for env in ENVS}
clos = {env: closure(graphs[env][0]) for env in ENVS}
def home(sig, owners):
    """the package that could hold a precompile statement: the owner that depends on all other owners"""
    env = senv[sig]; deps, exts = graphs[env]; cl = clos[env]
    def depset(o):
        if o in exts:
            par, trig = exts[o]; r = {par, *trig}
            for x in (par, *trig): r |= cl.get(x, set())
            return r
        return cl.get(o, set())
    owners = [o for o in owners]
    if not owners: return "(Base/stdlib)"
    for o in owners:
        if all(p == o or p in depset(o) for p in owners): return o
    return "(no single owner: " + "+".join(owners) + ")"
for c in ("2", "3"):
    hs = collections.Counter(); hn = collections.Counter(); ex1 = {}
    for s in sw:
        k = pcls(s)
        if k[0] != c or len(sw[s]) < 2: continue
        h = home(s, k[3]); hs[h] += st[s]; hn[h] += 1
        if h not in ex1 or st[s] > st[ex1[h]]: ex1[h] = s
    P(f"\nClass {c} duplicates (pooled) by the package that could hold the precompile statement (top 25 of {len(hs)}):\n")
    P("| home | sigs | time s | costliest signature (images, ms) |"); P("|---|---|---|---|")
    for h, v in hs.most_common(25):
        s = ex1[h]; P(f"| {h} | {hn[h]} | {fmt(v)} | `{s[:150]}` ({len(sw[s])}, {st[s]:.0f}) |")

# ---------------------------------------------------------------- driver process
P("\n## The driver process (the julia that calls the precompile driver), not a worker\n")
P("| env | lines | time s | class 1a s | class 1b s |"); P("|---|---|---|---|---|")
for env in ENVS:
    t = sum(x[1] for x in parent[env]); c = collections.Counter()
    for sig, ms, rec in parent[env]:
        d = CL[env].get(sig); c[sig_class(d, ROOTS[env])[0]] += ms
    P(f"| {env} | {len(parent[env])} | {fmt(t)} | {fmt(c['1a'])} | {fmt(c['1b'])} |")

# ---------------------------------------------------------------- files for the next step
with open(os.path.join(A.outdir, "sigs_pooled.tsv"), "w") as f:
    f.write("images\tms\tclass\tmroot\textstd\tpkgowners\tstate\trecompile\timages_list\tsig\n")
    for s in sorted(sw, key=lambda s: -st[s]):
        c = pcls(s)
        f.write(f"{len(sw[s])}\t{st[s]:.1f}\t{c[0]}\t{c[1]}\t{','.join(c[2])}\t{','.join(c[3])}\t{clean_state(s)}\t{srec[s]}\t{','.join(sorted(sw[s])[:12])}\t{s}\n")
# class 1 candidates: every class-1 signature seen in any worker of any environment (for the clean check)
allc1 = {}
for env, pid, pkg, sig, ms, rec in E:
    c = cls(env, sig)
    if c[0] in ("1a", "1b"): allc1.setdefault(sig, c[0])
for c in ("1a", "1b"):
    with open(os.path.join(A.outdir, f"class{c}_all.txt"), "w") as f:
        for s, k in allc1.items():
            if k == c: f.write(s + "\n")
    with open(os.path.join(A.outdir, f"class{c}_dup.txt"), "w") as f:
        for s in c1d:
            if pcls(s)[0] == c: f.write(s + "\n")
json.dump({"total_ms": TOT["total"], "pooled_total_ms": ptotal, "pooled": {c: dict(rows[c]) for c in rows},
           "per_env": {k: v for k, v in TOT.items()}}, open(os.path.join(A.outdir, "summary.json"), "w"), indent=1)
out.close()
