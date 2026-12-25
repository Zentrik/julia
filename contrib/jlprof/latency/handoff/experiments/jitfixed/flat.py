#!/usr/bin/env python3
"""flat.py DB RUN MARKS NFUN [TOP] [UNDERREGEX]: self time by leaf function inside the mark window, us per function"""
import duckdb, sys, re, collections
db = duckdb.connect(sys.argv[1], read_only=True)
run = sys.argv[2]; a, b = [int(x) for x in open(sys.argv[3]).read().split()]; N = int(sys.argv[4])
top = int(sys.argv[5]) if len(sys.argv) > 5 else 40
under = re.compile(sys.argv[6]) if len(sys.argv) > 6 and sys.argv[6] else None
hz, t0 = db.execute("select hz, t0 from runs where run=?", [run]).fetchone()
a -= t0; b -= t0
rows = db.execute("""select s.funcs, s.dsos, count(*) from samples x join stacks s on s.run=x.run and s.stack_id=x.stack_id
  where x.run=? and x.kind='cpu' and x.ts>=? and x.ts<? and x.comm='julia' group by all""", [run, a, b]).fetchall()
tot = sum(c for _, _, c in rows)
leaf = collections.Counter(); dso = collections.Counter(); sel = 0
for funcs, dsos, c in rows:
    if under and not any(under.search(f) for f in funcs): continue
    sel += c
    # skip kernel frames to find the user leaf, but keep a kernel bucket
    if dsos and dsos[0] == "[kernel]":
        i = next((i for i, d in enumerate(dsos) if d != "[kernel]"), None)
        name = "[kernel] <- " + (funcs[i] if i is not None else "?")
        dso["[kernel]"] += c
    else:
        name = funcs[0] if funcs else "?"; dso[dsos[0] if dsos else "?"] += c
    leaf[name] += c
us = lambda n: n / hz * 1e6 / N
print(f"selected {sel} of {tot} samples = {us(sel):.1f} us/fn")
for d, c in dso.most_common(12): print(f"{us(c):8.1f} {100*c/sel:5.1f}%  DSO {d}")
cum = 0
for f, c in leaf.most_common(top):
    cum += c
    print(f"{us(c):8.1f} {100*c/sel:5.1f}% {100*cum/sel:5.1f}%  {f[:170]}")
