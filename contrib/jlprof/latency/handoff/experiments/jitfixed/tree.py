#!/usr/bin/env python3
"""tree.py DB RUN MARKS NFUN [MINPCT] [ROOTREGEX] [MAXDEPTH]: top-down tree of CPU samples inside the mark window, in us per function"""
import duckdb, sys, re, collections
db = duckdb.connect(sys.argv[1], read_only=True)
run = sys.argv[2]; a, b = [int(x) for x in open(sys.argv[3]).read().split()]; N = int(sys.argv[4])
minpct = float(sys.argv[5]) if len(sys.argv) > 5 else 1.0
rootre = re.compile(sys.argv[6]) if len(sys.argv) > 6 and sys.argv[6] else None
maxdepth = int(sys.argv[7]) if len(sys.argv) > 7 else 60
hz, t0 = db.execute("select hz, t0 from runs where run=?", [run]).fetchone()
a -= t0; b -= t0
rows = db.execute("""select s.funcs, count(*) from samples x join stacks s on s.run=x.run and s.stack_id=x.stack_id
  where x.run=? and x.kind='cpu' and x.ts>=? and x.ts<? and x.comm='julia' group by all""", [run, a, b]).fetchall()
tot = sum(c for _, c in rows)
class Node:
    __slots__ = ("n", "self_", "ch")
    def __init__(s): s.n = 0; s.self_ = 0; s.ch = {}
root = Node()
for funcs, c in rows:
    fs = list(reversed(funcs))
    if rootre:
        i = next((i for i, f in enumerate(fs) if rootre.search(f)), None)
        if i is None: continue
        fs = fs[i:]
    node = root; node.n += c
    for f in fs:
        node = node.ch.setdefault(f, Node()); node.n += c
    node.self_ += c
us = lambda n: n / hz * 1e6 / N
print(f"window {(b-a)/1e9:.3f}s samples {tot} = {tot/hz:.3f}s cpu; root {root.n} = {us(root.n):.1f} us/fn")
def show(node, name, d):
    if d > maxdepth: return
    print(f"{us(node.n):8.1f} {100*node.n/tot:5.1f}% {us(node.self_):7.1f} {'  '*d}{name[:150]}")
    for k, ch in sorted(node.ch.items(), key=lambda kv: -kv[1].n):
        if 100 * ch.n / tot >= minpct: show(ch, k, d + 1)
show(root, "ROOT", 0)
