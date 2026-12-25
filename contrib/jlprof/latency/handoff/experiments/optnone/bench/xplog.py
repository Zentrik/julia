#!/usr/bin/env python3
"""Parse a JL_XP_LOG file of the experimental build.
E thunk uninferred optnone nstmts llvm_instructions name            (one per emitted function)
T nstmts ccall defs loops forced compiled infer_ns compile_ns run_ns file:line   (one per evaluated top-level thunk)
compiled: 0 interpreted, 1 compiled from uninferred source, 2 inferred and compiled.
"""
import sys, collections

def parse(path):
    thunks, funcs, stack = [], [], []
    for l in open(path, errors="replace"):
        f = l.rstrip("\n").split(" ", 6 if l.startswith("E") else 10)
        if f[0] == "E" and len(f) >= 7:
            e = dict(thunk=int(f[1]), uninf=int(f[2]), optnone=int(f[3]), nst=int(f[4]), ninst=int(f[5]), name=f[6])
            funcs.append(e)
            if e["thunk"]: stack.append(e)
        elif f[0] == "T" and len(f) >= 11:
            t = dict(nlow=int(f[1]), ccall=int(f[2]), defs=int(f[3]), loops=int(f[4]), forced=int(f[5]), compiled=int(f[6]),
                     infer=int(f[7]) / 1e6, compile=int(f[8]) / 1e6, run=int(f[9]) / 1e6, loc=f[10], e=None)
            if t["compiled"] and stack: t["e"] = stack.pop()
            thunks.append(t)
    return thunks, funcs

if __name__ == "__main__":
    thunks, funcs = parse(sys.argv[1])
    comp = [t for t in thunks if t["compiled"]]
    print(f"thunks {len(thunks)}  interpreted {len(thunks) - len(comp)}  compiled-uninferred {sum(t['compiled'] == 1 for t in thunks)}  compiled-inferred {sum(t['compiled'] == 2 for t in thunks)}")
    print(f"emitted functions {len(funcs)}: thunks {sum(e['thunk'] for e in funcs)}, uninferred {sum(e['uninf'] for e in funcs)}, optnone {sum(e['optnone'] for e in funcs)}")
    tot = lambda k, ts: sum(t[k] for t in ts)
    print(f"compiled thunks: infer {tot('infer', comp):.1f} ms  compile {tot('compile', comp):.1f} ms  run {tot('run', comp):.1f} ms")
    if "-v" in sys.argv:
        for t in sorted(comp, key=lambda t: -(t["infer"] + t["compile"]))[:40]:
            e = t["e"] or {}
            print(f"  nlow {t['nlow']:6d} nopt {e.get('nst', -1):6d} inst {e.get('ninst', -1):7d} optnone {e.get('optnone', -1)} c{t['compiled']} infer {t['infer']:8.1f} compile {t['compile']:8.1f} run {t['run']:9.1f}  {t['loc']}")
