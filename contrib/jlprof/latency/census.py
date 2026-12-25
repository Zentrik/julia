#!/usr/bin/env python3
"""Count what each benchmark compiled, from the files that `bench.py run --trace DIR` writes (--trace-compile-timing).

usage: census.py DIR/<variant> [--filter REGEX] [--top N] [--against DIR/<other variant>] [--md]

Per benchmark: the number of methods that were compiled natively during the session, how many of those were recompiled
after an invalidation, the sum of the listed times, and the costliest entries. The counts are exact and repeatable on a
noisy machine; the times are one sample and can overlap (a method's time includes callees compiled with it), so use the
sums to rank, not to add up. With --against: the same counts for a second variant, side by side.
"""
import argparse, collections, os, re, sys

LINE = re.compile(r"#=\s*([\d.]+) ms =# precompile\((.*)\)(\s*# recompile)?\s*$")


def owner(sig):
    """module that owns the called function, e.g. Base, Base.Sort, Plots"""
    m = re.match(r"Tuple\{(?:typeof\(([^)]*)\)|Type\{([^},]*)|([^,}]*))", sig)
    if not m: return "?"
    f = (m[1] or m[2] or m[3] or "?").strip()
    f = re.sub(r"\{.*", "", f)
    parts = f.split(".")
    if "var\"" in f or len(parts) == 1: return parts[0] if len(parts) > 1 else "(builtin or Main)"
    return ".".join(parts[:-1])


def read(path):
    rows = []
    for l in open(path, errors="replace"):
        i = l.find("#=")
        m = LINE.match(l[i:]) if i >= 0 else None
        if m: rows.append((float(m[1]), m[2], bool(m[3])))
    return rows


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("dir"); ap.add_argument("--filter", default=""); ap.add_argument("--top", type=int, default=0)
    ap.add_argument("--against", default=None); ap.add_argument("--md", action="store_true"); ap.add_argument("--modules", action="store_true", help="also list the time per owning module")
    A = ap.parse_args()
    names = sorted(f[:-6] for f in os.listdir(A.dir) if f.endswith(".trace") and re.search(A.filter, f))
    sep = " | " if A.md else "  "
    def row(c): print(("| " if A.md else "") + sep.join(c) + (" |" if A.md else ""))
    head = [f"{'benchmark':34s}", f"{'compiled':>8s}", f"{'recomp':>6s}", f"{'sum ms':>8s}"]
    if A.against: head += [f"{'compiled':>8s}", f"{'recomp':>6s}", f"{'sum ms':>8s}"]
    head += ["costliest"]
    row(head)
    if A.md: row(["---"] * len(head))
    for n in names:
        rows = read(os.path.join(A.dir, n + ".trace"))
        c = [f"{n:34s}", f"{len(rows):8d}", f"{sum(r[2] for r in rows):6d}", f"{sum(r[0] for r in rows):8.1f}"]
        if A.against:
            p = os.path.join(A.against, n + ".trace"); o = read(p) if os.path.exists(p) else None
            c += [f"{len(o):8d}", f"{sum(r[2] for r in o):6d}", f"{sum(r[0] for r in o):8.1f}"] if o is not None else [" " * 8, " " * 6, " " * 8]
        big = max(rows, default=None)
        c.append(f"{big[0]:.0f} ms {big[1][:90]}" if big else "")
        row(c)
        if A.modules:
            by = collections.Counter()
            for t, s, _ in rows: by[owner(s)] += t
            print("      by module: " + ", ".join(f"{k} {v:.0f}" for k, v in by.most_common(8)))
        for t, s, rc in sorted(rows, reverse=True)[:A.top]:
            print(f"      {t:8.1f} ms {'R ' if rc else '  '}{s[:150]}")


if __name__ == "__main__":
    main()
