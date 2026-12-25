#!/usr/bin/env python3
# gen.py LIB STEPSPEC OUT : sample text symbols of LIB (from nm -S) and write "offset\tsymbol+delta" lines
import subprocess, sys, re
lib, out = sys.argv[1], sys.argv[3]
steps = dict(kv.split("=") for kv in sys.argv[2].split(",")) if sys.argv[2] else {}
default = int(steps.get("default", 20))
def cat(name):
    for p in ("jfptr_", "julia_", "japi1_", "japi3_", "jlplt", "jlcapi", "jl_", "j_", "tojlinvoke", "jlpkg"):
        if name.startswith(p): return p
    return "other"
syms = []
for line in subprocess.run(["nm", "-S", "--defined-only", lib], capture_output=True, text=True).stdout.splitlines():
    f = line.split()
    if len(f) == 4 and f[2] in "tTwWiI":
        syms.append((int(f[0], 16), int(f[1], 16), f[3]))
    elif len(f) == 3 and f[1] in "tTwWiI":
        syms.append((int(f[0], 16), 0, f[2]))
syms.sort()
count = {}
lines = []
for addr, size, name in syms:
    c = cat(name)
    n = count.get(c, 0); count[c] = n + 1
    step = int(steps.get(c, default))
    if n % step: continue
    deltas = {0, 1, size // 2, max(size - 1, 0)}
    for d in sorted(deltas):
        lines.append(f"{addr + d:x}\t{name}+{d}/{size}")
# section edges
for line in subprocess.run(["readelf", "-SW", lib], capture_output=True, text=True).stdout.splitlines():
    m = re.match(r"\s*\[\s*\d+\]\s+(\S+)\s+\S+\s+([0-9a-f]+)\s+[0-9a-f]+\s+([0-9a-f]+)", line)
    if m and m.group(1) in (".init", ".fini", ".plt", ".plt.got", ".plt.sec", ".text", ".data", ".rodata", ".got"):
        a, s = int(m.group(2), 16), int(m.group(3), 16)
        for d in (0, 4, 17, max(s - 1, 0)):
            lines.append(f"{a + d:x}\tSECTION{m.group(1)}+{d}/{s}")
        lines.append(f"{a + s:x}\tSECTIONEND{m.group(1)}")
        if a > 0: lines.append(f"{a - 1:x}\tSECTIONBEFORE{m.group(1)}")
open(out, "w").write("\n".join(lines) + "\n")
print(lib, len(syms), "text syms ->", len(lines), "addresses", count)
