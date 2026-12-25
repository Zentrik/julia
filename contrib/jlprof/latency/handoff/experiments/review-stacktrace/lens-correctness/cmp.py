import sys, re
# compare non-C frames of two outputs line by line
def parse(path):
    d = []
    for l in open(path):
        head, _, rest = l.rstrip("\n").partition(" :: ")
        frs = [f for f in rest.split(" || ")] if rest else []
        d.append((re.sub(r" skip=\d", "", head.split(" n=")[0]), frs))
    return d
a, b = parse(sys.argv[1]), parse(sys.argv[2])
assert len(a) == len(b)
nd = 0; nj = 0
for (ha, fa), (hb, fb) in zip(a, b):
    assert ha == hb, (ha, hb)
    ja = [f for f in fa if " C=0 " in f]; jb = [f for f in fb if " C=0 " in f]
    nj += bool(ja)
    if ja != jb:
        nd += 1
        if nd <= 10: print("DIFF", ha, "\n   ", ja, "\n   ", jb)
print("addresses:", len(a), "with julia frames:", nj, "differences in non-C frames:", nd)
