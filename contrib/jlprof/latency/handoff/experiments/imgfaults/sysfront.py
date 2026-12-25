# Where does startup write into the system image heap? Binds + fptr'd CodeInstances, by 4 KiB page. Read-only.
import struct, sys, mmap
fn = sys.argv[1]
f = open(fn, 'rb'); data = mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ)
pref, pstart, psize, heap_size, pfree, gvar_objects = struct.unpack_from('<6Q', data, 0x98)
names = ['imports','auxdata','strtab','binds','slides','specials','gvars','fixup_types','fixup_objs','fptrs']
secs = {n: struct.unpack_from('<QQ', data, 0xe0 + 16*i) for i, n in enumerate(names)}
print(f"file {len(data):,} B  preferred_base {pref:#x} payload_start {pstart:#x} heap {heap_size:,} ({heap_size/4096:.0f} pg) pointer part {pfree:,} ({pfree/4096:.0f} pg)")
for n in names: print(f"   {n:12s} off {secs[n][0]:>12,} size {secs[n][1]:>10,}")
def sec(n):
    off, size = secs[n]; return data[pstart+off: pstart+off+size]
nw64 = (pfree // 8 + 63) // 64
s = sec('binds'); binds = []
if len(s) == nw64 * 8:
    for i in range(nw64):
        bits = struct.unpack_from('<Q', s, 8*i)[0]
        while bits:
            low = bits & -bits; binds.append(64*i + low.bit_length() - 1); bits ^= low
else:
    p = 0; word = 0
    while p < len(s):
        g = s[p]; p += 1
        if g == 0: g = struct.unpack_from('<I', s, p)[0]; p += 4
        word += g; binds.append(word)
heap_off = pstart & 4095   # heap starts this many bytes into its first mapped page
pg = lambda o: (o + heap_off) // 4096
bpages = set(pg(w*8) for w in binds)
fp = struct.unpack_from(f'<{secs["fptrs"][1]//8}Q', sec('fptrs'))
cis = sorted(set(x & ~7 for x in fp if x))
CI_SIZE = int(sys.argv[2]) if len(sys.argv) > 2 else 112
fpages = set()
for o in cis:
    for q in range(pg(o), pg(o + CI_SIZE - 1) + 1): fpages.add(q)
fo = struct.unpack_from(f'<{secs["fixup_objs"][1]//8}Q', sec('fixup_objs'))
opages = set(pg(o) for o in fo)
print(f"binds {len(binds):,} on {len(bpages):,} pages, last at heap offset {binds[-1]*8:,} (page {pg(binds[-1]*8)})")
print(f"native CIs {len(cis):,} on {len(fpages):,} pages (CI size assumed {CI_SIZE}), span {cis[0]:,}..{cis[-1]:,} (pages {pg(cis[0])}..{pg(cis[-1])})")
print(f"fixup_objs {len(fo):,} on {len(opages)} pages, span {min(fo):,}..{max(fo):,}")
u = bpages | fpages | opages
print(f"union {len(u):,} pages; max page {max(u)}")
# density profile: pages in union per 64-page (256 KiB) chunk
top = max(u) + 1
row = []
for c in range(0, top, 64):
    row.append(sum(1 for q in range(c, min(c+64, top)) if q in u))
print("written pages per 256 KiB chunk:", row)
# candidate prefix ends: for each prefix length N, pages in prefix that are written / N and written pages beyond
import bisect
su = sorted(u)
for N in (256, 512, 1024, 1200, 1280, 1300, 1344, 1408, 1536, 2048, top):
    inside = bisect.bisect_left(su, N)
    print(f"  prefix {N:5d} pages ({N*4/1024:5.1f} MiB): {inside:5d} written inside ({100*inside/N:5.1f}%), {N-inside:4d} populated needlessly, {len(su)-inside:4d} written pages beyond")
# runs of consecutive written pages
runs = []; start = prev = su[0]
for q in su[1:]:
    if q != prev + 1: runs.append((start, prev)); start = q
    prev = q
runs.append((start, prev))
print(f"{len(runs)} runs of consecutive written pages; longest {sorted((b-a+1 for a,b in runs), reverse=True)[:8]}")
