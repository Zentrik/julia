#!/usr/bin/env python3
"""extpagemap.py PID [PATTERN ...]: for every mapping of PID whose line contains a PATTERN (default sys.so.ji),
print resident pages, private (anonymous = written or anonymous-backed) pages, and smaps totals. Needs root."""
import sys, struct, re
pid = sys.argv[1]; pats = sys.argv[2:] or ["sys.so.ji"]
PREFIX = 1255
def smaps(pid):
    d = {}; cur = None
    for l in open(f"/proc/{pid}/smaps"):
        m = re.match(r"^([0-9a-f]+)-([0-9a-f]+) ", l)
        if m: cur = l.split()[0]; d[cur] = {}; continue
        k, _, v = l.partition(":")
        v = v.split()
        if v and v[0].isdigit(): d[cur][k] = int(v[0])
    return d
sm = smaps(pid)
tot = dict(pages=0, resident=0, private=0, thp=0, rss=0, pdirty=0, pclean=0, shared=0)
with open(f"/proc/{pid}/pagemap", "rb") as pm:
    for l in open(f"/proc/{pid}/maps"):
        if not any(p in l for p in pats): continue
        rng = l.split()[0]; a, b = (int(x, 16) for x in rng.split("-")); n = (b - a) >> 12
        pm.seek((a >> 12) * 8); buf = struct.unpack(f"<{n}Q", pm.read(8 * n))
        present = [x >> 63 & 1 for x in buf]; anon = [(x >> 63 & 1) and not (x >> 61 & 1) for x in buf]
        w = [i for i, x in enumerate(anon) if x]
        s = sm.get(rng, {})
        name = l.split()[5] if len(l.split()) > 5 else "[anon]"
        if len(pats) == 1 and "-v" not in sys.argv:
            print(f"@@map {rng} {l.split()[1]} {name.rsplit('/',1)[-1]} pages={n} resident={sum(present)} private={len(w)} "
                  f"private_in_first_{PREFIX}={sum(1 for i in w if i < PREFIX)} last_private={w[-1] if w else -1} "
                  f"Rss={s.get('Rss')} Private_Dirty={s.get('Private_Dirty')} Private_Clean={s.get('Private_Clean')} Shared_Clean={s.get('Shared_Clean')} AnonHugePages={s.get('AnonHugePages')}")
        tot["pages"] += n; tot["resident"] += sum(present); tot["private"] += len(w); tot["thp"] += s.get("AnonHugePages", 0)
        tot["rss"] += s.get("Rss", 0); tot["pdirty"] += s.get("Private_Dirty", 0); tot["pclean"] += s.get("Private_Clean", 0); tot["shared"] += s.get("Shared_Clean", 0)
print("@@total " + " ".join(f"{k}={v}" for k, v in tot.items()))
