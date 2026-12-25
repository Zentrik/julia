import sys
for fn in sys.argv[1:]:
    hit = miss = 0; cms = 0.0; lk = 0.0
    try:
        for l in open(fn):
            p = l.strip().split(',')
            if len(p) < 5 or p[0] != 'lookup': continue
            lk += float(p[2])
            if p[3] == 'hit': hit += 1
            elif p[3] == 'miss': miss += 1; cms += float(p[4])
    except FileNotFoundError:
        pass
    print(f"{fn}: hits={hit} misses={miss} compile_ms_on_miss={cms:.1f} lookup_ms={lk:.1f}")
