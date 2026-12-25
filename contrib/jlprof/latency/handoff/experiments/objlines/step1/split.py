import sys, re, os, hashlib
src, outdir = sys.argv[1], sys.argv[2]
os.makedirs(outdir, exist_ok=True)
txt = open(src, errors='replace').read()
parts = txt.split('; *** IR Dump Before BeforeOptimizationMarkerPass on [module] ***\n')
seen = {}
for p in parts[1:]:
    m = re.match(r"; ModuleID = '(.*)'", p)
    name = m.group(1) if m else 'unknown'
    # cut at the first line that is not IR (program stderr) - keep everything; modules end before next dump
    k = seen.get(name, 0); seen[name] = k + 1
    fn = re.sub(r'[^A-Za-z0-9_.@-]', '_', name) + ('' if k == 0 else f'.{k}')
    open(os.path.join(outdir, fn + '.ll'), 'w').write(p)
print(len(parts) - 1, 'modules ->', outdir)
