#!/usr/bin/env python3
# Simulate installing each direct package of an environment on its own, from the per-image costs of one corpus run.
# usage: separate_installs.py images.csv ENVDIR [PACKAGE...]    (images.csv: one row per image, from a profiled run)
# Fluid model: cores are shared
# evenly among ready work; an image runs a serial part, then a codegen part that can use up to 8 threads, then a serial tail.
import csv,tomllib,collections,statistics as st,re,sys
I={}
for r in csv.DictReader(open(sys.argv[1])):
    f=lambda k:float(r[k] or 0); cg=f('image: codegen')
    I[r['pkg']]=dict(cg=cg,ser=max(0.0,f('cpu')-cg),cpu=f('cpu'),jll=r['jll']=='True',st={k:f(k) for k in ('JIT','image: codegen','inference','load deps','image: serialize','startup/exit','lowering+macros')})
M=tomllib.load(open(sys.argv[2]+'/Manifest.toml','rb'))['deps']; P=tomllib.load(open(sys.argv[2]+'/Project.toml','rb'))['deps']
D={}; W={}
for n,e in M.items():
    e=e[0]; d=e.get('deps',[]); D[n]=list(d) if isinstance(d,list) else list(d); W[n]=(e.get('weakdeps',{}),e.get('extensions',{}))
def closure(p):
    s=set(); q=[p]
    while q:
        x=q.pop()
        if x in s: continue
        s.add(x); q+=D.get(x,[])
    return s
imgs=set(I); extname={k:k for k in imgs}
def ext_images(s):
    out={}
    for n in s:
        for x,trig in W.get(n,({},{}))[1].items():
            trig=[trig] if isinstance(trig,str) else trig
            if all(t in s for t in trig):
                k=next((k for k in (x,f"{n}/{x}",f"{n} → {x}") if k in I),None)
                if k: out[k]=[n]+trig
    return out
def sim(jobs,dep,C,TH=8):
    left={j:sum(1 for d in dep[j] if d in jobs) for j in jobs}; rev=collections.defaultdict(list)
    for j in jobs:
        for d in dep[j]:
            if d in jobs: rev[d].append(j)
    act={j:[I[j]['ser'],I[j]['cg']] for j in jobs if left[j]==0}; t=0; use=0
    while act:
        cap={j:(1 if v[0]>1e-9 else TH) for j,v in act.items()}; rate={}; free=C; todo=sorted(act,key=lambda j:cap[j])
        for i,j in enumerate(todo): rate[j]=min(cap[j],free/(len(todo)-i)); free-=rate[j]
        dt=min(((v[0] if v[0]>1e-9 else v[1])/rate[j] if (v[0]>1e-9 or v[1]>1e-9) else 0) for j,v in act.items()); t+=dt; use+=dt*sum(rate.values())
        for j in list(act):
            v=act[j]; k=0 if v[0]>1e-9 else 1; v[k]-=rate[j]*dt
            if v[0]<=1e-9 and v[1]<=1e-9:
                del act[j]
                for r in rev[j]:
                    left[r]-=1
                    if left[r]==0: act[r]=[I[r]['ser'],I[r]['cg']]
    return t,use/(t*C) if t else 0
def install(p):
    s=closure(p); e=ext_images(s); jobs={x for x in s if x in I}|set(e); dep={j:(e[j] if j in e else D[j]) for j in jobs}; return jobs,dep
R={}; w=collections.Counter(); stage=collections.Counter()
for p in P:
    if p not in M: continue
    j,d=install(p); 
    if not j: continue
    R[p]=(sum(I[x]['cpu'] for x in j),{C:sim(j,d,C) for C in (4,8,16)},len(j),sim(j,d,1000)[0])
    for x in j: w[x]+=I[x]['cpu']; [stage.update({k:v}) for k,v in I[x]['st'].items()]
if len(sys.argv)>3:
    for p in sys.argv[3:]: print(p,{k:(round(v[0],1)) for k,v in R[p][1].items()},'cpu',round(R[p][0],1),'images',R[p][2]); 
q=lambda a,x:sorted(a)[int(x*(len(a)-1))]
print(len(R),"installs; median images",st.median(r[2] for r in R.values()))
for C in (4,8,16): a=[r[1][C][0] for r in R.values()]; u=sum(r[0] for r in R.values())/sum(r[1][C][0]*C for r in R.values()); print(f"{C:2d} cores: wall median {q(a,.5):.1f}s p75 {q(a,.75):.1f}s p90 {q(a,.9):.1f}s max {max(a):.0f}s; cores used {100*u:.0f}%")
print("critical path (unlimited cores): median %.1fs p90 %.1fs"%(q([r[3] for r in R.values()],.5),q([r[3] for r in R.values()],.9)))
T=sum(w.values()); print("share of CPU over all installs, by stage:",{k:f"{100*v/T:.0f}%" for k,v in stage.most_common()})
print("images that cost the most over all installs:"); 
for x,v in w.most_common(16): print(f"  {100*v/T:4.1f}%  {x} ({I[x]['cpu']:.1f}s, in {sum(1 for p in R if x in closure(p) )} installs)")
