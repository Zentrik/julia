#!/usr/bin/env python3
"""Run benchmarks of the latency suite with bench.py's own runner functions, in ONE hold of the machine lock.

usage: /opt/jl/bin/excl python3 hx.py VARIANTS.json OUT.jsonl --variants a,b --filter REGEX --reps N [--budget SECONDS]

Same runs, same environment and same row format as `bench.py run` (report.py reads OUT.jsonl), and the same
interleaving: each round runs every selected benchmark once per variant, and the variant that goes first alternates.
bench.py takes the machine lock for each run, which with a dozen waiters costs minutes per run; this is started
under /opt/jl/bin/excl and holds it for the batch. No new round is started after --budget seconds.
(The same approach as proto/macrointerp/hx.py.)
"""
import argparse, json, os, re, shutil, sys, tempfile, time

sys.path.insert(0, "/home/user/julia/contrib/jlprof/latency")
import bench, suite  # bench.py only defines functions on import

ap = argparse.ArgumentParser(); ap.add_argument("variants_json"); ap.add_argument("out")
ap.add_argument("--variants", required=True); ap.add_argument("--filter", required=True)
ap.add_argument("--reps", type=int, required=True); ap.add_argument("--budget", type=float, default=600.0)
ap.add_argument("--tag", default="")
A = ap.parse_args()
T0 = time.monotonic()
allv = json.load(open(A.variants_json)); V = [bench.Variant(n, allv[n]) for n in A.variants.split(",")]
B = [b for b in suite.suite() if re.search(A.filter, b["name"])]
for v in V: os.makedirs(f"{v.pc}/tmp", exist_ok=True); os.makedirs(f"{v.pc}/logs", exist_ok=True)
for b in B:
    assert b.get("env", "none") == "none" or b["kind"] == "precompile", "priming of package environments is not handled here"
out = open(A.out, "a"); primed = set(); done = 0
for rnd in range(A.reps):
    if time.monotonic() - T0 > A.budget: break
    for bi, b in enumerate(B):
        k = (rnd + bi) % len(V)
        for v in V[k:] + V[:k]:
            tmp = tempfile.mkdtemp(prefix="run_", dir=f"{v.pc}/tmp"); log = f"{v.pc}/logs/{b['name']}.log"
            run = bench.RUNNERS[b["kind"]]
            if b.get("objcache", "warm") == "warm" and b["kind"] in ("phased", "cmd", "repl") and (v.name, b["name"]) not in primed:
                run(v, b, log, tmp); primed.add((v.name, b["name"]))  # fills the object cache; not recorded
            bench.wait_quiet(0.35)
            c0 = bench.contention()
            r = run(v, b, log, tmp)
            c1 = bench.contention(); r.update(psi_cpu_us=c1[0] - c0[0], steal=c1[1] - c0[1])
            r.update(bench=b["name"], cat=b["cat"], variant=v.name, rep=rnd, tag=A.tag, time=time.strftime("%FT%T"),
                     load1=float(open("/proc/loadavg").read().split()[0]))
            out.write(json.dumps(r) + "\n"); out.flush(); shutil.rmtree(tmp, ignore_errors=True)
            extra = ""
            if "sections" in r: extra = " start=%.3f " % r["startup"] + " ".join(f"{k}={x['wall']:.3f}(c{x['compile']:.2f})" for k, x in r["sections"].items()) + " exit=%.3f" % r["exit"]
            if "n_images" in r: extra = f" images={r['n_images']} {r.get('reported')}" + (f" ERRORS={r['errors']}" if r.get("errors") else "")
            if "steps" in r and r["steps"]: extra = " " + " ".join(f"{k}={x:.3f}" for k, x in r["steps"].items() if isinstance(x, (int, float)))
            print(f"{b['name']:36s} {v.name:10s} #{rnd} rc={r['rc']} wall={r['wall']:8.3f} cpu={r['user'] + r['sys']:8.3f} rss={r['maxrss_kb'] / 1024:6.0f}MB flt={r.get('minflt', 0)}{extra}", flush=True)
    done += 1
print(f"rounds done: {done} of {A.reps}; batch took {time.monotonic() - T0:.0f} s", flush=True)
