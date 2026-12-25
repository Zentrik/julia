#!/usr/bin/env python3
"""Time selected runtime functions over N starts of julia with bpftrace uprobes (entry/return), and print the
mean time per start and the mean entry time relative to exec.
usage: uprobe_times.py JULIA_PREFIX N [julia args...]      (JULIA_PREFIX e.g. /opt/jl/wt/mb/usr)
Run it under the machine lock. Each probe hit costs about 1-2 us; nested functions include their callees."""
import os, re, subprocess, sys, tempfile, collections
prefix, N = sys.argv[1], int(sys.argv[2]); args = sys.argv[3:] or ["-e", "0"]
LI = os.path.realpath(f"{prefix}/lib/libjulia-internal.so"); LJ = os.path.realpath(f"{prefix}/lib/libjulia.so")
LC = os.path.realpath(f"{prefix}/lib/libjulia-codegen.so"); EXE = f"{prefix}/bin/julia"
LINK = f"/tmp/claude-0/s/846713419066/scratchpad/proto/initcosts/tools/jl_{os.getpid() % 100000}"
os.symlink(EXE, LINK); COMM = os.path.basename(LINK)
SETS = {
 "top": {LJ: ["jl_load_libjulia_internal"],
         LI: "jl_repl_entrypoint ijl_preload_sysimg ijl_init_ jl_load_sysimg jl_restore_system_image_from_stream_ jl_module_run_initializer true_main ijl_atexit_hook".split(),
         LC: ["jl_init_codegen_impl"]},
 "small": {LJ: [], LC: [],
         LI: "jl_check_cpu_target export_jl_sysimg_globals jl_init_box_caches jl_init_serializer jl_init_common_symbols jl_init_root_task jl_gc_init jl_image_read_ji jl_resolve_sysimg_location".split()},
 "fix": {LJ: ["jl_loader_probe_system_library"], LC: [],
         LI: "jl_check_cpu_target export_jl_sysimg_globals jl_init_box_caches jl_load_sysimg jl_init_serializer jl_init_common_symbols".split()},
 "all": {
 LJ: ["jl_load_libjulia_internal", "jl_load_repl"],
 LI: """jl_repl_entrypoint libsupport_init ijl_parse_opts jl_resolve_sysimg_location ijl_preload_sysimg get_image_buf jl_image_get_split_ji
        jl_image_read_ji ijl_init_ rec_backtrace jl_safepoint_init jl_init_uv jl_init_intrinsic_properties jl_init_stack_limits jl_init_rand jl_init_coverage
        jl_init_staticdata jl_init_runtime_ccall jl_init_tasks jl_init_engine jl_init_threading jl_init_threadinginfra
        jl_install_default_signal_handlers jl_gc_init jl_init_threadtls jl_adopt_image_constants jl_init_root_task jl_init_box_caches
        jl_check_cpu_target jl_load_sysimg jl_restore_system_image_from_stream_ jl_apply_binds export_jl_sysimg_globals
        jl_init_common_symbols jl_init_flisp jl_init_serializer jl_start_threads jl_start_gc_threads jl_module_run_initializer
        true_main ijl_atexit_hook""".split(),
 LC: ["jl_init_codegen_impl", "jl_teardown_codegen_impl"]},
}
FUNCS = SETS[os.environ.get("UPT_SET", "top")]
have = {}
for lib, fs in FUNCS.items():
    syms = set(l.split()[-1] for l in subprocess.run(["nm", lib], capture_output=True, text=True).stdout.splitlines() if len(l.split()) == 3 and l.split()[1] in "tT")
    have[lib] = [f for f in fs if f in syms]
    miss = [f for f in fs if f not in syms]
    if miss: print("not found (inlined?):", os.path.basename(lib), miss, file=sys.stderr)
NAMES = ["~process (exec .. exit of the main thread)"]
bt = ['rawtracepoint:sched_process_exec /comm == "%s"/ { @t0[pid] = nsecs; }' % COMM,
      'rawtracepoint:sched_process_exit /@t0[pid] && pid == tid/ { @sum[0] = sum(nsecs - @t0[pid]); @cnt[0] = count(); @ent[0] = sum(0); }']
for lib, fs in have.items():
    for f in fs:
        i = len(NAMES); NAMES.append(f)
        bt.append(f'uprobe:{lib}:{f} {{ @s[tid, {i}] = nsecs; @ent[{i}] = sum(nsecs - @t0[pid]); }}')
        bt.append(f'uretprobe:{lib}:{f} /@s[tid, {i}]/ {{ @sum[{i}] = sum(nsecs - @s[tid, {i}]); @cnt[{i}] = count(); delete(@s[tid, {i}]); }}')
bt.append('BEGIN { printf("READY\\n"); }')
bt.append('END { clear(@s); clear(@t0); }')
with tempfile.NamedTemporaryFile("w", suffix=".bt", delete=False, dir="/tmp/claude-0/s/846713419066/scratchpad/proto/initcosts/tmp") as tf: tf.write("\n".join(bt) + "\n")
env = dict(os.environ, JULIA_DEPOT_PATH="/opt/jl/pc/base/none:/opt/jl/depot:", JULIA_OBJCACHE="0")
import shlex
with tempfile.NamedTemporaryFile("w", suffix=".sh", delete=False, dir="/tmp/claude-0/s/846713419066/scratchpad/proto/initcosts/tmp") as sf:
    sf.write(f"#!/bin/sh\nfor i in $(seq {N}); do {LINK} --startup-file=no " + " ".join(shlex.quote(a) for a in args) + " >/dev/null; done\n")
os.chmod(sf.name, 0o755)
# no -c: with -c bpftrace limits uprobes to the direct child process
import signal, time
bp = subprocess.Popen(["bpftrace", "-q", tf.name], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, env=env)
line = bp.stdout.readline()
assert line.strip() == "READY", line
subprocess.run(["/bin/sh", sf.name], env=env, check=True)
time.sleep(0.3)
bp.send_signal(signal.SIGINT)
out, errtxt = bp.communicate()
class P: pass
p = P(); p.stdout = out; p.stderr = errtxt
os.unlink(sf.name); os.unlink(tf.name); os.unlink(LINK)
err = [l for l in p.stderr.splitlines() if l.strip() and "detach probe" not in l and "uprobe_events" not in l and "RLIMIT_MEMLOCK" not in l]
if err: print("\n".join(err[-40:]), file=sys.stderr)
if os.environ.get("UPT_RAW"): print(p.stdout[:6000]); print(p.stderr[:3000])
S, C, E = {}, {}, {}
for l in p.stdout.splitlines():
    m = re.match(r"@(sum|cnt|ent)\[(\d+)\]: (\d+)", l)
    if m: {"sum": S, "cnt": C, "ent": E}[m[1]][NAMES[int(m[2])]] = int(m[3])
rows = sorted(S, key=lambda k: E.get(k, 0) / max(1, C.get(k, 1)))
print(f"{'function':44s} {'calls/start':>11s} {'us/start':>10s} {'entered at us':>14s}")
for k in rows:
    print(f"{k:44s} {C[k] / N:11.2f} {S[k] / N / 1e3:10.1f} {E.get(k, 0) / max(1, C[k]) / 1e3:14.1f}")
