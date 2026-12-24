#!/usr/bin/env python3
"""Export one run from the DuckDB database as a Perfetto trace (open at https://ui.perfetto.dev).
usage: to_perfetto.py db.duckdb RUN out.pftrace
Contents: per-CPU scheduling + thread states with wakers, on-CPU samples (flamegraph per thread),
compiler-phase slices per thread, blocked-in slices, and RSS / page-fault / disk counters per process."""
import gzip, sys, duckdb
from perfetto.protos.perfetto.trace.perfetto_trace_pb2 import Trace, TracePacket, TrackEvent
sys.path.insert(0, __file__.rsplit("/", 1)[0] if "/" in __file__ else ".")
from phases import phase

def main(dbf, run, out):
    db = duckdb.connect(dbf, read_only=True)
    q = lambda s: db.execute(s, [run]).fetchall()
    T = Trace(); B0 = 1_000_000_000
    ts = lambda t: B0 + max(0, int(t))
    def pkt(t=None, seq=1):
        p = T.packet.add(); p.trusted_packet_sequence_id = seq
        if t is not None: p.timestamp = ts(t); p.timestamp_clock_id = 6  # boottime
        return p
    p = pkt(); p.clock_snapshot.primary_trace_clock = 6
    for c in (1, 3, 6): k = p.clock_snapshot.clocks.add(); k.clock_id = c; k.timestamp = B0
    end = q("SELECT wall_s*1e9 FROM runs WHERE run=?")[0][0]
    # --- processes / threads
    parent = {r[0]: r[1] for r in q("SELECT pid, any_value(a) FROM lifecycle WHERE run=? AND kind='fork' AND pid<>a GROUP BY pid")}
    cmds = {}
    for pid, cmd in q("SELECT pid, cmd FROM procs WHERE run=? ORDER BY ts"): cmds[pid] = cmd
    names = {(r[0], r[1]): r[2] for r in q("SELECT pid, tid, arg_max(comm, ts) FROM (SELECT pid,tid,comm,ts FROM switches WHERE run=$1 UNION ALL SELECT pid,tid,comm,ts FROM samples WHERE run=$1) GROUP BY pid, tid")}
    p = pkt(0); tree = p.process_tree
    for pid in sorted({a for a, _ in names}):
        x = tree.processes.add(); x.pid = pid; x.ppid = parent.get(pid, 0)
        x.cmdline.append(shorten(cmds.get(pid, names.get((pid, pid), "?"))))
    phases_by_tid = {}
    for pid, tid in names:
        x = tree.threads.add(); x.tid = tid; x.tgid = pid; x.name = names[pid, tid]
    # --- scheduling: rebuild on-cpu intervals from switch-in events (which carry the off-cpu duration)
    sw = {}
    for r in q("SELECT tid, ts, cpu, off_ns, runq_ns, state, waker FROM switches WHERE run=? ORDER BY tid, ts"): sw.setdefault(r[0], []).append(r[1:])
    exits = dict(q("SELECT tid, max(ts) FROM lifecycle WHERE run=? AND kind='exit' GROUP BY tid"))
    percpu, comm = {}, {t: n for (_, t), n in names.items()}
    for tid, L in sw.items():
        for i, (t, cpu, off, rq, st, wk) in enumerate(L):
            if i + 1 < len(L): t2 = L[i + 1][0] - L[i + 1][2]; st2 = L[i + 1][4]
            else: t2 = exits.get(tid, end); st2 = 16 if tid in exits else 1
            if t2 > t: percpu.setdefault(cpu, []).append((t, t2, tid, st2))
            if rq > 0 and rq < off: percpu.setdefault(cpu, []).append((t - rq, None, tid, wk))
    for cpu, L in percpu.items():
        sl = sorted((x for x in L if x[1] is not None)); ev = []
        for i, (a, b, tid, st) in enumerate(sl):
            if i + 1 < len(sl): b = min(b, sl[i + 1][0])
            prev = sl[i - 1] if i and sl[i - 1][1] >= a else None
            if not prev: ev.append((a, 0, 0, tid))
            nxt = sl[i + 1][2] if i + 1 < len(sl) and sl[i + 1][0] <= b else 0
            ev.append((b, tid, st, nxt))
        ev += [(a, None, tid, wk) for a, b, tid, wk in L if b is None]
        ev.sort(key=lambda e: (e[0], e[1] is not None))
        for i in range(0, len(ev), 2000):
            p = pkt(); p.ftrace_events.cpu = cpu
            for t, prev, st, nxt in ev[i:i + 2000]:
                e = p.ftrace_events.event.add(); e.timestamp = ts(t)
                if prev is None:
                    e.pid = int(nxt or 0); w = e.sched_waking; w.pid = st; w.comm = comm.get(st, "?"); w.prio = 120; w.success = 1; w.target_cpu = cpu
                else:
                    e.pid = prev; s = e.sched_switch; s.prev_pid = prev; s.prev_comm = comm.get(prev, "swapper"); s.prev_prio = 120; s.prev_state = int(st) & 0x7f
                    s.next_pid = nxt; s.next_comm = comm.get(nxt, "swapper"); s.next_prio = 120
    # --- on-cpu samples with interned callstacks
    hz = q("SELECT hz FROM runs WHERE run=?")[0][0]; SEQ = 7
    p = pkt(seq=SEQ); p.sequence_flags = 1; p.first_packet_on_sequence = True; p.previous_packet_dropped = 1
    p.trace_packet_defaults.timestamp_clock_id = 6; tb = p.trace_packet_defaults.perf_sample_defaults.timebase; tb.frequency = hz; tb.counter = 1
    stacks = {i: (f, d) for i, f, d in q("SELECT stack_id, funcs, dsos FROM stacks WHERE run=?")}
    fn, mp, fr, cs = {}, {}, {}, {}
    def intern(p, sid):
        if sid in cs: return cs[sid]
        D = p.interned_data; ids = []
        for f, d in zip(*stacks[sid]):
            if d not in mp: mp[d] = len(mp) + 1; x = D.mapping_paths.add(); x.iid = mp[d]; x.str = d.encode(); m = D.mappings.add(); m.iid = mp[d]; m.path_string_ids.append(mp[d])
            if f not in fn: fn[f] = len(fn) + 1; x = D.function_names.add(); x.iid = fn[f]; x.str = f.encode()
            if (f, d) not in fr: fr[f, d] = len(fr) + 1; x = D.frames.add(); x.iid = fr[f, d]; x.function_name_id = fn[f]; x.mapping_id = mp[d]; x.rel_pc = fr[f, d]
            ids.append(fr[f, d])
        cs[sid] = len(cs) + 1; c = D.callstacks.add(); c.iid = cs[sid]; c.frame_ids.extend(reversed(ids)); return cs[sid]
    samples = q("SELECT ts, pid, tid, cpu, stack_id FROM samples WHERE run=? AND kind='cpu' ORDER BY ts")
    for t, pid, tid, cpu, sid in samples:
        p = pkt(t, SEQ); p.sequence_flags = 2
        c = intern(p, sid); s = p.perf_sample; s.cpu = cpu; s.pid = pid; s.tid = tid; s.callstack_iid = c; s.cpu_mode = 2
    # --- phase + blocked slices as track events
    uu = [1000]
    def track(pid, tid, name, counter=False, unit=None, parent=None):
        uu[0] += 1; p = pkt(); d = p.track_descriptor; d.uuid = uu[0]; d.name = name
        if parent: d.parent_uuid = parent
        elif tid is not None: d.thread.pid = pid; d.thread.tid = tid
        else: d.process.pid = pid
        if counter: d.counter.unit = unit
        return uu[0]
    def slice_(tr, a, b, name, args=()):
        for t, ty in ((a, TrackEvent.TYPE_SLICE_BEGIN), (b, TrackEvent.TYPE_SLICE_END)):
            p = pkt(t); p.track_event.type = ty; p.track_event.track_uuid = tr
            if ty == TrackEvent.TYPE_SLICE_BEGIN:
                p.track_event.name = name
                for k, v in args: a_ = p.track_event.debug_annotations.add(); a_.name = k; a_.string_value = v
    ph = {i: phase(f) for i, (f, _) in stacks.items()}; period = 1e9 / hz; last = {}; tt = {}; free_at = {}
    def ttrack(pid, tid):
        if tid not in tt: tt[tid] = track(pid, tid, comm.get(tid, ""))
        return tt[tid]
    offs = q("SELECT ts, pid, tid, off_ns, stack_id, waker FROM offcpu WHERE run=? AND off_ns > 200000 ORDER BY ts")
    items = sorted([(t, 0, pid, tid, sid, 0, 0) for t, pid, tid, _, sid in samples] + [(t, 1, pid, tid, sid, o, w) for t, pid, tid, o, sid, w in offs])
    def flush(tid):
        c = last.pop(tid, None)
        if c: slice_(ttrack(c[0], tid), c[1], c[2], c[3])
    for t, k, pid, tid, sid, off, wk in items:
        c = last.get(tid)
        if k == 0:
            if c and c[3] == ph[sid] and t - c[2] < 3 * period: c[2] = t + period / 2; continue
            st = max(t - period / 2, free_at.get(tid, 0))
            if c: st = c[2] = min(c[2], t)
            flush(tid); last[tid] = [pid, st, max(t + period / 2, st), ph[sid]]
        else:
            if c: c[2] = max(c[1], t)
            flush(tid); f = stacks[sid][0]
            slice_(ttrack(pid, tid), t, t + off, "blocked: " + why(f), [("phase", ph[sid]), ("woken by", f"{comm.get(wk, '?')} [{wk}]"), ("stack", " < ".join(f[:40]))])
            free_at[tid] = t + off
    for tid in list(last): flush(tid)
    # --- counters
    ct = {}; pt = {}
    def counter(pid, name, unit, t, v):
        if (pid, name) not in ct:
            if pid not in pt: pt[pid] = track(pid, None, shorten(cmds.get(pid, str(pid)))[:60])
            ct[pid, name] = track(pid, None, name, True, unit, pt[pid])
        p = pkt(t); p.track_event.type = TrackEvent.TYPE_COUNTER; p.track_event.track_uuid = ct[pid, name]; p.track_event.counter_value = int(v)
    for t, pid, a, f, th, r, w in q("SELECT ts, pid, rss_anon_kb, rss_file_kb, threads, read_bytes, write_bytes FROM metrics WHERE run=? ORDER BY ts"):
        counter(pid, "RSS anon", 3, t, a * 1024); counter(pid, "RSS file", 3, t, f * 1024); counter(pid, "disk write", 3, t, w); counter(pid, "disk read", 3, t, r)
    for t, pid, n in q("SELECT (ts//20000000)*20000000 b, pid, count(*)*any_value(fault_period) FROM samples JOIN runs USING(run) WHERE run=? AND kind='fault' GROUP BY 1,2 ORDER BY 1"):
        counter(pid, "page faults / 20ms", 2, t, n)
    data = T.SerializeToString()
    (gzip.open(out, "wb", 6) if out.endswith(".gz") else open(out, "wb")).write(data)
    print(f"{out}: {len(T.packet)} packets, {len(data) / 1e6:.1f} MB")

def shorten(c):
    import re
    if "--output-o" in c or "--output-ji" in c:
        m = re.search(r"compiled/v[\d.]+/([^/ ]+)/", c); return "precompile " + (m[1] if m else "") + " | " + c[:400]
    return c[:400]
SKIP = ("__schedule", "schedule", "futex", "do_futex", "__x64", "do_syscall", "entry_SYSCALL", "__futex", "preempt_schedule", "asm_", "exc_", "handle_mm", "__handle_mm", "do_fault", "__do_fault")
def why(f):
    kernel_io = next((x for x in f[:12] if x.startswith(("folio_wait", "filemap_", "ep_poll", "pipe_read", "do_wait", "hrtimer_nanosleep", "do_sigtimedwait", "io_"))), None)
    user = next((x for x in f if x.startswith(("jl_", "ijl_", "uv__", "llvm::", "gc_")) or "Mutex" in x), "")
    return f"{kernel_io or 'futex'} ({user})" if user else (kernel_io or "futex")
if __name__ == "__main__": main(*sys.argv[1:4])
