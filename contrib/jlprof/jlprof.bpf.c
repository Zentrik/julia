// SPDX-License-Identifier: MIT
// Kernel side of jlprof. Captures *raw* user stacks (registers + stack bytes) so
// that userspace can unwind through code without frame pointers (libLLVM etc).
#include "vmlinux.h"
#include <bpf/bpf_helpers.h>
#include <bpf/bpf_tracing.h>
#include <bpf/bpf_core_read.h>
#include "jlprof.h"

char LICENSE[] SEC("license") = "GPL";

const volatile unsigned int fault_period = 32;
const volatile unsigned long long min_off_ns = 0;

struct { __uint(type, BPF_MAP_TYPE_RINGBUF); __uint(max_entries, 512 << 20); } rb SEC(".maps");
struct { __uint(type, BPF_MAP_TYPE_HASH); __uint(max_entries, 65536); __type(key, u32); __type(value, u8); } tracked SEC(".maps");
// One scratch buffer per (cpu, program kind): the sampling timer can interrupt the others.
struct { __uint(type, BPF_MAP_TYPE_ARRAY); __uint(max_entries, 3 * 256); __type(key, u32); __type(value, struct stack_event); } scratch SEC(".maps");
struct thr { u64 off_ts, wake_ts, sys_ts; u32 out_state, sys_nr, waker; };
struct { __uint(type, BPF_MAP_TYPE_HASH); __uint(max_entries, 65536); __type(key, u32); __type(value, struct thr); } threads SEC(".maps");
struct { __uint(type, BPF_MAP_TYPE_HASH); __uint(max_entries, 65536); __type(key, struct sys_key); __type(value, struct sys_val); } syscalls SEC(".maps");
struct { __uint(type, BPF_MAP_TYPE_HASH); __uint(max_entries, 16384); __type(key, u64); __type(value, u64); } inflight SEC(".maps");
struct { __uint(type, BPF_MAP_TYPE_PERCPU_ARRAY); __uint(max_entries, 1); __type(key, u32); __type(value, u32); } fault_ctr SEC(".maps");
struct { __uint(type, BPF_MAP_TYPE_ARRAY); __uint(max_entries, 1); __type(key, u32); __type(value, u64); } drops SEC(".maps");

static __always_inline bool is_tracked(u32 tgid) { return bpf_map_lookup_elem(&tracked, &tgid) != 0; }
static __always_inline void dropped(void) {
    u32 z = 0; u64 *d = bpf_map_lookup_elem(&drops, &z);
    if (d) __sync_fetch_and_add(d, 1);
}
static __always_inline struct thr *get_thr(u32 tid) {
    struct thr *t = bpf_map_lookup_elem(&threads, &tid);
    if (t) return t;
    struct thr n = {};
    bpf_map_update_elem(&threads, &tid, &n, BPF_NOEXIST);
    return bpf_map_lookup_elem(&threads, &tid);
}

static __always_inline void emit_stack(void *ctx, u32 kind, u32 slot, u64 arg)
{
    u32 key = (bpf_get_smp_processor_id() & 255) * 3 + slot;
    struct stack_event *e = bpf_map_lookup_elem(&scratch, &key);
    if (!e) return;
    struct task_struct *t = bpf_get_current_task_btf();
    e->h.kind = kind;
    e->h.ts = bpf_ktime_get_ns();
    e->h.pid = t->tgid; e->h.tid = t->pid;
    e->h.cpu = bpf_get_smp_processor_id();
    e->h.arg = arg;
    bpf_get_current_comm(e->h.comm, sizeof(e->h.comm));
    long k = bpf_get_stack(ctx, e->kstack, sizeof(e->kstack), 0);
    e->nk = k > 0 ? k / 8 : 0;
    struct pt_regs *r = (void *)bpf_task_pt_regs(t);
    e->ip = r->ip; e->sp = r->sp; e->bp = r->bp; e->bx = r->bx;
    e->r12 = r->r12; e->r13 = r->r13; e->r14 = r->r14; e->r15 = r->r15;
    u64 sp = r->sp;
    u32 len = 0;
    for (u32 i = 0; i < STACK_PAGES; i++) {
        u64 a = sp + i * 4096ULL;
        if (bpf_probe_read_user(&e->stack[(i & (STACK_PAGES - 1)) * 4096], 4096, (void *)a)) {
            u32 n = 4096 - (a & 4095);  // retry up to the page boundary
            if (n < 4096 && n > 0 && !bpf_probe_read_user(&e->stack[(i & (STACK_PAGES - 1)) * 4096], n, (void *)a))
                len += n;
            break;
        }
        len += 4096;
    }
    e->stack_len = len;
    if (len > STACK_PAGES * 4096) return;
    if (bpf_ringbuf_output(&rb, e, offsetof(struct stack_event, stack) + len, BPF_RB_NO_WAKEUP)) dropped();
}
// Never wake the collector per event (it polls): wakeups would preempt the profiled threads.
static __always_inline void emit_simple(struct task_struct *t, u32 kind, u32 pid, u32 tid, u64 a, u64 b, u64 c, u64 d)
{
    struct simple_event *e = bpf_ringbuf_reserve(&rb, sizeof(*e), 0);
    if (!e) { dropped(); return; }
    e->h.kind = kind; e->h.ts = bpf_ktime_get_ns(); e->h.pid = pid; e->h.tid = tid;
    e->h.cpu = bpf_get_smp_processor_id(); e->h.arg = a; e->b = b; e->c = c; e->d = d;
    bpf_probe_read_kernel_str(e->h.comm, sizeof(e->h.comm), t->comm);
    bpf_ringbuf_submit(e, BPF_RB_NO_WAKEUP);
}

SEC("perf_event") int on_cpu(struct bpf_perf_event_data *ctx)
{
    if (is_tracked(bpf_get_current_pid_tgid() >> 32)) emit_stack(ctx, EV_CPU, 0, 0);
    return 0;
}

SEC("tp_btf/sched_switch") int BPF_PROG(on_switch, bool preempt, struct task_struct *prev, struct task_struct *next, unsigned int state)
{
    u64 now = bpf_ktime_get_ns();
    if (prev->pid && is_tracked(prev->tgid)) {
        struct thr *t = get_thr(prev->pid);
        if (t) {
            t->off_ts = now;
            t->wake_ts = (preempt || !state) ? now : 0;  // still runnable
            t->out_state = preempt ? 0 : state; t->waker = 0;
            if (!preempt && state && !(state & 0xf0)) emit_stack(ctx, EV_SWITCH_OUT, 1, state);
        }
    }
    if (next->pid && is_tracked(next->tgid)) {
        struct thr *t = get_thr(next->pid);
        if (t && t->off_ts && now - t->off_ts >= min_off_ns)
            // arg: total time off cpu; b: part of it spent runnable, waiting for a cpu; c: state
            emit_simple(next, EV_SWITCH_IN, next->tgid, next->pid, now - t->off_ts,
                        t->wake_ts ? now - t->wake_ts : 0, t->out_state, t->waker);
        if (t) t->off_ts = 0;
    }
    return 0;
}
// sched_waking runs in the waker's context, so current is the thread that unblocked p.
SEC("tp_btf/sched_waking") int BPF_PROG(on_wakeup, struct task_struct *p)
{
    u32 tid = p->pid;
    struct thr *t = bpf_map_lookup_elem(&threads, &tid);
    if (t && t->off_ts && !t->wake_ts) { t->wake_ts = bpf_ktime_get_ns(); t->waker = (u32)bpf_get_current_pid_tgid(); }
    return 0;
}
SEC("tp_btf/sched_process_fork") int BPF_PROG(on_fork, struct task_struct *parent, struct task_struct *child)
{
    if (!is_tracked(parent->tgid)) return 0;
    u32 tgid = child->tgid; u8 one = 1;
    if (tgid != parent->tgid) bpf_map_update_elem(&tracked, &tgid, &one, BPF_ANY);
    emit_simple(child, EV_FORK, tgid, child->pid, parent->tgid, parent->pid, 0, 0);
    return 0;
}
SEC("tp_btf/sched_process_exec") int BPF_PROG(on_exec, struct task_struct *p)
{
    if (is_tracked(p->tgid)) emit_simple(p, EV_EXEC, p->tgid, p->pid, 0, 0, 0, 0);
    return 0;
}
SEC("tp_btf/sched_process_exit") int BPF_PROG(on_exit, struct task_struct *p)
{
    if (is_tracked(p->tgid)) emit_simple(p, EV_EXIT, p->tgid, p->pid, p->se.sum_exec_runtime, p->min_flt, p->maj_flt, p->signal->maxrss);
    return 0;
}
SEC("tp_btf/page_fault_user") int BPF_PROG(on_fault, unsigned long addr)
{
    if (!is_tracked(bpf_get_current_pid_tgid() >> 32)) return 0;
    u32 z = 0; u32 *c = bpf_map_lookup_elem(&fault_ctr, &z);
    if (c && ++*c % fault_period == 0) emit_stack(ctx, EV_FAULT, 2, addr);
    return 0;
}
SEC("tp_btf/sys_enter") int BPF_PROG(on_sys_enter, struct pt_regs *regs, long nr)
{
    u64 id = bpf_get_current_pid_tgid();
    if (!is_tracked(id >> 32)) return 0;
    struct thr *t = get_thr((u32)id);
    if (t) { t->sys_ts = bpf_ktime_get_ns(); t->sys_nr = nr; }
    return 0;
}
SEC("tp_btf/sys_exit") int BPF_PROG(on_sys_exit, struct pt_regs *regs, long ret)
{
    u64 id = bpf_get_current_pid_tgid();
    if (!is_tracked(id >> 32)) return 0;
    struct thr *t = get_thr((u32)id);
    if (!t || !t->sys_ts) return 0;
    u64 d = bpf_ktime_get_ns() - t->sys_ts; t->sys_ts = 0;
    struct sys_key k = { .pid = id >> 32, .nr = t->sys_nr };
    struct sys_val *v = bpf_map_lookup_elem(&syscalls, &k);
    if (!v) {
        struct sys_val n = {};
        bpf_map_update_elem(&syscalls, &k, &n, BPF_NOEXIST);
        v = bpf_map_lookup_elem(&syscalls, &k);
        if (!v) return 0;
    }
    __sync_fetch_and_add(&v->count, 1);
    __sync_fetch_and_add(&v->ns, d);
    if (ret > 0) __sync_fetch_and_add(&v->ret_sum, ret);
    if (ret < 0) __sync_fetch_and_add(&v->errors, 1);
    return 0;
}
// Block I/O is attributed to the whole machine (writeback has no useful owner).
SEC("tp_btf/block_rq_issue") int BPF_PROG(on_issue, struct request *rq)
{
    u64 k = (u64)rq, now = bpf_ktime_get_ns();
    bpf_map_update_elem(&inflight, &k, &now, BPF_ANY);
    return 0;
}
SEC("tp_btf/block_rq_complete") int BPF_PROG(on_complete, struct request *rq, int err, unsigned int nr_bytes)
{
    u64 k = (u64)rq; u64 *s = bpf_map_lookup_elem(&inflight, &k);
    if (!s) return 0;
    emit_simple(bpf_get_current_task_btf(), EV_BLOCK, 0, 0, bpf_ktime_get_ns() - *s, nr_bytes, rq->cmd_flags & 0xff, 0);
    bpf_map_delete_elem(&inflight, &k);
    return 0;
}
