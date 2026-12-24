// Shared between BPF and userspace.
#pragma once
#define STACK_PAGES 64  // power of two; 256 KiB of user stack per sample
#define MAX_KSTACK 64
enum { EV_CPU, EV_SWITCH_OUT, EV_SWITCH_IN, EV_FAULT, EV_FORK, EV_EXEC, EV_EXIT, EV_BLOCK };
struct ev_hdr { unsigned int kind, pid, tid, cpu; unsigned long long ts, arg; char comm[16]; };
struct stack_event {
    struct ev_hdr h;
    unsigned int nk, stack_len;
    unsigned long long ip, sp, bp, bx, r12, r13, r14, r15;
    unsigned long long kstack[MAX_KSTACK];
    unsigned char stack[STACK_PAGES * 4096];
};
struct simple_event { struct ev_hdr h; unsigned long long b, c, d; };
struct sys_key { unsigned int pid, nr; };
struct sys_val { unsigned long long count, ns, ret_sum, errors; };
