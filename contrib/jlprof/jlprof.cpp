// SPDX-License-Identifier: MIT
// jlprof: run a command, profile it and all its descendants with eBPF, unwind user
// stacks with .eh_frame (frame pointers for JIT code), write TSVs to an output dir.
#include <bpf/bpf.h>
#include <bpf/libbpf.h>
#include <elfutils/libdw.h>
#include <gelf.h>
#include <linux/perf_event.h>
#include <sys/resource.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/wait.h>
#include <dirent.h>
#include <dwarf.h>
#include <fcntl.h>
#include <signal.h>
#include <unistd.h>
#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <atomic>
#include <unordered_map>
#include <vector>
#include "jlprof.h"
#include "jlprof.skel.h"
using u64 = unsigned long long; using i64 = long long; using u32 = unsigned;

// ---- unwinding ----------------------------------------------------------------------
// DWARF numbering: 3=rbx 6=rbp 7=rsp 12..15 16=ra
struct Rule { enum K : char { SAME, CFA_OFF, REG_OFF, UNDEF } k = SAME; char reg = 0; int off = 0; };
struct Row {
    bool ok = false;
    std::vector<Dwarf_Op> cfa;
    Rule r[17];
};
struct Dso {
    std::string path; int id;
    Elf *elf = nullptr; Dwarf_CFI *cfi = nullptr;
    std::vector<GElf_Phdr> ph;
    std::unordered_map<u64, Row> rows;
    u64 vaddr(u64 off) const {
        for (auto &p : ph) if (off >= p.p_offset && off < p.p_offset + p.p_filesz) return off - p.p_offset + p.p_vaddr;
        return off;
    }
    const Row &row(u64 va) {
        auto [it, fresh] = rows.try_emplace(va);
        Row &R = it->second;
        if (!fresh || !cfi) return R;
        Dwarf_Frame *f = nullptr;
        if (dwarf_cfi_addrframe(cfi, va, &f)) return R;
        Dwarf_Op *ops; size_t n;
        if (!dwarf_frame_cfa(f, &ops, &n) && n) {
            R.cfa.assign(ops, ops + n); R.ok = true;
            for (int i : {3, 6, 12, 13, 14, 15, 16}) {
                Dwarf_Op mem[3], *o; size_t m;
                if (dwarf_frame_register(f, i, mem, &o, &m)) { R.r[i].k = Rule::UNDEF; continue; }
                if (m == 0) R.r[i].k = o == mem ? Rule::UNDEF : Rule::SAME;
                // functions with a realigned stack: DW_CFA_expression(breg), after the CFA that libdw pushes
                else if (m == 2 && o[0].atom == DW_OP_call_frame_cfa && o[1].atom >= DW_OP_breg0 && o[1].atom <= DW_OP_breg16)
                    R.r[i] = {Rule::REG_OFF, (char)(o[1].atom - DW_OP_breg0), (int)(i64)o[1].number};
                else if (o[0].atom == DW_OP_call_frame_cfa) {
                    R.r[i].k = Rule::CFA_OFF;
                    if (m > 1 && o[1].atom == DW_OP_plus_uconst) R.r[i].off = (int)(i64)o[1].number;
                } else R.r[i].k = Rule::UNDEF;
            }
        }
        free(f);
        return R;
    }
};
struct Map { u64 lo, hi, off; Dso *dso; bool exec; };
struct Proc { std::vector<Map> maps; u64 last_scan = 0; };

static std::map<std::string, std::unique_ptr<Dso>> dsos;
static std::unordered_map<u32, Proc> procs;
static FILE *f_ev, *f_stk, *f_frm, *f_dso, *f_sim, *f_proc, *f_met;

static Dso *get_dso(const std::string &path, u32 pid, u64 lo, u64 hi) {
    auto &d = dsos[path];
    if (d) return d.get();
    d = std::make_unique<Dso>(); d->path = path; d->id = dsos.size();
    fprintf(f_dso, "%d\t%s\n", d->id, path.c_str());
    if (path[0] != '/') return d.get();
    char mf[128]; snprintf(mf, sizeof mf, "/proc/%u/map_files/%llx-%llx", pid, lo, hi);
    int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) fd = open(mf, O_RDONLY | O_CLOEXEC);
    if (fd < 0) return d.get();
    d->elf = elf_begin(fd, ELF_C_READ_MMAP, nullptr);
    if (d->elf && elf_kind(d->elf) == ELF_K_ELF) {
        size_t n; elf_getphdrnum(d->elf, &n);
        for (size_t i = 0; i < n; i++) { GElf_Phdr p; if (gelf_getphdr(d->elf, i, &p) && p.p_type == PT_LOAD) d->ph.push_back(p); }
        d->cfi = dwarf_getcfi_elf(d->elf);
    }
    return d.get();
}
static void scan(Proc &p, u32 pid, u64 now) {
    p.last_scan = now;
    char fn[64]; snprintf(fn, sizeof fn, "/proc/%u/maps", pid);
    FILE *f = fopen(fn, "r"); if (!f) return;
    std::vector<Map> m; char line[4352];
    while (fgets(line, sizeof line, f)) {
        u64 lo, hi, off; char perm[8]; int pos = 0;
        if (sscanf(line, "%llx-%llx %7s %llx %*s %*s %n", &lo, &hi, perm, &off, &pos) < 4) continue;
        if (perm[2] != 'x') continue;
        std::string path = line + pos; while (!path.empty() && path.back() == '\n') path.pop_back();
        bool file = !path.empty() && path[0] == '/' && path.rfind("/memfd", 0) && path.rfind("/dev/", 0);
        m.push_back({lo, hi, off, file ? get_dso(path, pid, lo, hi) : path == "[vdso]" ? get_dso(path, pid, lo, hi) : nullptr, true});
    }
    fclose(f);
    if (!m.empty()) p.maps = std::move(m);
}
static const Map *find(Proc &p, u32 pid, u64 pc, u64 now) {
    for (int pass = 0; pass < 2; pass++) {
        auto it = std::upper_bound(p.maps.begin(), p.maps.end(), pc, [](u64 a, const Map &m) { return a < m.hi; });
        if (it != p.maps.end() && pc >= it->lo) return &*it;
        if (pass || (p.last_scan && now - p.last_scan < 2000000)) return nullptr;
        scan(p, pid, now);
    }
    return nullptr;
}
struct Regs { u64 r[17]; };
struct Mem {
    const stack_event *e;
    bool rd(u64 a, u64 &v) const {
        if (a < e->sp || a - e->sp + 8 > e->stack_len || a - e->sp > e->stack_len) return false;
        memcpy(&v, e->stack + (a - e->sp), 8); return true;
    }
};
static bool eval(const std::vector<Dwarf_Op> &ops, const Regs &g, const Mem &m, u64 &out) {
    u64 s[16]; int n = 0;
    for (auto &o : ops) {
        if (n > 14) return false;
        int a = o.atom;
        if (a >= DW_OP_breg0 && a <= DW_OP_breg16) s[n++] = g.r[a - DW_OP_breg0] + o.number;
        else if (a == DW_OP_bregx) { if (o.number > 16) return false; s[n++] = g.r[o.number] + o.number2; }
        else if (a >= DW_OP_lit0 && a <= DW_OP_lit31) s[n++] = a - DW_OP_lit0;
        else if (a == DW_OP_plus_uconst && n) s[n - 1] += o.number;
        else if (a == DW_OP_deref && n) { if (!m.rd(s[n - 1], s[n - 1])) return false; }
        else if (a == DW_OP_const1u || a == DW_OP_const1s || a == DW_OP_const2u || a == DW_OP_const2s) s[n++] = o.number;
        else if (n >= 2) {
            u64 b = s[--n], &t = s[n - 1];
            if (a == DW_OP_plus) t += b; else if (a == DW_OP_minus) t -= b; else if (a == DW_OP_and) t &= b;
            else if (a == DW_OP_shl) t <<= b; else if (a == DW_OP_ge) t = (i64)t >= (i64)b; else if (a == DW_OP_mul) t *= b;
            else return false;
        } else return false;
    }
    if (!n) return false;
    out = s[n - 1];
    return true;
}
// frame key: dso id << 44 | vaddr;  dso 0 = kernel (interned separately), JIT = id 0xfffff
static std::unordered_map<u64, int> frame_ids; static std::unordered_map<std::string, int> stack_ids;
static int intern_frame(u32 dso, u64 va) {
    u64 k = ((u64)dso << 48) | (va & 0xffffffffffffULL);
    auto [it, fresh] = frame_ids.try_emplace(k, frame_ids.size());
    if (fresh) fprintf(f_frm, "%d\t%u\t%llx\n", it->second, dso, va);
    return it->second;
}
static u64 n_stacks, n_trunc, n_complete, n_nomap;
enum End { COMPLETE, TRUNC, NOMAP, BADCFI };
static int do_stack(const stack_event *e, End &end) {
    std::vector<int> fr;
    for (u32 i = 0; i < e->nk && i < MAX_KSTACK; i++) fr.push_back(intern_frame(0, e->kstack[i]));
    Proc &p = procs[e->h.pid];
    Regs g{}; g.r[3] = e->bx; g.r[6] = e->bp; g.r[7] = e->sp; g.r[12] = e->r12; g.r[13] = e->r13; g.r[14] = e->r14; g.r[15] = e->r15; g.r[16] = e->ip;
    Mem m{e}; end = COMPLETE;
    for (int d = 0; d < 4000 && g.r[16]; d++) {
        u64 pc = g.r[16]; u64 lk = d ? pc - 1 : pc;
        const Map *mp = find(p, e->h.pid, lk, e->h.ts);
        if (!mp) { if (d == 0) fr.push_back(intern_frame(0xfffe, 0)); end = NOMAP; break; }
        bool fp = true; Regs n = g;
        if (mp->dso) {
            u64 va = mp->dso->vaddr(lk - mp->lo + mp->off);
            fr.push_back(intern_frame(mp->dso->id, va));
            const Row &R = mp->dso->row(va);
            if (R.ok) {
                u64 cfa; fp = false;
                if (!eval(R.cfa, g, m, cfa)) { end = TRUNC; break; }
                if (R.r[16].k != Rule::CFA_OFF) break;  // ra undefined: outermost frame
                bool bad = false;
                for (int i : {3, 6, 12, 13, 14, 15, 16})
                    if (R.r[i].k == Rule::REG_OFF) m.rd(g.r[(int)R.r[i].reg] + R.r[i].off, n.r[i]);
                    else if (R.r[i].k == Rule::CFA_OFF && !m.rd(cfa + R.r[i].off, n.r[i]) && i == 16) bad = true;
                if (bad) { end = TRUNC; break; }
                n.r[7] = cfa;
            }
        } else fr.push_back(intern_frame(0xffff, 0));
        if (fp) {
            u64 bp = g.r[6];
            if (bp < g.r[7] || !m.rd(bp, n.r[6]) || !m.rd(bp + 8, n.r[16])) { end = bp >= g.r[7] && bp ? TRUNC : BADCFI; break; }
            n.r[7] = bp + 16;
        }
        if (n.r[7] <= g.r[7] && d) { end = BADCFI; break; }
        g = n;
    }
    n_stacks++; if (end == COMPLETE) n_complete++; else if (end == TRUNC) n_trunc++; else if (end == NOMAP) n_nomap++;
    // leaf first; the JIT pseudo-frame is collapsed when adjacent
    std::string key; int prev = -1, jit = frame_ids.count(0xffffULL << 48) ? frame_ids[0xffffULL << 48] : -2;
    for (int x : fr) { if (x == prev && x == jit) continue; if (!key.empty()) key += ' '; key += std::to_string(x); prev = x; }
    auto [it, fresh] = stack_ids.try_emplace(key, stack_ids.size());
    if (fresh) fprintf(f_stk, "%d\t%s\n", it->second, key.c_str());
    return it->second;
}

// ---- process metadata / metrics --------------------------------------------------------
static std::atomic<bool> done{false};
static std::set<u32> named;
static std::string slurp(const std::string &p) {
    std::string s; int fd = open(p.c_str(), O_RDONLY | O_CLOEXEC); if (fd < 0) return s;
    char b[8192]; ssize_t n; while ((n = read(fd, b, sizeof b)) > 0) s.append(b, n); close(fd); return s;
}
static void name_proc(u32 pid, u64 ts) {
    auto c = slurp("/proc/" + std::to_string(pid) + "/cmdline"); if (c.empty()) return;
    for (char &x : c) if (x == 0 || x == '\n' || x == '\t') x = ' ';
    fprintf(f_proc, "%u\t%llu\t%s\n", pid, ts, c.c_str());
}
static u64 now_ns() { timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1000000000ULL + t.tv_nsec; }
static u64 field(const std::string &s, const char *k) { auto p = s.find(k); return p == std::string::npos ? 0 : strtoull(s.c_str() + p + strlen(k), 0, 10); }
static void metrics(int tracked_fd) {
    while (!done) {
        u32 k, *prev = nullptr, nx; u64 t = now_ns();
        while (!bpf_map_get_next_key(tracked_fd, prev, &nx)) {
            k = nx; prev = &k; std::string d = "/proc/" + std::to_string(k);
            auto s = slurp(d + "/status"); if (s.empty() || s.find("VmRSS") == std::string::npos) continue;
            auto io = slurp(d + "/io");
            fprintf(f_met, "%llu\t%u\t%llu\t%llu\t%llu\t%llu\t%llu\t%llu\t%llu\t%llu\n", t, k, field(s, "RssAnon:"), field(s, "RssFile:"), field(s, "RssShmem:"),
                field(s, "Threads:"), field(io, "rchar: "), field(io, "wchar: "), field(io, "read_bytes: "), field(io, "write_bytes: "));
        }
        usleep(25000);
    }
}
static int on_event(void *, void *data, size_t) {
    auto *h = (ev_hdr *)data;
    if (h->kind == EV_CPU || h->kind == EV_SWITCH_OUT || h->kind == EV_FAULT) {
        End end; int s = do_stack((stack_event *)data, end);
        fprintf(f_ev, "%u\t%llu\t%u\t%u\t%u\t%s\t%d\t%llu\t%d\t%u\n", h->kind, h->ts, h->pid, h->tid, h->cpu, h->comm, s, h->arg, end, ((stack_event *)data)->stack_len);
    } else {
        auto *e = (simple_event *)data;
        if (h->kind == EV_EXEC) { procs.erase(h->pid); name_proc(h->pid, h->ts); }
        if (h->kind == EV_FORK && h->pid == h->tid) procs.erase(h->pid);
        fprintf(f_sim, "%u\t%llu\t%u\t%u\t%u\t%s\t%llu\t%llu\t%llu\t%llu\n", h->kind, h->ts, h->pid, h->tid, h->cpu, h->comm, h->arg, e->b, e->c, e->d);
    }
    return 0;
}
int main(int argc, char **argv) {
    int hz = 499, faults = 32, c; std::string out;
    while ((c = getopt(argc, argv, "+F:p:o:")) != -1) { if (c == 'F') hz = atoi(optarg); else if (c == 'p') faults = atoi(optarg); else if (c == 'o') out = optarg; else return 2; }
    if (out.empty() || optind >= argc) { fprintf(stderr, "usage: jlprof [-F hz] [-p fault_period] -o outdir -- cmd...\n"); return 2; }
    mkdir(out.c_str(), 0755); elf_version(EV_CURRENT);
    auto op = [&](const char *n) { FILE *f = fopen((out + "/" + n).c_str(), "w"); if (!f) { perror(n); exit(1); } return f; };
    f_ev = op("events.tsv"); f_stk = op("stacks.tsv"); f_frm = op("frames.tsv"); f_dso = op("dsos.tsv"); f_sim = op("simple.tsv"); f_proc = op("procs.tsv"); f_met = op("metrics.tsv");
    { FILE *k = op("kallsyms"); auto s = slurp("/proc/kallsyms"); fwrite(s.data(), 1, s.size(), k); fclose(k); }
    auto *sk = jlprof_bpf__open(); if (!sk) return 1;
    sk->rodata->fault_period = faults;
    bpf_map__set_max_entries(sk->maps.scratch, 3 * libbpf_num_possible_cpus());
    if (jlprof_bpf__load(sk) || jlprof_bpf__attach(sk)) return 1;
    int ncpu = libbpf_num_possible_cpus(); std::vector<bpf_link *> links;
    for (int i = 0; i < ncpu; i++) {
        perf_event_attr a{}; a.size = sizeof a; a.type = PERF_TYPE_SOFTWARE; a.config = PERF_COUNT_SW_CPU_CLOCK; a.sample_period = 1000000000ULL / hz;
        int fd = syscall(SYS_perf_event_open, &a, -1, i, -1, PERF_FLAG_FD_CLOEXEC); if (fd < 0) { perror("perf_event_open"); return 1; }
        links.push_back(bpf_program__attach_perf_event(sk->progs.on_cpu, fd));
    }
    int pp[2]; if (pipe(pp)) return 1;
    pid_t pid = fork();
    if (!pid) { char b; close(pp[1]); if (read(pp[0], &b, 1) != 1) _exit(126); close(pp[0]); execvp(argv[optind], argv + optind); perror("exec"); _exit(127); }
    close(pp[0]); u32 key = pid; unsigned char one = 1; bpf_map__update_elem(sk->maps.tracked, &key, 4, &one, 1, 0);
    auto *rb = ring_buffer__new(bpf_map__fd(sk->maps.rb), on_event, nullptr, nullptr);
    std::thread mt(metrics, bpf_map__fd(sk->maps.tracked));
    signal(SIGINT, SIG_IGN); u64 t0 = now_ns(); if (write(pp[1], "x", 1) != 1) return 1;
    int st; rusage ru; while (true) { ring_buffer__consume(rb); usleep(5000); if (wait4(pid, &st, WNOHANG, &ru) == pid) break; }
    u64 t1 = now_ns(); ring_buffer__consume(rb); done = true; mt.join();
    FILE *fs = op("syscalls.tsv"); sys_key sk0, *pk = nullptr, nk; int sfd = bpf_map__fd(sk->maps.syscalls); sys_val v;
    while (!bpf_map_get_next_key(sfd, pk, &nk)) { sk0 = nk; pk = &sk0; if (!bpf_map_lookup_elem(sfd, &nk, &v)) fprintf(fs, "%u\t%u\t%llu\t%llu\t%llu\t%llu\n", nk.pid, nk.nr, v.count, v.ns, v.ret_sum, v.errors); }
    fclose(fs); u32 z = 0; u64 dr = 0; bpf_map__lookup_elem(sk->maps.drops, &z, 4, &dr, 8, 0);
    rusage self; getrusage(RUSAGE_SELF, &self); auto sec = [](timeval t) { return t.tv_sec + t.tv_usec / 1e6; };
    FILE *m = op("meta.json");
    fprintf(m, "{\"t0\":%llu,\"wall_s\":%.4f,\"user_s\":%.4f,\"sys_s\":%.4f,\"exit\":%d,\"hz\":%d,\"fault_period\":%d,\"drops\":%llu,\"stacks\":%llu,\"complete\":%llu,\"trunc\":%llu,\"nomap\":%llu,\"collector_cpu_s\":%.3f}\n",
        t0, (t1 - t0) / 1e9, sec(ru.ru_utime), sec(ru.ru_stime), WIFEXITED(st) ? WEXITSTATUS(st) : 128 + WTERMSIG(st), hz, faults, dr, n_stacks, n_complete, n_trunc, n_nomap, sec(self.ru_utime) + sec(self.ru_stime));
    fclose(m); for (FILE *f : {f_ev, f_stk, f_frm, f_dso, f_sim, f_proc, f_met}) fclose(f);
    for (auto *l : links) bpf_link__destroy(l);
    jlprof_bpf__destroy(sk);
    fputs(slurp(out + "/meta.json").c_str(), stderr);
    return WIFEXITED(st) ? WEXITSTATUS(st) : 1;
}
