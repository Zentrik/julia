// Cost of first touch of anonymous memory, the way Julia's GC pool uses it:
// a 64 MiB MAP_NORESERVE block, 16 KiB pages handed out from the top down, each written front to back.
// usage: faultcost WHAT [N]     WHAT = touch | populate N(pages of 16K per batch) | huge | huge+populate N | nohuge
//   prints ns per 16 KiB page (first touch incl. writing one word per 4 KiB), minor faults, and the same for a full memset
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <time.h>
#include <errno.h>
#include <sys/mman.h>
#include <sys/resource.h>
#ifndef MADV_POPULATE_WRITE
#define MADV_POPULATE_WRITE 23
#endif
#define GCP (16u << 10)
#define NPG 4096
static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e9 + t.tv_nsec; }
static long minflt(void) { struct rusage r; getrusage(RUSAGE_SELF, &r); return r.ru_minflt; }
static double cpu_sys(void) { struct rusage r; getrusage(RUSAGE_SELF, &r); return r.ru_stime.tv_sec * 1e9 + r.ru_stime.tv_usec * 1e3; }
int main(int argc, char **argv)
{
    const char *what = argc > 1 ? argv[1] : "touch";
    int N = argc > 2 ? atoi(argv[2]) : 0;
    int fill = argc > 3 ? atoi(argv[3]) : 0;   // 1: memset the whole 16K page (an allocating mutator), 0: one word per 4K
    int reps = 4;
    double best = 1e18, tot = 0; long flt = 0; double sys = 0;
    for (int r = 0; r < reps; r++) {
        size_t sz = (size_t)GCP * NPG + GCP + (2u << 20);
        char *raw = mmap(0, sz, PROT_READ | PROT_WRITE, MAP_NORESERVE | MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        if (raw == MAP_FAILED) { perror("mmap"); return 1; }
        char *mem = (char*)(((uintptr_t)raw + GCP - 1) & ~(uintptr_t)(GCP - 1));
        int huge = strstr(what, "huge") && !strstr(what, "nohuge");
        if (huge) {
            mem = (char*)(((uintptr_t)raw + (2u << 20) - 1) & ~(uintptr_t)((2u << 20) - 1));   // 2 MiB aligned block
            if (madvise(mem, (size_t)GCP * NPG, MADV_HUGEPAGE)) perror("MADV_HUGEPAGE");
        }
        if (strstr(what, "nohuge") && madvise(mem, (size_t)GCP * NPG, MADV_NOHUGEPAGE)) perror("MADV_NOHUGEPAGE");
        long f0 = minflt(); double s0 = cpu_sys(); double t0 = now();
        volatile uint64_t sink = 0;
        for (int i = NPG - 1; i >= 0; i--) {     // top down, like pops from the clean stack
            char *pg = mem + (size_t)i * GCP;
            if (N > 0 && strstr(what, "populate") && ((i + 1) % N) == 0) {
                char *lo = mem + (size_t)(i + 1 - N) * GCP;
                if (madvise(lo, (size_t)N * GCP, MADV_POPULATE_WRITE)) { perror("MADV_POPULATE_WRITE"); return 1; }
            }
            if (fill) memset(pg, 1, GCP);
            else for (unsigned o = 0; o < GCP; o += 4096) { *(uint64_t*)(pg + o) = (uint64_t)i; }
            sink += *(uint64_t*)pg;
        }
        double t1 = now(); long f1 = minflt(); double s1 = cpu_sys();
        double dt = (t1 - t0) / NPG;
        if (dt < best) best = dt;
        tot += dt; flt = f1 - f0; sys = (s1 - s0) / NPG;
        munmap(raw, sz);
    }
    printf("%-16s N=%-4d fill=%d  ns/16K-page: min %7.0f mean %7.0f   minflt/block %6ld  sys ns/page %6.0f\n", what, N, fill, best, tot / reps, flt, sys);
    printf("@@ ns_per_page %.0f\n", best);
    return 0;
}
