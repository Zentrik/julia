// memcost FILE [MB]: what does first-touch memory cost on this machine? Each step is timed once in a fresh process.
// Steps: (1) anonymous map + MADV_POPULATE_WRITE (4K only: MADV_NOHUGEPAGE)   (2) same, default THP policy
// (3) same with MADV_HUGEPAGE   (4) pread() of FILE into the populated memory of (1)   (5) memcpy within populated memory
// (6) munmap + map + populate again (recycled pages)   (7) private file mapping + MADV_POPULATE_WRITE (copy-on-write in one call)
// (8) private file mapping, read+write one word per page (today's fault pattern)   (9) anonymous, write one word per page (4K faults)
#define _GNU_SOURCE
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <sys/resource.h>
#include <time.h>
#include <unistd.h>
#ifndef MADV_POPULATE_WRITE
#define MADV_POPULATE_WRITE 23
#endif
static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e3 + t.tv_nsec * 1e-6; }
static long minflt(void) { struct rusage r; getrusage(RUSAGE_SELF, &r); return r.ru_minflt; }
#define STEP(name, code) do { long f0 = minflt(); double t0 = now(); code; double t = now() - t0; \
    printf("%-58s %8.2f ms  %6.0f ns/page  minflt %ld\n", name, t, t * 1e6 / npages, minflt() - f0); } while (0)
int main(int argc, char **argv)
{
    size_t len = (size_t)(argc > 2 ? atoi(argv[2]) : 72) << 20, npages = len / 4096;
    int fd = open(argv[1], O_RDONLY);
    { char *b = malloc(1 << 20); for (size_t o = 0; o < len; o += 1 << 20) if (pread(fd, b, 1 << 20, o) < 0) return 1; free(b); } // warm page cache
    char *a, *b, *c, *d, *e, *f;
    #define AMAP() (char*)mmap(NULL, len + (2 << 20), PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0)
    #define ALIGN(q) (char*)(((uintptr_t)(q) + (2 << 20) - 1) & ~(uintptr_t)((2 << 20) - 1))
    a = ALIGN(AMAP()); madvise(a, len, MADV_NOHUGEPAGE);
    STEP("1 anon + NOHUGEPAGE + MADV_POPULATE_WRITE", madvise(a, len, MADV_POPULATE_WRITE));
    b = ALIGN(AMAP());
    STEP("2 anon (default THP policy) + MADV_POPULATE_WRITE", madvise(b, len, MADV_POPULATE_WRITE));
    c = ALIGN(AMAP()); madvise(c, len, MADV_HUGEPAGE);
    STEP("3 anon + MADV_HUGEPAGE + MADV_POPULATE_WRITE", madvise(c, len, MADV_POPULATE_WRITE));
    STEP("4 pread() of the file into populated memory", { size_t done = 0; while (done < len) { ssize_t n = pread(fd, a + done, len - done, done); if (n <= 0) break; done += n; } });
    STEP("5 memcpy populated -> populated", memcpy(b, a, len));
    munmap(c, len);
    c = ALIGN(AMAP()); madvise(c, len, MADV_NOHUGEPAGE);
    STEP("6 anon + NOHUGEPAGE + populate again after munmap (recycled)", madvise(c, len, MADV_POPULATE_WRITE));
    d = mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_PRIVATE, fd, 0);
    STEP("7 private file map + MADV_POPULATE_WRITE", madvise(d, len, MADV_POPULATE_WRITE));
    e = mmap(NULL, len, PROT_READ | PROT_WRITE, MAP_PRIVATE, fd, 0);
    STEP("8 private file map, read+write a word per page (today)", { volatile uint64_t *p = (volatile uint64_t*)e; for (size_t i = 0; i < npages; i++) p[i * 512] += 1; });
    f = ALIGN(AMAP()); madvise(f, len, MADV_NOHUGEPAGE);
    STEP("9 anon + NOHUGEPAGE, write a word per page (4K faults)", { volatile uint64_t *p = (volatile uint64_t*)f; for (size_t i = 0; i < npages; i++) p[i * 512] = 1; });
    char *g = ALIGN(AMAP()); madvise(g, len, MADV_NOHUGEPAGE);
    STEP("10 anon + NOHUGEPAGE, pread() of the file (faults in kernel)", { size_t done = 0; while (done < len) { ssize_t n = pread(fd, g + done, len - done, done); if (n <= 0) break; done += n; } });
    char *h = ALIGN(AMAP());
    STEP("11 anon (default: 16K folios here), pread() of the file", { size_t done = 0; while (done < len) { ssize_t n = pread(fd, h + done, len - done, done); if (n <= 0) break; done += n; } });
    char *k = ALIGN(AMAP()); madvise(k, len, MADV_HUGEPAGE);
    STEP("12 anon + MADV_HUGEPAGE, pread() of the file", { size_t done = 0; while (done < len) { ssize_t n = pread(fd, k + done, len - done, done); if (n <= 0) break; done += n; } });
    return 0;
}
