#include <zstd.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
static double now(void) { struct timespec t; clock_gettime(CLOCK_MONOTONIC, &t); return t.tv_sec * 1e6 + t.tv_nsec / 1e3; }
int main(int argc, char **argv) {
    FILE *f = fopen(argv[1], "rb"); fseek(f, 0, SEEK_END); long n = ftell(f); fseek(f, 0, SEEK_SET);
    char *src = malloc(n); if (fread(src, 1, n, f) != (size_t)n) return 1; fclose(f);
    size_t cap = ZSTD_compressBound(n); char *dst = malloc(cap);
    int reps = 2000; double t0, t1; size_t r = 0;
    t0 = now(); for (int i = 0; i < reps; i++) { ZSTD_CCtx *c = ZSTD_createCCtx(); ZSTD_freeCCtx(c); } t1 = now();
    printf("create+free ctx          %7.2f us\n", (t1 - t0) / reps);
    for (int level = 1; level <= 3; level += 2) {
        t0 = now(); for (int i = 0; i < reps; i++) { ZSTD_CCtx *c = ZSTD_createCCtx(); ZSTD_CCtx_setParameter(c, ZSTD_c_compressionLevel, level); r = ZSTD_compress2(c, dst, cap, src, n); ZSTD_freeCCtx(c); } t1 = now();
        printf("level %d fresh ctx        %7.2f us  %ld -> %zu bytes\n", level, (t1 - t0) / reps, n, r);
        ZSTD_CCtx *c = ZSTD_createCCtx(); ZSTD_CCtx_setParameter(c, ZSTD_c_compressionLevel, level);
        t0 = now(); for (int i = 0; i < reps; i++) { r = ZSTD_compress2(c, dst, cap, src, n); } t1 = now();
        printf("level %d reused ctx       %7.2f us  %ld -> %zu bytes\n", level, (t1 - t0) / reps, n, r);
        ZSTD_freeCCtx(c);
    }
    return 0;
}
