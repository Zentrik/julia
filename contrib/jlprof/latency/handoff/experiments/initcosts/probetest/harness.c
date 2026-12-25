// Differential test: the hash lookup must answer exactly like the linear scan.
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <unistd.h>
#include <elf.h>
#include <time.h>
#include <sys/mman.h>
#include <sys/stat.h>

int old_locate_symbol(const char *library, const char *symbol);
int jl_loader_locate_symbol(const char *library, const char *symbol);

static char cur_path[4096];
static void *cur_map; static size_t cur_size;
int fake_munmap(void *p, size_t n) { (void)p; (void)n; return 0; }
void *jl_loader_open_via_mmap(const char *filepath, size_t *size)
{
    if (cur_map && strcmp(cur_path, filepath) == 0) { *size = cur_size; return cur_map; }
    if (cur_map) { munmap(cur_map, cur_size); cur_map = NULL; }
    int fd = open(filepath, O_RDONLY | O_CLOEXEC);
    if (fd < 0) return NULL;
    struct stat st;
    if (fstat(fd, &st) < 0 || st.st_size == 0) { close(fd); return NULL; }
    void *b = mmap(NULL, st.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
    close(fd);
    if (b == MAP_FAILED) return NULL;
    snprintf(cur_path, sizeof(cur_path), "%s", filepath);
    cur_map = b; cur_size = st.st_size; *size = cur_size;
    return b;
}

static unsigned long nlibs, nnames, nqueries, nfound, nmismatch, nhashlibs;

static void check(const char *lib, const char *name)
{
    int a = old_locate_symbol(lib, name);
    int b = jl_loader_locate_symbol(lib, name);
    nqueries++;
    nfound += a;
    if (a != b) {
        nmismatch++;
        if (nmismatch < 20)
            printf("MISMATCH %s: '%s' old=%d new=%d\n", lib, name, a, b);
    }
}

static void test_lib(const char *lib, int maxnames)
{
    size_t sz;
    char *f = (char *)jl_loader_open_via_mmap(lib, &sz);
    if (!f || sz < sizeof(Elf64_Ehdr) || memcmp(f, ELFMAG, SELFMAG) != 0 || f[EI_CLASS] != ELFCLASS64)
        return;
    Elf64_Ehdr *eh = (Elf64_Ehdr *)f;
    if (eh->e_type != ET_DYN || eh->e_shoff == 0 || eh->e_shoff + (size_t)eh->e_shnum * eh->e_shentsize > sz)
        return;
    nlibs++;
    int hashed = 0;
    for (int i = 0; i < eh->e_shnum; i++) {
        Elf64_Shdr *sh = (Elf64_Shdr *)(f + eh->e_shoff + (size_t)i * eh->e_shentsize);
        if (sh->sh_type == SHT_GNU_HASH) hashed = 1;
    }
    nhashlibs += hashed;
    char buf[8192];
    for (int i = 0; i < eh->e_shnum; i++) {
        Elf64_Shdr *sh = (Elf64_Shdr *)(f + eh->e_shoff + (size_t)i * eh->e_shentsize);
        if (sh->sh_type != SHT_DYNSYM) continue;
        Elf64_Shdr *str = (Elf64_Shdr *)(f + eh->e_shoff + (size_t)sh->sh_link * eh->e_shentsize);
        const char *strtab = f + str->sh_offset;
        size_t n = sh->sh_size / sh->sh_entsize;
        size_t step = maxnames > 0 && n > (size_t)maxnames ? n / maxnames : 1;
        for (size_t k = 0; k < n; k += step) {
            Elf64_Sym *sym = (Elf64_Sym *)(f + sh->sh_offset + k * sh->sh_entsize);
            const char *name = strtab + sym->st_name;
            size_t len = strlen(name);
            if (len >= sizeof(buf) - 2) continue;
            nnames++;
            check(lib, name);                      // present (or the empty name)
            snprintf(buf, sizeof(buf), "%sX", name); check(lib, buf);   // most likely absent
            if (len > 1) { check(lib, name + 1); } // a suffix: absent, or present by chance
            if (len > 1) { memcpy(buf, name, len - 1); buf[len - 1] = 0; check(lib, buf); }
        }
    }
    for (int v = 0; v < 60; v++) {
        snprintf(buf, sizeof(buf), "GLIBCXX_3.4.%d", v); check(lib, buf);
        snprintf(buf, sizeof(buf), "GLIBC_2.%d", v); check(lib, buf);
        snprintf(buf, sizeof(buf), "CXXABI_1.3.%d", v); check(lib, buf);
    }
    check(lib, ""); check(lib, "a"); check(lib, "main"); check(lib, "_init");
}

int main(int argc, char **argv)
{
    int maxnames = atoi(argv[1]);
    if (argc > 3 && strcmp(argv[2], "--time") == 0) {
        // time one lookup of the symbol, old and new, on a fresh mapping each time
        const char *lib = argv[3], *symbol = argv[4];
        for (int r = 0; r < 5; r++) {
            struct timespec t0, t1, t2;
            int reps = 200, a = 0, b = 0;
            clock_gettime(CLOCK_MONOTONIC, &t0);
            for (int i = 0; i < reps; i++) a += old_locate_symbol(lib, symbol);
            clock_gettime(CLOCK_MONOTONIC, &t1);
            for (int i = 0; i < reps; i++) b += jl_loader_locate_symbol(lib, symbol);
            clock_gettime(CLOCK_MONOTONIC, &t2);
            printf("%s %s: old found=%d %.1f us/lookup, new found=%d %.1f us/lookup (warm mapping)\n", lib, symbol, a / reps,
                   ((t1.tv_sec - t0.tv_sec) * 1e9 + (t1.tv_nsec - t0.tv_nsec)) / reps / 1e3, b / reps,
                   ((t2.tv_sec - t1.tv_sec) * 1e9 + (t2.tv_nsec - t1.tv_nsec)) / reps / 1e3);
        }
        return 0;
    }
    for (int i = 2; i < argc; i++)
        test_lib(argv[i], maxnames);
    printf("libraries=%lu (with .gnu.hash: %lu) names=%lu queries=%lu found=%lu mismatches=%lu\n",
           nlibs, nhashlibs, nnames, nqueries, nfound, nmismatch);
    return nmismatch != 0;
}
