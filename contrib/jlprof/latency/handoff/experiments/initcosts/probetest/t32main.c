#define _GNU_SOURCE
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <fcntl.h>
#include <unistd.h>
#include <elf.h>
#include <sys/mman.h>
#include <sys/stat.h>
int old32(void *m, const char *s);
int new32(void *m, const char *s);
void *jl_loader_open_via_mmap(const char *filepath, size_t *size) { (void)filepath; (void)size; return NULL; }
static unsigned long nq, nfound, nmis;
static void check(void *m, const char *name)
{
    int a = old32(m, name), b = new32(m, name);
    nq++; nfound += a;
    if (a != b) { nmis++; if (nmis < 10) printf("MISMATCH '%s' old=%d new=%d\n", name, a, b); }
}
int main(int argc, char **argv)
{
    for (int k = 1; k < argc; k++) {
        int fd = open(argv[k], O_RDONLY);
        struct stat st; fstat(fd, &st);
        char *f = mmap(NULL, st.st_size, PROT_READ, MAP_PRIVATE, fd, 0);
        close(fd);
        Elf32_Ehdr *eh = (Elf32_Ehdr *)f;
        if (f[EI_CLASS] != ELFCLASS32) { printf("%s: not ELF32\n", argv[k]); return 2; }
        char buf[4096];
        unsigned long nq0 = nq, nf0 = nfound;
        for (int i = 0; i < eh->e_shnum; i++) {
            Elf32_Shdr *sh = (Elf32_Shdr *)(f + eh->e_shoff + (size_t)i * eh->e_shentsize);
            if (sh->sh_type != SHT_DYNSYM) continue;
            Elf32_Shdr *str = (Elf32_Shdr *)(f + eh->e_shoff + (size_t)sh->sh_link * eh->e_shentsize);
            const char *strtab = f + str->sh_offset;
            size_t n = sh->sh_size / sh->sh_entsize;
            for (size_t j = 0; j < n; j++) {
                Elf32_Sym *sym = (Elf32_Sym *)(f + sh->sh_offset + j * sh->sh_entsize);
                const char *name = strtab + sym->st_name;
                size_t len = strlen(name);
                check(f, name);
                snprintf(buf, sizeof(buf), "%sX", name); check(f, buf);
                if (len > 1) { check(f, name + 1); memcpy(buf, name, len - 1); buf[len - 1] = 0; check(f, buf); }
            }
        }
        check(f, ""); check(f, "a"); check(f, "undef_3"); check(f, "undef_99");
        printf("%s: queries=%lu found=%lu mismatches so far=%lu\n", argv[k], nq - nq0, nfound - nf0, nmis);
    }
    return nmis != 0;
}
