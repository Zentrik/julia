#include "/opt/jl/wt/src-initcosts/src/support/platform.h"
#include "/opt/jl/wt/src-initcosts/cli/loader.h"

#ifdef _OS_LINUX_

#include <stdio.h>

#include <assert.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>
#include <sys/mman.h>
#include <linux/elf.h>

#ifndef SHT_GNU_HASH
#define SHT_GNU_HASH 0x6ffffff6
#endif

// Look for `symbol` in a symbol table of `nsymbols` symbols through its GNU hash
// table, which finds it without comparing every name: libstdc++ has thousands,
// and it is searched at every startup. `symsz` is the size of a symbol (in both
// ELF classes it starts with `st_name`), and `bloomsz` the size of a word of the
// table's Bloom filter, which is skipped.
// Returns 1 if the symbol is found. If not, `*nunhashed` is set to the number of
// symbols at the start of the symbol table that the hash table leaves out (the
// undefined ones), which still have to be compared one by one.
static int gnu_hash_locate_symbol(const uint32_t *hashtab, size_t bloomsz,
                                  const char *symtab, size_t symsz, size_t nsymbols,
                                  const char *strtab, const char *symbol, size_t *nunhashed)
{
    uint32_t nbuckets = hashtab[0];
    uint32_t symoffset = hashtab[1];
    uint32_t bloom_size = hashtab[2];
    const uint32_t *buckets = (const uint32_t *)((const char *)&hashtab[4] + bloom_size * bloomsz);
    const uint32_t *chain = &buckets[nbuckets];
    if (nbuckets == 0)
        return 0; // an empty table leaves out every symbol

    uint32_t hash = 5381;
    for (const unsigned char *c = (const unsigned char *)symbol; *c != '\0'; c++)
        hash = hash * 33 + *c;

    // A bucket holds the index of its first symbol (0 if it is empty). The hash of
    // each symbol is in `chain`, with the low bit set on the last one of the bucket.
    size_t i = buckets[hash % nbuckets];
    if (i >= symoffset) {
        for (; i < nsymbols; i++) {
            uint32_t chain_hash = chain[i - symoffset];
            if ((chain_hash | 1) == (hash | 1)) {
                uint32_t st_name = *(const uint32_t *)&symtab[i * symsz];
                if (strcmp(&strtab[st_name], symbol) == 0)
                    return 1;
            }
            if (chain_hash & 1)
                break;
        }
    }
    *nunhashed = symoffset < nsymbols ? symoffset : nsymbols;
    return 0;
}

static Elf64_Shdr *Elf64_get_section(Elf64_Ehdr *hdr, size_t i)
{
    size_t section_header_sz = hdr->e_shentsize;
    size_t byte_offset = hdr->e_shoff + i * section_header_sz;
    return (Elf64_Shdr *)&((char *)hdr)[byte_offset];
}

static const char *Elf64_get_strtab(Elf64_Ehdr *hdr, Elf64_Shdr *section)
{
    return &((const char *)hdr)[section->sh_offset];
}

static Elf64_Sym *Elf64_get_symbol(Elf64_Ehdr *hdr, Elf64_Shdr *section, size_t i)
{
    size_t byte_offset = section->sh_offset + i * section->sh_entsize;
    return (Elf64_Sym *)&((char *)hdr)[byte_offset];
}

static int Elf64_locate_symbol(Elf64_Ehdr *hdr, const char *symbol)
{
    if (hdr->e_type != ET_DYN)
        return 0;

    for (size_t sect_idx = 0; sect_idx < hdr->e_shnum; sect_idx++) {
        Elf64_Shdr *shdr = Elf64_get_section(hdr, sect_idx);
        if (shdr->sh_type != SHT_DYNSYM)
            continue;

        Elf64_Shdr *strtab_shdr = Elf64_get_section(hdr, shdr->sh_link);
        const char *strtab = Elf64_get_strtab(hdr, strtab_shdr);

        size_t nsymbols = shdr->sh_size / shdr->sh_entsize;
        // Number of symbols to compare one by one: all of them without a hash table
        size_t nscan = nsymbols;
        for (size_t hash_idx = 0; hash_idx < hdr->e_shnum; hash_idx++) {
            Elf64_Shdr *hash_shdr = Elf64_get_section(hdr, hash_idx);
            if (hash_shdr->sh_type != SHT_GNU_HASH || hash_shdr->sh_link != sect_idx)
                continue;
            const uint32_t *hashtab = (const uint32_t *)&((const char *)hdr)[hash_shdr->sh_offset];
            const char *symtab = (const char *)Elf64_get_symbol(hdr, shdr, 0);
            if (gnu_hash_locate_symbol(hashtab, sizeof(Elf64_Addr), symtab, shdr->sh_entsize, nsymbols,
                                       strtab, symbol, &nscan))
                return 1;
            break;
        }
        for (size_t i = 0; i < nscan; i++) {
            Elf64_Sym *sym = Elf64_get_symbol(hdr, shdr, i);
            const char *name = &strtab[sym->st_name];
            if (strcmp(name, symbol) == 0)
                return 1;
        }
    }
    return 0;
}

static Elf32_Shdr *Elf32_get_section(Elf32_Ehdr *hdr, size_t i)
{
    size_t section_header_sz = hdr->e_shentsize;
    size_t byte_offset = hdr->e_shoff + i * section_header_sz;
    return (Elf32_Shdr *)&((char *)hdr)[byte_offset];
}

static const char *Elf32_get_strtab(Elf32_Ehdr *hdr, Elf32_Shdr *section)
{
    return &((const char *)hdr)[section->sh_offset];
}

static Elf32_Sym *Elf32_get_symbol(Elf32_Ehdr *hdr, Elf32_Shdr *section, size_t i)
{
    size_t byte_offset = section->sh_offset + i * section->sh_entsize;
    return (Elf32_Sym *)&((char *)hdr)[byte_offset];
}

static int Elf32_locate_symbol(Elf32_Ehdr *hdr, const char *symbol)
{
    if (hdr->e_type != ET_DYN)
        return 0;

    for (size_t sect_idx = 0; sect_idx < hdr->e_shnum; sect_idx++) {
        Elf32_Shdr *shdr = Elf32_get_section(hdr, sect_idx);
        if (shdr->sh_type != SHT_DYNSYM)
            continue;

        Elf32_Shdr *strtab_shdr = Elf32_get_section(hdr, shdr->sh_link);
        const char *strtab = Elf32_get_strtab(hdr, strtab_shdr);

        size_t nsymbols = shdr->sh_size / shdr->sh_entsize;
        // Number of symbols to compare one by one: all of them without a hash table
        size_t nscan = nsymbols;
        for (size_t hash_idx = 0; hash_idx < hdr->e_shnum; hash_idx++) {
            Elf32_Shdr *hash_shdr = Elf32_get_section(hdr, hash_idx);
            if (hash_shdr->sh_type != SHT_GNU_HASH || hash_shdr->sh_link != sect_idx)
                continue;
            const uint32_t *hashtab = (const uint32_t *)&((const char *)hdr)[hash_shdr->sh_offset];
            const char *symtab = (const char *)Elf32_get_symbol(hdr, shdr, 0);
            if (gnu_hash_locate_symbol(hashtab, sizeof(Elf32_Addr), symtab, shdr->sh_entsize, nsymbols,
                                       strtab, symbol, &nscan))
                return 1;
            break;
        }
        for (size_t i = 0; i < nscan; i++) {
            Elf32_Sym *sym = Elf32_get_symbol(hdr, shdr, i);
            const char *name = &strtab[sym->st_name];
            if (strcmp(name, symbol) == 0)
                return 1;
        }
    }
    return 0;
}

// Match only ELF files for the loader's target architecture.
#if defined(_CPU_X86_64_)
#define JL_ELF_MACHINE EM_X86_64
#elif defined(_CPU_X86_)
#define JL_ELF_MACHINE EM_386
#elif defined(_CPU_AARCH64_)
#define JL_ELF_MACHINE EM_AARCH64
#elif defined(_CPU_ARM_)
#define JL_ELF_MACHINE EM_ARM
#elif defined(_CPU_RISCV64_)
#define JL_ELF_MACHINE EM_RISCV
#elif defined(_CPU_PPC64_)
#define JL_ELF_MACHINE EM_PPC64
#elif defined(_CPU_PPC_)
#define JL_ELF_MACHINE EM_PPC
#else
#error "no ELF machine type is known for this architecture"
#endif

int jl_loader_locate_symbol(const char *library, const char *symbol)
{
    size_t library_sz;
    void *elf_file = jl_loader_open_via_mmap(library, &library_sz);
    if (elf_file == NULL)
        return 0;

    int found = 0;
    const char *hdr = (const char *)elf_file;
    if (library_sz < EI_NIDENT || memcmp(hdr, ELFMAG, SELFMAG) != 0)
        goto bail;

    if (hdr[EI_DATA] != ELFDATA2LSB)
        goto bail;
    // Only accept libraries for this loader's pointer size.
#ifdef _P64
    if (hdr[EI_CLASS] != ELFCLASS64)
        goto bail;
#else
    if (hdr[EI_CLASS] != ELFCLASS32)
        goto bail;
#endif
    if (hdr[EI_CLASS] == ELFCLASS32) {
        if (library_sz < sizeof(Elf32_Ehdr))
            goto bail;
        Elf32_Ehdr *ehdr = (Elf32_Ehdr *)hdr;
        if (ehdr->e_machine != JL_ELF_MACHINE)
            goto bail;
        found = Elf32_locate_symbol(ehdr, symbol);
    } else if (hdr[EI_CLASS] == ELFCLASS64) {
        if (library_sz < sizeof(Elf64_Ehdr))
            goto bail;
        Elf64_Ehdr *ehdr = (Elf64_Ehdr *)hdr;
        if (ehdr->e_machine != JL_ELF_MACHINE)
            goto bail;
        found = Elf64_locate_symbol(ehdr, symbol);
    }

bail:
    munmap(elf_file, library_sz);
    return found;
}

#endif
