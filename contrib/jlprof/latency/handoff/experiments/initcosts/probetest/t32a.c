#define jl_loader_locate_symbol old_unused_locate
#include "old_probe.c"
int old32(void *m, const char *s) { return Elf32_locate_symbol((Elf32_Ehdr *)m, s); }
