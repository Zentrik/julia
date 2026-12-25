#define jl_loader_locate_symbol new_unused_locate
#include "new_probe.c"
int new32(void *m, const char *s) { return Elf32_locate_symbol((Elf32_Ehdr *)m, s); }
