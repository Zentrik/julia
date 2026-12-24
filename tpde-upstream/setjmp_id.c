#include <setjmp.h>
#include <stdio.h>
jmp_buf buf;
__attribute__((noinline)) int id(int x) { __asm__ volatile("" : "+r"(x)); return x; }
