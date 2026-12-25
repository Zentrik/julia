// thpmode MODE CMD ARGS...   run CMD with a per-process THP policy (inherited by its children)
//   MODE = native   : nothing changed (this VM: 16 kB mTHP "always", 2 MB THP "madvise")
//   MODE = advised  : prctl(PR_SET_THP_DISABLE, 1, PR_THP_DISABLE_EXCEPT_ADVISED): no THP of any size unless
//                     the VMA has MADV_HUGEPAGE. Emulates the mainstream default (THP=madvise, no mTHP) for anonymous memory.
//   MODE = off      : prctl(PR_SET_THP_DISABLE, 1, 0): no THP at all, MADV_HUGEPAGE has no effect.
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <errno.h>
#include <sys/prctl.h>
#ifndef PR_SET_THP_DISABLE
#define PR_SET_THP_DISABLE 41
#endif
#ifndef PR_GET_THP_DISABLE
#define PR_GET_THP_DISABLE 42
#endif
#ifndef PR_THP_DISABLE_EXCEPT_ADVISED
#define PR_THP_DISABLE_EXCEPT_ADVISED (1 << 1)
#endif
int main(int argc, char **argv)
{
    if (argc < 3) { fprintf(stderr, "usage: thpmode native|advised|off CMD...\n"); return 2; }
    if (!strcmp(argv[1], "advised")) {
        if (prctl(PR_SET_THP_DISABLE, 1, PR_THP_DISABLE_EXCEPT_ADVISED, 0, 0) != 0) { perror("prctl advised"); return 3; }
    }
    else if (!strcmp(argv[1], "off")) {
        if (prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0) != 0) { perror("prctl off"); return 3; }
    }
    else if (strcmp(argv[1], "native")) { fprintf(stderr, "bad mode %s\n", argv[1]); return 2; }
    execvp(argv[2], argv + 2);
    perror("execvp");
    return 127;
}
