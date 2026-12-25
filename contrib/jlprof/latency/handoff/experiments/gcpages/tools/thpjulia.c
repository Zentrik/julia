// thpjulia ARGS...   exec $THP_JULIA ARGS... with a per-process THP policy that children inherit.
//   THP_MODE=advised : prctl(PR_SET_THP_DISABLE, 1, PR_THP_DISABLE_EXCEPT_ADVISED): no THP of any size (so also
//                      none of this VM's 16 kB mTHP) unless the VMA has MADV_HUGEPAGE. This is what a kernel
//                      with the mainstream defaults (THP "madvise", no mTHP size enabled) does for anonymous memory.
//   THP_MODE=off     : prctl(PR_SET_THP_DISABLE, 1, 0): no THP at all, MADV_HUGEPAGE has no effect.
//   THP_MODE=native or unset: nothing changed.
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/prctl.h>
#ifndef PR_SET_THP_DISABLE
#define PR_SET_THP_DISABLE 41
#endif
#ifndef PR_THP_DISABLE_EXCEPT_ADVISED
#define PR_THP_DISABLE_EXCEPT_ADVISED (1 << 1)
#endif
int main(int argc, char **argv)
{
    const char *exe = getenv("THP_JULIA");
    const char *mode = getenv("THP_MODE");
    if (exe == NULL) { fprintf(stderr, "thpjulia: THP_JULIA not set\n"); return 2; }
    if (mode != NULL && !strcmp(mode, "advised")) {
        if (prctl(PR_SET_THP_DISABLE, 1, PR_THP_DISABLE_EXCEPT_ADVISED, 0, 0) != 0) { perror("thpjulia: prctl"); return 3; }
    }
    else if (mode != NULL && !strcmp(mode, "off")) {
        if (prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0) != 0) { perror("thpjulia: prctl"); return 3; }
    }
    argv[0] = (char*)exe;
    execv(exe, argv);
    perror("thpjulia: execv");
    return 127;
}
