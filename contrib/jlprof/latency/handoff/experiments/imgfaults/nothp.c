// nothp CMD ARGS...: run CMD with transparent huge pages (of every size) disabled for the process.
// Emulates a kernel configured without THP/mTHP for one process; the flag survives execve.
#include <stdio.h>
#include <sys/prctl.h>
#include <unistd.h>
#ifndef PR_SET_THP_DISABLE
#define PR_SET_THP_DISABLE 41
#endif
int main(int argc, char **argv)
{
    if (argc < 2) return 2;
    if (prctl(PR_SET_THP_DISABLE, 1, 0, 0, 0) != 0) perror("prctl");
    execvp(argv[1], argv + 1);
    perror("execvp");
    return 127;
}
