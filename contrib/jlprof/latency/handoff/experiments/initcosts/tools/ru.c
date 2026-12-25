// ru CMD ARGS...: run a command and print its resource use as abrun metrics.
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <time.h>
#include <unistd.h>
#include <sys/resource.h>
#include <sys/wait.h>
int main(int argc, char **argv)
{
    if (argc < 2) return 2;
    struct timespec t0, t1;
    clock_gettime(CLOCK_MONOTONIC, &t0);
    pid_t pid = fork();
    if (pid == 0) {
        freopen("/dev/null", "w", stdout);
        execv(argv[1], argv + 1);
        _exit(127);
    }
    int status; struct rusage ru;
    if (wait4(pid, &status, 0, &ru) < 0) return 3;
    clock_gettime(CLOCK_MONOTONIC, &t1);
    printf("@@ wall_ms %.4f\n", (t1.tv_sec - t0.tv_sec) * 1e3 + (t1.tv_nsec - t0.tv_nsec) / 1e6);
    printf("@@ user_ms %.4f\n", ru.ru_utime.tv_sec * 1e3 + ru.ru_utime.tv_usec / 1e3);
    printf("@@ sys_ms %.4f\n", ru.ru_stime.tv_sec * 1e3 + ru.ru_stime.tv_usec / 1e3);
    printf("@@ cpu_ms %.4f\n", ru.ru_utime.tv_sec * 1e3 + ru.ru_utime.tv_usec / 1e3 + ru.ru_stime.tv_sec * 1e3 + ru.ru_stime.tv_usec / 1e3);
    printf("@@ minflt %ld\n", ru.ru_minflt);
    printf("@@ majflt %ld\n", ru.ru_majflt);
    printf("@@ maxrss_kb %ld\n", ru.ru_maxrss);
    return WIFEXITED(status) ? WEXITSTATUS(status) : 1;
}
