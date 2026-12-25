#include <cpuid.h>
#include <stdio.h>
#include <time.h>
static double now(void){struct timespec t;clock_gettime(CLOCK_MONOTONIC,&t);return t.tv_sec*1e9+t.tv_nsec;}
int main(void){
    unsigned a,b,c,d; int N=2000; double best=1e18;
    for(int rep=0;rep<5;rep++){
        double t0=now();
        for(int i=0;i<N;i++){__cpuid_count(7,0,a,b,c,d);}
        double t1=now(); double per=(t1-t0)/N; if(per<best)best=per;
    }
    printf("cpuid(7,0): best %.0f ns per call\n", best);
    best=1e18;
    for(int rep=0;rep<5;rep++){
        double t0=now();
        for(int i=0;i<N;i++){__cpuid_count(1,0,a,b,c,d);}
        double t1=now(); double per=(t1-t0)/N; if(per<best)best=per;
    }
    printf("cpuid(1,0): best %.0f ns per call\n", best);
    return 0;
}
