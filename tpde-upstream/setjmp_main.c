#include <setjmp.h>
#include <stdio.h>
extern jmp_buf buf; int id(int);
int main(void) {
  int a = id(1), b = id(2), c = id(3), d = id(4), e = id(5), f = id(6), g = id(7), h = id(8);
  if (setjmp(buf)) { printf("%d\n", a + b + c + d + e + f + g + h); return 0; }
  int i = id(1000), j = id(1001), k = id(1002), l = id(1003), m = id(1004), n = id(1005), o = id(1006), p = id(1007);
  printf("%d\n", i + j + k + l + m + n + o + p);
  longjmp(buf, 1);
}
