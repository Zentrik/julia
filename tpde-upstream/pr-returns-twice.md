# [TPDE,LLVM] Do not reuse stack slots in functions calling returns_twice

> **Sketch for discussion, not for review.** Written by an LLM (Claude) and not yet reviewed by a human. This PR is on a fork, to go with a design question to the TPDE maintainers.

**Problem:** a value that is live at a `setjmp` can be read after the second return. Liveness has no edge for that, so its stack slot can be given to another value in the block that ends in `longjmp`. Plain C is affected at `-O1`. Julia's `try`/`catch` is built on `setjmp`, so there it crashed the GC.

<details><summary>C reproducer</summary>

```c
// id.c, compiled separately: int id(int x) { return x; }
#include <setjmp.h>
#include <stdio.h>
jmp_buf buf;
int id(int);
int main(void) {
  int a = id(1), b = id(2), c = id(3), d = id(4), e = id(5), f = id(6), g = id(7), h = id(8);
  if (setjmp(buf)) { printf("%d\n", a + b + c + d + e + f + g + h); return 0; }
  int i = id(1000), j = id(1001), k = id(1002), l = id(1003), m = id(1004), n = id(1005), o = id(1006), p = id(1007);
  printf("%d\n", i + j + k + l + m + n + o + p);
  longjmp(buf, 1);
}
```

Compiled with `clang -O1 -fPIC -S -emit-llvm` and then `tpde-llc`, the second line printed is 3018. It should be 36.

</details>

**Change:** functions containing a `returns_twice` call never put freed slots back on the free lists. LLVM also disables stack slot sharing in such functions.

**Cost:** larger frames in those functions, and one attribute check per call instruction.

**Open question:** is this the right level, or should the analyzer extend liveness instead, or TPDE just reject such functions?

**Tested:** `check-tpde` passes on x86-64 with LLVM 23.1. The new `lli/setjmp.ll` prints 3018 instead of 36 without the change.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

https://claude.ai/code/session_01SRs8kzTMLmNXjnXzTgMXvp
