# TPDE-LLVM: Using TPDE as a JIT back-end for Julia

Hi! I'm looking at integrating TPDE-LLVM into [Julia](https://github.com/JuliaLang/julia) as an optional JIT back-end, falling back to LLVM for modules TPDE rejects, much like the Rust work in #49. This is a personal experiment for now, not something the Julia project has agreed to.

It already works well: on x86-64 most of the Julia test sets I've run pass, and a small script goes from 2.6s to 1.4s end to end at `-O1` (1.7s to 1.3s at `-O0`). Thank you for making this!

To get there I needed four patches to TPDE. **They are vibe-coded: an LLM wrote them and I haven't properly reviewed them.** I'm not asking you to review them. Before I spend time cleaning anything up, I'd like to know whether you want each change at all, and whether you'd design it differently. The PRs are on my fork, only to show roughly what each change involves.

| | Problem | Importance for Julia | Sketch (without tests) |
|---|---|---|---|
| 1 | `setjmp` miscompile | **Blocker**, and affects C too | [PR](https://github.com/Zentrik/tpde/pull/1), +25 lines |
| 2 | No `swiftcc` | **High**, but there is a workaround | [PR](https://github.com/Zentrik/tpde/pull/2), +107 lines |
| 3 | No `llvm.minimum`/`maximum` | Medium, causes fallbacks | [PR](https://github.com/Zentrik/tpde/pull/3), +12 lines |
| 4 | `zeroext`/`signext` on `i128` arguments rejected | Medium, causes fallbacks | [PR](https://github.com/Zentrik/tpde/pull/4), +4 lines |

**1. Values live across `setjmp` can be overwritten.** Liveness has no edge from `longjmp` back to `setjmp`, so a stack slot can be reused while the second return still needs it. Julia's `try`/`catch` is built on `setjmp`, so this crashed our GC. It also happens with plain C on current master (0f48fc6):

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

With `clang -O1 -fPIC -S -emit-llvm` and then `tpde-llc`, the second line printed is 3018. It should be 36.

</details>

The patch never reuses stack slots in functions containing a `returns_twice` call. Is that acceptable, or would you rather model it in the analyzer, or just reject such functions?

**2. `swiftcc`.** Julia passes its per-task state as the `swiftself` argument of nearly every function. The patch adds the convention for x86-64 only, and doesn't handle `swifterror`/`swiftasync` yet. The awkward part is that R13 can't hold a fixed assignment in functions that use `swiftcc`; other functions are unaffected. I saw in #46 that you care about fixed registers, so is there a better way? If you don't want `swiftcc` in TPDE, would a way for embedders to supply their own `CCAssigner` be more acceptable? Otherwise we can turn `swiftcc` off in Julia, at the cost of a different ABI for TPDE builds.

**3. `llvm.minimum`/`llvm.maximum`.** Julia's float `min`/`max` lower to these. The C snippets are commented out until Clang has builtins for them, so the patch writes them in `encode_template.ll` instead. Is that fine, or would you rather wait for Clang?

**4. `i128` arguments with `zeroext`/`signext`.** Julia puts one of these on every integer argument. The patch accepts them for exactly 128 bits, where there is nothing to extend, and still rejects i65 to i127. We could also stop emitting the attribute on our side.

One more thing, with no patch from me: the biggest remaining gap for us is line tables, since Julia backtraces need them. I've seen #41, and would be happy to test it with Julia if that's useful.

Short answers like "yes / no / do it differently" are plenty. For anything you'd like, I'll clean it up, review it properly myself and send it as a separate PR. If you'd rather not take LLM-written code at all, that's fine too, and I'd be happy for you to fix any of these your own way.
