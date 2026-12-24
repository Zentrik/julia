# [TPDE,LLVM] Do not reuse stack slots in functions calling returns_twice

> **Sketch for discussion, not for review.** Written by an LLM (Claude) and not yet reviewed by a human. This PR is on a fork, to go with a design question to the TPDE maintainers.

**Problem:** a value that is live at a `setjmp` can be read after the second return. Liveness has no edge for that, so its stack slot can be given to another value in the block that ends in `longjmp`. Plain C is affected at `-O1`.

**Change:** functions containing a `returns_twice` call never put freed slots back on the free lists. LLVM also disables stack slot sharing in such functions.

**Cost:** larger frames in those functions, and one attribute check per call instruction.

**Open question:** is this the right level, or should the analyzer extend liveness instead?

**Tested:** `check-tpde` passes on x86-64 with LLVM 23.1. The new `lli/setjmp.ll` prints 3018 instead of 36 without the change.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

https://claude.ai/code/session_01SRs8kzTMLmNXjnXzTgMXvp
