# [TPDE,LLVM,X64] Support swiftcc

> **Sketch for discussion, not for review.** Written by an LLM (Claude) and not yet reviewed by a human. This PR is on a fork, to go with a design question to the TPDE maintainers.

**Problem:** functions and calls using `swiftcc` are rejected. Julia uses it for nearly every function, to keep its per-task state in a register through `swiftself`.

**Change:** adds `CCAssignerSwift` for x86-64. `swiftself` is passed in R13, `sret` in RAX, and up to four values per register bank are returned in registers.

**Cost:** R13 can't hold a fixed assignment in functions that are `swiftcc` or call one. Other functions are unaffected. The runtime cost has not been measured.

**Not supported:** AArch64, which is still rejected. `swifterror` and `swiftasync` are a known hole: they are currently treated as ordinary pointer arguments, and would have to be rejected or implemented before this could be merged.

**Open question:** would a hook for embedders to supply their own `CCAssigner` be a better fit? Failing both, Julia can turn `swiftcc` off, at the cost of a different ABI for TPDE builds.

**Tested:** `check-tpde` passes on x86-64 with LLVM 23.1. Caller and callee objects from TPDE, LLVM `-O0` and LLVM `-O2` were linked in all nine combinations and gave identical output.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

https://claude.ai/code/session_01SRs8kzTMLmNXjnXzTgMXvp
