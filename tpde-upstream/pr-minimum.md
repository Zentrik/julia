# [LLVM] Add support for llvm.minimum/maximum

> **Sketch for discussion, not for review.** Written by an LLM (Claude) and not yet reviewed by a human. This PR is on a fork, to go with a design question to the TPDE maintainers.

**Problem:** `llvm.minimum` and `llvm.maximum` are rejected. The C snippets are commented out until Clang has builtins that lower to them.

**Change:** writes the four snippets (`float` and `double`) in `encode_template.ll`.

**Open question:** is LLVM IR fine here, or is it better to wait for Clang?

**Tested:** `check-tpde` passes on x86-64 with LLVM 23.1; LLVM 22.1 was not tried. Results match LLVM's for all pairs of ±0, ±1, ±inf, NaN and 2.5.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

https://claude.ai/code/session_01SRs8kzTMLmNXjnXzTgMXvp
