# [LLVM] Accept zeroext/signext on i128 call arguments

> **Sketch for discussion, not for review.** Written by an LLM (Claude) and not yet reviewed by a human. This PR is on a fork, to go with a design question to the TPDE maintainers.

**Problem:** a call that passes a two-word integer with `zeroext` or `signext` is rejected. Julia puts one of them on every integer argument.

**Change:** accepts the attributes for exactly 128 bits, where there are no unused bits to fill. i65 to i127 are still rejected.

**Alternative:** Julia could stop emitting the attribute on `i128`.

**Tested:** `check-tpde` passes on x86-64 with LLVM 23.1.

🤖 Generated with [Claude Code](https://claude.com/claude-code)

https://claude.ai/code/session_01SRs8kzTMLmNXjnXzTgMXvp
