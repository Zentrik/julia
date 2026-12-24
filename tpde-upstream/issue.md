# TPDE-LLVM: Using TPDE as a JIT back-end for Julia

Hi! I'm experimenting with TPDE-LLVM as an optional JIT back-end for [Julia](https://github.com/JuliaLang/julia), falling back to LLVM for modules it rejects, similar to the Rust work in #49. It already works well: a small script goes from 2.6s to 1.4s end to end at `-O1`. Thank you for making this!

I needed four patches to get there. **They are vibe-coded and I haven't properly reviewed them**, so I've only put them up on my fork. Before I spend time cleaning them up, I'd like to know whether you'd want each of these at all, and whether you'd design it differently.

| Patch | Importance for Julia |
|---|---|
| [Fix values being overwritten across `setjmp`](https://github.com/Zentrik/tpde/pull/1) | Blocker. It's a miscompile that also affects plain C |
| [Support `swiftcc` on x86-64](https://github.com/Zentrik/tpde/pull/2) | High, but we could work around it |
| [Support `llvm.minimum`/`llvm.maximum`](https://github.com/Zentrik/tpde/pull/3) | Medium, avoids LLVM fallbacks |
| [Accept `zeroext`/`signext` on `i128` arguments](https://github.com/Zentrik/tpde/pull/4) | Medium, avoids LLVM fallbacks |

Each PR has a short explanation and any design question I have. A quick yes, no or "do it differently" for each is plenty. If you'd rather not take LLM-written code at all, that's fine too.
