export const meta = {
  name: 'review-stacktrace-patch',
  description: 'Three independent reviewers try to refute the stack-trace lookup patch before it is opened as a fork PR',
  phases: [ { title: 'Review', detail: 'three lenses: platforms and memory, locking and signal contexts, semantics and landability' } ],
}

const CTX = `You review a two-commit patch to the Julia runtime before it is opened as a pull request. Your job is to try to REFUTE it:
find a real defect, a behaviour change, or a reason maintainers would reject it. Be concrete (file:line, the inputs that trigger it).
Do not report style opinions unless a maintainer would block on them. If you find nothing after a careful read, say so plainly.

Where things are:
- The patch as a branch: git worktree /opt/jl/wt/pr-st (branch claude/stacktrace-skip-c, two commits on top of fork/precompile-base =
  upstream 3d4a0d575). See it with: git -C /opt/jl/wt/pr-st diff fork/precompile-base..HEAD ; commit messages with git log -2.
  Files: src/debuginfo.cpp, base/stacktraces.jl, test/stacktraces.jl. READ-ONLY for you: do not commit, do not edit.
- A full build with the patch (on nightly fde6b21ac, where src/debuginfo.cpp differs from the PR base only by 3 unrelated lines):
  /opt/jl/wt/st/usr/bin/julia. The unpatched build of the same commit: /opt/jl/build/usr/bin/julia. Upstream source at fde6b21ac
  for reading: /opt/jl/src.
- What the patch does. (1) debuginfo: the first lookup of a code address in an object file used to read that file's whole symbol
  table to get the function name, and lookup_pointer then replaced the name by the one from DWARF whenever DWARF has an entry.
  Now the symbol-table lookup is deferred (struct deferred_symbol_name_t) and done only in lookup_pointer's three no-debug-info
  paths. With skipC, jl_getDylibFunctionInfo also returns early for a jlcall wrapper in an image (saddr == ci->invoke), marking
  it fromC. (2) stacktraces: StackTraces.lookup(pointer, skip_c::Bool) passes skipC to jl_lookup_code_address;
  stacktrace(trace, c_funcs=false) uses lookup(ip, true), so C frames are not looked up at all (their library's debug info is
  not loaded). Before this patch nothing in the tree passed skipC=1, so that path in the C code was dead and is now live.
- Measured effect: first stacktrace(backtrace()) of 22 frames in a fresh process 138 ms -> 51 ms (median of 9 processes).
- Tests that passed in the patched build: stacktraces backtrace errorshow exceptions client (936 pass, 8 pre-existing broken).

Machine rules: this is a shared 4-core machine where other agents run timed benchmarks. You may read code freely and run quick
commands (under 2 seconds of CPU, e.g. a julia -e one-liner with JULIA_OBJCACHE=0 --startup-file=no). Anything heavier must be
prefixed with /opt/jl/bin/excl (it waits for the machine lock, possibly 10-30 minutes; run it in the background and keep reading
meanwhile). Do not build anything. Do not push, do not post on GitHub.`

const LENSES = [
  { key: 'platform-memory', prompt: `LENS: correctness on every platform, and memory.
Read dylib_DI_for_fptr, get_function_name_and_base, lookup_pointer, jl_getDylibFunctionInfo, jl_getFunctionInfo, jl_DI_for_fptr in
src/debuginfo.cpp, and jl_lookup_code_address in src/stackwalk.c, completely, for Linux/glibc, musl, macOS, FreeBSD and Windows
(#ifdef branches). Check:
- every path through dylib_DI_for_fptr with symname set: is the name the caller ends up with identical to before for every
  combination of (trusted/untrusted dladdr, in image or not, DWARF present / absent / zero frames, profile lock not acquired,
  no object file, no section)? Pay attention to the order of dladdr's name, the symbol-table name and the DWARF name, to
  untrusted_dladdr on Windows and FreeBSD (where the dladdr name must be overridden), and to who frees func_name/file_name
  (jl_copy_str, strdup, free in the callers).
- the lifetime of what deferred_symbol_name_t holds (SectionRef, the symbolmap pointer): can the object file entry be freed or the
  map rehashed between dylib_DI_for_fptr and the deferred lookup?
- the skipC path that is live for the first time: uninitialized reads (saddr, fbase, isImage on early returns, per platform), what
  the returned frame contains (line, file_name set by dladdr on glibc but func_name not, ci) and whether the Julia side
  (base/stacktraces.jl lookup) handles such a frame exactly like a C frame; the early return when saddr == ci->invoke: can
  ci->invoke equal the start address of a real Julia function body in an image (specsig vs non-specsig code, const-return,
  jl_fptr_args / jl_fptr_sparam / jl_fptr_const_return, code compiled with --compile=all, trimmed images, OpaqueClosures,
  @cfunction trampolines, multiversioned clones where the same CodeInstance has several native bodies)? If yes, a real Julia
  frame would be dropped from stacktrace(bt): construct the case or show from the code that it cannot happen. Try it in the
  patched build if you can construct one cheaply (e.g. a function whose invoke pointer is its specptr).
- the test additions in test/stacktraces.jl: can they fail spuriously on some platform or build mode (e.g. the equality of
  stacktrace(bt) with the filtered stacktrace(bt, true) when a frame's from_c is decided differently by the two paths)?` },
  { key: 'locking-contexts', prompt: `LENS: locking, signal and unmanaged-thread contexts, and the other callers.
Read src/debuginfo.cpp around the patch plus: find_object_file and the object-file cache, symbol_mutex users, jl_lock_profile_wr /
jl_unlock_profile_wr, jl_in_stackwalk (Windows), the callers of jl_lookup_code_address and jl_getFunctionInfo in src/ (stackwalk.c:
jl_print_native_codeloc, jl_gdblookup, jlbacktrace, the signal handlers' backtrace printing, Profile's peek, the heap snapshot,
sanitizer hooks), and jl_dylib_DI_for_fptr's other callers (disasm.cpp, codegen/JIT).
Check:
- the deferred symbol-table lookup now runs inside lookup_pointer instead of inside dylib_DI_for_fptr. lookup_pointer has a comment
  that it must not reference TLS because it can run on an unmanaged thread on macOS. Does get_function_name_and_base (or what it
  calls: symbol_mutex, malloc, LLVM object API, framehop/libunwind queries) violate that, or was it already called in the same
  contexts before the patch (so nothing changed)? Is any lock now taken in a different order, or while another is held, compared
  with before (profile lock vs symbol_mutex vs object-file lock)? Before the patch the symbol lookup happened before
  jl_lock_profile_wr; now it can happen after a FAILED attempt to take it or after it was released: confirm it is never called
  with the profile lock held.
- async-signal contexts: when a crash handler prints a backtrace (jl_critical_error -> jlbacktrace -> jl_print_native_codeloc),
  is behaviour identical (those callers pass skipC=0)?
- the Julia side: StackTraces.lookup is public API with methods for Ptr{Cvoid}, UInt (Profile adds one), InterpreterIP. Packages
  extend or call it (search /opt/jl/depot/packages for "StackTraces.lookup" and "lookup(ip" in Revise, JuliaInterpreter,
  Infiltrator, Debugger, Cthulhu, ProfileView/FlameGraphs, Sentry, LoggingExtras, Rollbar, etc. if present). Does adding
  lookup(pointer, skip_c::Bool) and calling lookup(ip, !c_funcs) from stacktrace() break any of them: a package that defines its
  own trace element type and a one-argument lookup method for it, or calls stacktrace with a Vector of something else? Note the
  signature of stacktrace(trace::Vector{<:Union{Base.InterpreterIP,Ptr{Cvoid}}}, c_funcs::Bool=false): which element types can
  reach lookup(ip, ::Bool)? Is a MethodError possible for any element type the signature admits?
- Profile and Test stdlibs: unchanged callers; confirm.
Run a few quick experiments in the patched build if they help (one-liners only).` },
  { key: 'semantics-landability', prompt: `LENS: user-visible behaviour, tests, and whether maintainers would take it.
- Compare the OUTPUT of the two builds on error display, cheaply (each command under 2 s; set JULIA_OBJCACHE=0, --startup-file=no):
  an uncaught error in a script with nested functions and an inlined callee; error("x") at top level with -e; a MethodError; an
  error thrown from a @generated function, from a closure, from a keyword-argument function (kwcall wrappers), from a function
  called through invokelatest and through a @cfunction callback (ccall(:jl_...)/qsort callback), from a Task (TaskFailedException
  with nested backtrace), from code compiled in the session vs code in the system image vs code in a package image; with
  --compile=min (interpreter frames) and with -g2 if it works in this build; stacktrace() vs stacktrace(true);
  Base.catch_stack/current_exceptions display; a StackOverflowError (long backtrace with repeated frames). The printed backtraces must be
  IDENTICAL in the two builds (diff them, ignoring addresses and timing). Report any difference exactly.
- Check that stacktrace(bt) == filter(!from_c, stacktrace(bt, true)) for those backtraces in the patched build, and that
  stacktrace(bt, true) is identical between the two builds.
- Is anything that used to be visible now lost? Example to think through: frames of jlcall wrappers (jfptr_*) and of
  jl_fptr_args/jl_apply were already C frames and filtered. What about a Julia function in an image that has no DWARF line info
  (images built with -g0, or JULIA_DEBUG... stripped images, --strip-metadata / --strip-ir builds of a system image, trimmed
  binaries from juliac): before, its name came from the symbol table and it was shown; is it still shown with skipC?
- Read the commit messages (git log -2 in /opt/jl/wt/pr-st) and AGENTS.md / CONTRIBUTING.md at the repository root: are the
  messages accurate about what the code does (check every claim, e.g. "reading and decompressing the debug sections of
  libjulia-internal")? Is the split into two commits sensible?
- Landability: search upstream history for earlier attempts and maintainers' opinions (git -C /opt/jl/src log --oneline -S'skipC'
  -- src/ base/ ; git log --grep for 'stacktrace' and 'lookup' performance; who removed or stopped using skipC and why: if skipC was
  deliberately abandoned, find the commit and the reason). Is there an open upstream PR or issue about slow first backtraces that this
  overlaps with? Would maintainers prefer a different shape (e.g. a keyword argument, doing the filtering in C, caching lookups)?
  Is the new two-argument StackTraces.lookup method something they would want documented or kept internal (name with underscore)?
- The tests added: are they meaningful (would they fail without the change, or if skipC were broken)? Suggest at most two better
  or additional tests, concretely, in the style of test/stacktraces.jl.` },
]

const SCHEMA = {
  type: 'object',
  properties: {
    lens: { type: 'string' },
    verdict: { type: 'string', enum: ['no_defect_found', 'defect_found', 'behaviour_change_found', 'could_not_check'] },
    findings: { type: 'array', items: { type: 'object', properties: {
      severity: { type: 'string', enum: ['blocker', 'major', 'minor', 'note'] },
      where: { type: 'string' }, problem: { type: 'string' }, evidence: { type: 'string', description: 'command and output, or the code path, that shows it' },
      suggested_fix: { type: 'string' } }, required: ['severity', 'problem', 'evidence'] } },
    checked_and_fine: { type: 'array', items: { type: 'string' }, description: 'things verified to be correct, with how' },
    landability_notes: { type: 'string' },
  },
  required: ['lens', 'verdict', 'findings', 'checked_and_fine'],
}

phase('Review')
const out = await parallel(LENSES.map(l => () => agent(`${CTX}\n\n${l.prompt}`, { label: `review:${l.key}`, phase: 'Review', schema: SCHEMA })))
return out.map((r, i) => r || { lens: LENSES[i].key, verdict: 'could_not_check', findings: [], checked_and_fine: [] })
