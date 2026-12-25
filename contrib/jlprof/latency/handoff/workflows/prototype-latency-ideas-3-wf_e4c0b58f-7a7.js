export const meta = {
  name: 'prototype-latency-ideas-3',
  description: 'Third batch: measure existing patches on the latency suite (TPDE back end, small code model, the fork\'s small fixes, one upstream draft), then review each adversarially',
  phases: [
    { title: 'Prototype', detail: 'one agent per item: port the patch to the nightly commit, build a variant, measure against the base build' },
    { title: 'Review', detail: 'a second agent tries to refute each result' },
  ],
}

const S = '/tmp/claude-0/s/846713419066/scratchpad'
const U = `${S}/understand`

const COMMON = `You are a senior Julia runtime/compiler engineer working on Julia's compile latency.
FIRST read ${S}/proto/README_SHARED.md completely, INCLUDING its later sections ("Second batch", "Variants are overlays now",
"Priority jobs"), and follow it exactly: it explains the shared 4-core machine, the machine lock (/opt/jl/bin/excl; bench.py and
abrun lock by themselves), how to build a patched variant, how to measure, and what to deliver.
The research reports it mentions are in ${U}/ (landscape_*.md); ${U}/prior_work.md is a digest of the user's earlier profiling
session (what was measured there, how, and with which pitfalls).
Julia source for this work: commit fde6b21ac (nightly 1.15.0-DEV.1444) in /opt/jl/src. The user's fork is the remote "fork"
there (https://github.com/Zentrik/julia). Fetch a fork branch BY NAME: git -C /opt/jl/src fetch fork <branch>. Never push, never
open or comment on pull requests, never touch the branches of other sessions on the fork.
This batch measures patches that already exist, on a benchmark suite they were never run on. Port each patch to fde6b21ac
with the smallest possible changes (say exactly what you had to change), build ONE variant, measure with interleaved paired
runs, and report plainly, including null results. Mark every estimate as an estimate.
The machine is heavily shared: waiting 10-30 minutes for the lock is normal. Prepare everything first (port, scripts, variant
files), then use the machine in few steps; read code or write the report while you wait. Do not stop early because of the
waiting: finish the measurements that your conclusions need.`

const TASKS = [
  { name: 'tpde', kind: 'C', title: 'The TPDE back end (fork PRs 1 and 2) on first-call latency',
    brief: `CONTEXT: the user wrote an experimental fast back end for the JIT, fork PR 1 (branch tpde-backend, based on branch tpde-base =
upstream 75dd73d, which is 90 commits before fde6b21ac) with the follow-up fork PR 2 (branch claude/tpde-plt-tail-call, +2 -1,
on top of PR 1). TPDE compiles LLVM IR to machine code 10-20x faster than LLVM's -O0 back end; LLVM's IR passes still run at
the session's level; LLVM compiles the modules TPDE rejects. It is built with USE_TPDE := 1 in Make.user and switched at run time
with JULIA_TPDE=1 (JULIA_TPDE_LOG=1 logs, JULIA_TPDE_DUMP_REJECTED=<dir> keeps rejected modules). Read the PR text first:
cd /home/user/julia && gh api repos/zentrik/julia/pulls/1 --jq .body   (and pulls/2, pulls/9).
PR 1's own numbers (one base-only smoke test, object cache off, LLVM against TPDE): 1.66 / 1.30 s at -O0, 2.58 / 1.42 s at -O1,
3.33 / 2.48 s at -O2; code about as fast as LLVM's at -O0 and 1.2-2.5x slower when both compile -O2 IR. It says "Not done:
measurements on LatencyCorpus". The earlier session measured precompilation of 299 packages (prior_work.md section 2.13): TPDE
for the workers' JIT only -7% wall. NOBODY measured first-call latency on a suite: that is your task.
STEP 1, PORT AND BUILD: git -C /opt/jl/src fetch fork tpde-base tpde-backend claude/tpde-plt-tail-call; take the diff
tpde-base..claude/tpde-plt-tail-call and apply it to a worktree at fde6b21ac (resolve conflicts minimally). Build a C-only
variant "tpde" WITH /opt/jl/patches/membarrier-early.diff (mkvariant, then add USE_TPDE := 1 to the variant's Make.user and
build what deps/tpde.mk needs: it downloads TPDE's source and uses the clang of "make -C deps install-clang"; if a download is
refused by the network, report the exact host and stop with status failed, do not work around it). The system image is
unchanged, so the package caches of /opt/jl/pc/base stay valid at the default level. Check that JULIA_TPDE=0 in this build
behaves like the mb variant (a few benchmarks), then every comparison is the tpde build against ITSELF: JULIA_TPDE=1 against 0
(variant entries with "env").
STEP 2, MEASURE (object cache off, i.e. the @off benchmarks; 3 paired rounds unless stated; report the "first" section, its
compile time, and the "second" section, which shows the run-time cost of TPDE's code):
 a. default level (-O2 IR): ttfx.base_*@off (all 14), ttfx.{plots,data,ad,stats,jump}@off, jit.jit_many_small,
    jit.jit_huge_fn, jit.infer_compiler (must not move), repl.error, repl.help, repl.matrix, stdlib.Test, stdlib.Pkg.
 b. the same base workloads with flags -O1 and -O0 (variant "flags"; the stdlib caches for another level are rebuilt into a
    private pc directory on first use: use /opt/jl/pc/tpde/O1 and /opt/jl/pc/tpde/O0 and say how long priming took). The
    interesting comparison for a future first tier is LLVM at -O2 (today's default) against TPDE at -O1 and at -O0: first
    call AND second call.
 c. precompile.{units,dev,ad,data}@par with JULIA_TPDE=1 for the workers (JIT only; images still by LLVM), private cache
    directories for both arms, 3 paired rounds: wall and CPU seconds.
 d. the share of modules TPDE rejected in (a), by cause, from the log.
 e. one run-time guard: a numeric kernel loop compiled in the session (for example sum of sqrt over 10^8 Float64 and a
    small matrix multiply), TPDE against LLVM at the default level.
Deliver the table and a plain conclusion: what would a first tier with TPDE buy on first calls (with numbers per workload and
the median), and what does its code cost at run time until a second tier replaces it. Mention upstream's tiering branches
only as context (landscape_ttfx.md lists them). TESTS: none required beyond a clean run of test sets "core" (subset is fine)
with JULIA_TPDE=1 if time allows; PR 1 lists what fails.
Your names: variant and worktree "tpde", patch /opt/jl/patches/tpde-on-fde6b21ac.diff, caches under /opt/jl/pc/tpde/.` },

  { name: 'codemodel', kind: 'C', title: 'Small code model for the x86-64 JIT (fork PR 11) on first-call latency',
    brief: `CONTEXT: fork PR 11 (branch claude/jit-small-code-model, +17 -4 in 3 files, based on branch precompile-base = upstream 3d4a0d575,
23 commits before fde6b21ac) makes the x86-64 JIT use the small code model. Read its text: cd /home/user/julia && gh api
repos/zentrik/julia/pulls/11 --jq .body ; review notes: ${U}/pr_11.md ; prior_work.md idea I20. The earlier session measured
it in precompile workers only (JIT -6.6%, instruction selection in the JIT -32%) and at run time (calls from session-compiled
code 17-32% faster). Its effect on first-call latency of a normal session (-O2) was never measured.
STEP 1: git -C /opt/jl/src fetch fork precompile-base claude/jit-small-code-model; apply the diff to a worktree at fde6b21ac;
build a C-only variant "codemodel" WITH /opt/jl/patches/membarrier-early.diff; compare against variant mb
(/opt/jl/wt/mb/usr/bin/julia, pc /opt/jl/pc/base).
STEP 2, MEASURE (paired, at least 5 rounds because the expected effect is a few percent; report first-call compile time and
the second-call section): ttfx.base_*@off (all 14), ttfx.{plots,data,ad,stats}@off, jit.jit_many_small (default and -O0
variants of the benchmark if they exist in the suite), jit.jit_huge_fn, jit.jit_parallel@t1 and @t4, repl.error, repl.matrix,
startup.e0 (30+ rounds; must not move). Also the object cache: does a cache filled by mb hit in codemodel (it should miss:
the code model must be part of the key) and is the cache size similar (ttfx.base_print@cold then @warm)?
GUARDS: the PR's own run-time claim on this build (a call-heavy loop in session-compiled code; calls into the system image),
code size of the JIT output if you can get it (JULIA_OBJCACHE_LOG or the size of a filled cache directory), and memory
layout: does the small code model need all JIT code within 2 GB of the system image and the libraries, and what happens when
it is not (many loaded package images, a 3 GB heap allocated before compiling)? Read how the JIT's memory manager places code
(src/cgmemmgr.cpp, src/jitlayers.cpp) and TEST the far case (allocate a lot, load big package environments such as makie from
/opt/jl/pc/base, then compile and call). A crash or a relocation error here is a blocker for the PR: report it exactly.
TESTS: core (subset), llvmcall, ccall, threads, with the variant.
Your names: variant and worktree "codemodel", patch /opt/jl/patches/codemodel-on-fde6b21ac.diff.` },

  { name: 'forkfixes', kind: 'full', title: 'The fork\'s small precompile fixes (fork PRs 3 to 8 and 12 to 14) on per-environment builds',
    brief: `CONTEXT: the earlier session opened nine small fixes for package precompilation on the fork, each on its own branch based on
branch precompile-base (upstream 3d4a0d575, 23 commits before fde6b21ac): PR 3 claude/aot-skip-release-verifier, PR 4
claude/precompile-worker-overhead, PR 5 claude/macroexpand-skip-flisp, PR 6 claude/staticdata-dedup-hash, PR 7
claude/preferences-blob-types, PR 8 claude/skip-gc-before-image, PR 12 claude/shard-skip-verifier, PR 13 claude/symbol-cache,
PR 14 claude/mv-single-target. Read prior_work.md sections 1.3 and 2.14 (what each measured: profile shares of 0.2-1.1% of a
299-package build; four small packages built 7-25% faster) and the review notes ${U}/pr_NN.md. They were never measured on
complete per-environment builds with a paired design, and never together on the newer nightly.
STEP 1: git -C /opt/jl/src fetch fork precompile-base <each branch>; apply each branch's diff against precompile-base to ONE
worktree at fde6b21ac, in PR order (resolve conflicts minimally; if upstream already contains an equivalent change in the 23
newer commits, say so and skip that PR: check with git log fde6b21ac for the files each PR touches). Keep one patch file per
PR (/opt/jl/patches/forkfixes-prNN.diff). Build ONE --full variant "forkfixes" with all of them.
STEP 2, MEASURE with private cache directories for both arms (base = /opt/jl/build), paired, 3 rounds, alternating order:
precompile.{units,stats,dev,ad,data,plots}@par (wall, CPU seconds, number of images, and the per-package seconds in the
field "packages": report the smallest and the largest packages separately, since the fixes are mostly fixed costs per
image), the same six @serial if time allows (1 round), and precompile.noop.* for those environments (the cost of a
Pkg.precompile() that has nothing to do). Also one round of a large environment (sci or flux) for the best estimate of a big
install. Then GUARDS with the caches each arm built: load.{plots,data} and ttfx.{plots,data}@off (must not get slower), image
sizes (sum of .ji and .so per environment), startup.e0.
If the combined effect is visible (above 3% wall on some environment), attribute it roughly from the per-package data and the
PR notes; do not build one variant per PR.
TESTS: precompile, loading, and Compiler/codegen if it exists in this tree.
Deliver: which PRs applied cleanly, which needed changes, which are obsolete on fde6b21ac; the tables; and for each PR one
line on whether this measurement supports the size the earlier session gave.
Your names: variant and worktree "forkfixes", caches under /opt/jl/pc/forkfixes/.` },

  { name: 'upstream', kind: 'full', title: 'One upstream draft for load time, measured on this suite',
    brief: `CONTEXT: several open upstream pull requests aim at package load time and first calls with warm caches. The ranked list
marks them "follow upstream" with upstream's own numbers; nobody measured them on this suite. Read landscape_loading.md
section 4 and ideas C, D, I, J and landscape_inference.md section 5.3 for what each does and claims: upstream PR 65931
(method activation and validation when images load; a manifest index), upstream PR 65571 (backedges stored in the image),
upstream PR 65829 (inference results reused across sessions), upstream PR 65243 (native code without dlopen).
STEP 1, CHOOSE ONE (20 minutes at most): for each, git -C /opt/jl/src fetch origin pull/<N>/head:pr-<N> (public fetch works),
then check: is it still open (fetch https://github.com/JuliaLang/julia/pull/<N> with your web tool), what is its merge base
with fde6b21ac, how large is it, does it rebase or cherry-pick onto fde6b21ac without real conflicts (try in a scratch
worktree; git operations need no machine lock)? Parts of 65931 have been merging piecewise: check with git log which parts
fde6b21ac already has. Pick the one that (a) applies to fde6b21ac with the least porting and (b) has the largest claimed
effect on load.* or ttfx.*@warm. If none applies without substantial porting, do NOT port: report what blocks each, give
upstream's numbers with their source, and return status negative with that table (that is a useful result).
STEP 2, BUILD AND MEASURE the chosen one: ONE --full variant "upstream" (it has a new system image: its package caches go to
/opt/jl/pc/upstream; prime plots, data, makie and ode once, about 12 minutes of machine time). Paired against base
(/opt/jl/build with /opt/jl/pc/base, which has plots and data; prime makie and ode there only if they are missing, through
bench.py prime with a variants file that names base with pc /opt/jl/pc/base): load.{plots,data,makie,ode} (10 rounds),
load.{plots,makie}.cold (5), ttfx.{plots,data}@warm and @off (5), stdlib.{Pkg,REPL,Test} (10), startup.e0 (30),
repl.prompt (10), and precompile.{units,dev}@par with private caches (3) because image contents change.
Report the sections of each run (startup, load, first, second), image sizes, and whether the gain matches upstream's claim.
TESTS: loading and precompile in the variant (report failures; it is a draft).
Your names: variant and worktree "upstream", patch /opt/jl/patches/upstream-<N>-on-fde6b21ac.diff, caches /opt/jl/pc/upstream/.` },
]

const PROTO_SCHEMA = {
  type: 'object',
  properties: {
    name: { type: 'string' },
    status: { type: 'string', enum: ['works', 'partial', 'negative', 'failed'] },
    one_line: { type: 'string', description: 'what was built and the headline result, one sentence' },
    patches: { type: 'array', items: { type: 'object', properties: { path: { type: 'string' }, what: { type: 'string' }, files_touched: { type: 'array', items: { type: 'string' } }, lines_changed: { type: 'integer' } }, required: ['path', 'what'] } },
    variant_dir: { type: 'string' },
    measurements: { type: 'array', items: { type: 'object', properties: {
      benchmark: { type: 'string' }, metric: { type: 'string' }, base: { type: 'number' }, variant: { type: 'number' }, unit: { type: 'string' },
      change_pct: { type: 'number' }, n: { type: 'integer' }, kind: { type: 'string', enum: ['measured', 'estimate'] }, note: { type: 'string' } },
      required: ['benchmark', 'metric', 'kind'] } },
    guards: { type: 'array', items: { type: 'object', properties: { what: { type: 'string' }, result: { type: 'string' } }, required: ['what', 'result'] } },
    tests: { type: 'array', items: { type: 'object', properties: { set: { type: 'string' }, result: { type: 'string' } }, required: ['set', 'result'] } },
    porting_notes: { type: 'array', items: { type: 'string' }, description: 'what had to change to apply the patch to fde6b21ac' },
    unfinished: { type: 'array', items: { type: 'string' } },
    risks: { type: 'array', items: { type: 'string' } },
    landability: { type: 'object', properties: { score_1_to_5: { type: 'integer' }, reasoning: { type: 'string' }, upstream_overlap: { type: 'string' } }, required: ['score_1_to_5', 'reasoning'] },
    new_ideas: { type: 'array', items: { type: 'string' } },
    report_path: { type: 'string' },
  },
  required: ['name', 'status', 'one_line', 'measurements', 'report_path'],
}

const REVIEW_SCHEMA = {
  type: 'object',
  properties: {
    name: { type: 'string' },
    verdict: { type: 'string', enum: ['confirmed', 'confirmed_smaller', 'not_reproduced', 'incorrect_patch', 'unverified'] },
    headline_recheck: { type: 'object', properties: { benchmark: { type: 'string' }, base: { type: 'number' }, variant: { type: 'number' }, unit: { type: 'string' }, n: { type: 'integer' }, agrees_with_author: { type: 'boolean' } } },
    issues: { type: 'array', items: { type: 'object', properties: { severity: { type: 'string', enum: ['blocker', 'major', 'minor'] }, where: { type: 'string' }, problem: { type: 'string' }, fixed_by_reviewer: { type: 'boolean' } }, required: ['severity', 'problem'] } },
    extra_tests: { type: 'array', items: { type: 'object', properties: { set: { type: 'string' }, result: { type: 'string' } }, required: ['set', 'result'] } },
    recommended_action: { type: 'string', enum: ['open_pr_now', 'open_pr_after_fixes', 'list_as_idea_with_numbers', 'drop'] },
    landability_1_to_5: { type: 'integer' },
    notes: { type: 'string' },
    review_path: { type: 'string' },
  },
  required: ['name', 'verdict', 'issues', 'recommended_action', 'notes'],
}

const results = await pipeline(
  TASKS,
  t => agent(`${COMMON}

YOUR TASK (${t.name}): ${t.title}

${t.brief}

Work directory: ${S}/proto/${t.name}/ (create it). Write ${S}/proto/${t.name}/report.md and return the structured summary.`,
    { label: `proto:${t.name}`, phase: 'Prototype', schema: PROTO_SCHEMA }),
  (r, t) => {
    if (!r) return { name: t.name, proto: null, review: null }
    return agent(`${COMMON}

YOU ARE THE REVIEWER of "${t.name}" (${t.title}). Another agent did the work; your job is to try to REFUTE its result.
Its report: ${S}/proto/${t.name}/report.md. Its structured summary:
${JSON.stringify(r, null, 1)}

The original task given to the author was:
${t.brief}

Review in this order and keep machine time small (about 15 minutes of locked time at most):
1. Numbers: compare every claimed number with the raw result files in the work directory; re-run the headline comparison
   yourself (paired, interleaved) and ONE guard the author did not run.
2. The port: read the patch as applied to fde6b21ac against the original branch diff. Did the port change behaviour, drop a
   hunk, or measure something other than what the pull request does? Were both arms really the same except for the patch
   (same caches, same flags, switch really on: check logs)?
3. Conclusions: does each number support the sentence it is attached to? Name confounders (cache state, a single round,
   order effects, contention recorded in the result rows as psi_cpu_us and steal).
Write your review to ${S}/proto/${t.name}/review.md and return the structured verdict. Default to "unverified" when you could not check something.`,
      { label: `review:${t.name}`, phase: 'Review', schema: REVIEW_SCHEMA })
      .then(v => ({ name: t.name, proto: r, review: v }), e => ({ name: t.name, proto: r, review: null, review_error: String(e && e.message || e) }))
  }
)
return results
