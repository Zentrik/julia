export const meta = {
  name: 'audit-ideas-list',
  description: 'Audit the ranked list of Julia latency ideas against its sources: numbers, upstream status, scores, missing ideas',
  phases: [ { title: 'Audit', detail: 'two auditors check entries that are not being prototyped, plus the earlier-profiling tables, against the source reports' } ],
}

const S = '/tmp/claude-0/s/846713419066/scratchpad'
const L = '/home/user/julia/contrib/jlprof/latency'

const CTX = `You audit a ranked list of ideas for making Julia's compile latency smaller (startup, first REPL prompt, package load,
first call, precompilation). The list is the main deliverable for the user, so every number and status in it must be
traceable to a source. Your job is to find what is WRONG or UNSUPPORTED, not to praise.

Files (read-only; do not edit anything, return findings):
- The list: ${L}/ideas_data.py (entries: idea(key, area, title, win, ease, land, proof, size, status, what, refs); then STATE,
  META and PRIOR) and the generated ${L}/IDEAS.md. The scoring rubric is the docstring at the top of ${L}/ideas.py.
- Sources: ${S}/understand/landscape_{startup,loading,ttfx,llvm,benchmarks,precompile,frontend_runtime,inference}.md (research
  reports with measurements, code pointers and upstream status as of 2026-12-25), ${S}/all_ideas.md (the 82 candidate ideas the
  reports proposed, before condensing to the list), ${S}/understand/prior_work.md (digest of the user's earlier profiling
  session; sections 1, 2.14-2.20, 3, 4), ${S}/understand/pr_NN.md (review notes on fork PRs 1-14).
- Upstream Julia source and history: git clone at /opt/jl/src (commit fde6b21ac, 2026-12-24). Use git log there to check
  whether something merged. For OPEN upstream pull requests and issues you may fetch https://github.com/JuliaLang/julia/pull/N
  or /issues/N with your web tool to confirm state and title; if the web is not reachable say "not checked".
- The user's fork: zentrik/julia (fork PRs 1-17, all open). gh api works for it: gh api repos/zentrik/julia/pulls/N.

Rules: no machine time (this is a shared benchmark machine: reading files, git log and grep only; no builds, no julia runs
longer than a second). Be exact: quote the list's text and the source's text side by side when they disagree. A claim with no
source is a finding. Do not report wording preferences.`

const SKIP = `These entries are being measured by prototypes right now, so do NOT audit their size numbers (only flag a wrong
upstream reference or a wrong description of the mechanism if you see one): lazy-codegen, init-costs, sysimg-prefault,
sysimg-dirty-pages, pkgimage-cow, repl-precompile, repl-blink, repl-in-sysimage, load-gc, load-prefetch, load-io, load-memo,
load-thread, macro-interp, optnone-uninferred, eval-loops, print-one-io, jit-fixed-cost, objcache-lines, concrete-eval-interp,
only-what-ran, chain-priority, serial-overlap, jobserver-wait, spec-signatures, dup-specializations, optlevel-images,
gc-first-touch, source-byte-table, trace-uninferred.`

const PARTS = [
  { key: 'startup-repl-load-firstcall', prompt: `YOUR PART: every entry whose area is "startup", "REPL", "load" or "first call".
${SKIP}
For each remaining entry of your areas (for example membarrier, stacktrace-lookup, fewer-relocs, clean-ci-pages, pkg-mode,
edge-walk, upstream-65931, upstream-65571, jll-lazy, inference-cache, objcache-compress, small-code-model, tiering, link-cached,
and any other not in the skip list):
1. Numbers: find the source of each number in "size" and "what". Verdict per number: supported (cite file and section),
   misquoted (give the correct number), or unsupported.
2. Upstream references in "status" and "refs": does the PR or issue exist with that number, is its state what the entry says
   (open, draft, merged, closed), is it about what the entry says?
3. Scores: apply the rubric in ideas.py literally. Propose a correction only where the entry's own evidence contradicts its
   score (for example win 4 claimed for a 2% effect), with the reasoning.
4. Proof letter: A needs a patch measured in this project, B a measurement upstream or in the earlier session, C an upper bound
   or stand-in measured here, D an estimate. Flag letters that are too generous.
Then COMPLETENESS for your areas: go through ${S}/all_ideas.md and the "ideas" sections of landscape_startup.md,
landscape_loading.md, landscape_ttfx.md and landscape_benchmarks.md. List candidate ideas with real evidence that have NO entry
in the list (not merged into another entry either), each with: the source, its measured or estimated size, and why it deserves
an entry or why leaving it out is right. Also list any two entries that are really the same idea.` },
  { key: 'precompile-compiler-frontend-prior', prompt: `YOUR PART: every entry whose area is "precompile", "compiler" or "front end", AND the PRIOR tables at the end of
ideas_data.py.
${SKIP}
For each remaining entry of your areas (for example opt-builds, image-objcache, image-early, share-identical, compile-once,
objcache-key, throw-optnone, tpde, small-fixes, inference-micro, lowering-micro, and any other not in the skip list):
1. Numbers: find the source of each number in "size" and "what". Verdict per number: supported (cite file and section),
   misquoted (give the correct number), or unsupported.
2. Upstream references in "status" and "refs": does the PR or issue exist with that number, is its state what the entry says,
   is it about what the entry says? Fork PR numbers: check with gh api that the PR is what the entry says.
3. Scores: apply the rubric in ideas.py literally. Propose a correction only where the entry's own evidence contradicts its
   score, with the reasoning. Note that "win" is the size where the idea applies (for precompile ideas: share of precompile
   wall or CPU time).
4. Proof letter: flag letters that are too generous.
PRIOR tables (the dict PRIOR in ideas_data.py: "Where a 299-package precompile spends its time", "How the cost is spread",
"What it led to on the fork", "Tested and ruled out"): check EVERY cell against ${S}/understand/prior_work.md (sections 1.2-1.4,
2.2, 2.5-2.8, 2.14-2.19, 3) and, for the fork PR rows, against the PR titles from gh api. Report each cell that is wrong,
imprecise in a way that changes its meaning, or unsupported, with the correct text.
Then COMPLETENESS for your areas: go through ${S}/all_ideas.md, the "ideas" sections of landscape_precompile.md, landscape_llvm.md,
landscape_inference.md and landscape_frontend_runtime.md, and section 4 ("Open leads") of prior_work.md. List candidate ideas
with real evidence that have NO entry in the list (not merged into another entry either), each with: the source, its measured
or estimated size, and why it deserves an entry or why leaving it out is right. Also list any two entries that are really the
same idea.` },
]

const SCHEMA = {
  type: 'object',
  properties: {
    part: { type: 'string' },
    entry_findings: { type: 'array', items: { type: 'object', properties: {
      key: { type: 'string' },
      kind: { type: 'string', enum: ['number_misquoted', 'number_unsupported', 'upstream_ref_wrong', 'score_inconsistent', 'proof_too_generous', 'mechanism_wrong', 'status_outdated', 'other'] },
      list_text: { type: 'string', description: 'the text in the list that is wrong' },
      source_text: { type: 'string', description: 'what the source says, with file and section' },
      correction: { type: 'string', description: 'the exact replacement text or score' },
      confidence: { type: 'string', enum: ['high', 'medium', 'low'] } }, required: ['key', 'kind', 'list_text', 'correction', 'confidence'] } },
    prior_table_findings: { type: 'array', items: { type: 'object', properties: {
      table: { type: 'string' }, cell: { type: 'string' }, problem: { type: 'string' }, correction: { type: 'string' }, source: { type: 'string' } }, required: ['table', 'cell', 'problem', 'correction'] } },
    missing_ideas: { type: 'array', items: { type: 'object', properties: {
      title: { type: 'string' }, area: { type: 'string' }, source: { type: 'string' }, size: { type: 'string' }, evidence_kind: { type: 'string', enum: ['A', 'B', 'C', 'D'] },
      suggested_scores: { type: 'string', description: 'win/ease/land with one line of reasoning' }, verdict: { type: 'string', enum: ['add', 'leave_out'] }, why: { type: 'string' } }, required: ['title', 'source', 'verdict', 'why'] } },
    duplicates: { type: 'array', items: { type: 'string' } },
    entries_checked_ok: { type: 'array', items: { type: 'string' }, description: 'keys whose numbers, references and scores all checked out' },
    not_checked: { type: 'array', items: { type: 'string' } },
  },
  required: ['part', 'entry_findings', 'missing_ideas', 'entries_checked_ok'],
}

phase('Audit')
const out = await parallel(PARTS.map(p => () => agent(`${CTX}\n\n${p.prompt}`, { label: `audit:${p.key}`, phase: 'Audit', schema: SCHEMA })))
return out.map((r, i) => r || { part: PARTS[i].key, entry_findings: [], missing_ideas: [], entries_checked_ok: [], not_checked: ['agent failed'] })
