#!/usr/bin/env python3
"""classify.py DB RUN MARKS NFUN [--detail]: attribute the CPU samples inside the mark window to compile steps.

Each sample goes to the deepest frame (closest to the leaf) that matches a rule; rules are ordered, the first matching
rule for a frame wins.  Output: us per function for every step, summing to the total of the window.
A second column gives how much of each step is inside malloc/free and how much in the kernel.
"""
import duckdb, sys, re, collections

R = [  # (group, step, regex)
 # ---- leaf-ish things that must win over what is above them
 ("gc", "garbage collection", r"^(_?jl_gc_collect|ijl_gc_collect|gc_mark_\w+|gc_sweep_\w+|jl_gc_\w*sweep\w*|gc_drain\w*|jl_parallel_gc_\w+)$"),
 # ---- debug registry / unwind registration
 ("register", "zstd: create compression context", r"^ZSTD_createCCtx|^ZSTD_freeCCtx"),
 ("register", "zstd: compress debug copy of object", r"^llvm::compression::zstd::compress"),
 ("register", "eh-frame registration (__register_frame, libunwind)", r"^register_eh_frames|registerEHFrameSectionAllocAction|^__register_frame|_U_dyn_register"),
 ("register", "registerJITObject: symbol table walk, maps, locks", r"^JITDebugInfoRegistry::registerJITObject|^jl_register_jit_object"),
 ("register", "debuginfo plugin: notifyEmitted other", r"^JLDebuginfoPlugin::notifyEmitted"),
 ("link", "debuginfo plugin: object copy + re-parse", r"^JLDebuginfoPlugin::notifyMaterializingWithInfo"),
 # ---- JITLink
 ("link", "JITLink: memory manager allocate", r"JLJITLinkMemoryManager::allocate"),
 ("link", "JITLink: memory manager finalize", r"JLJITLinkMemoryManager::InFlightAlloc::finalize"),
 ("link", "ORC: notifyEmitted/notifyResolved bookkeeping", r"ExecutionSession::OL_notify(Emitted|Resolved)|MaterializationResponsibility::notify(Emitted|Resolved)|JITLinkCtx::notify(Resolved|Finalized)"),
 ("link", "ORC: dependency registration", r"JITLinkCtx::registerDependencies|calculateDepGroups"),
 ("link", "JITLink: external symbol lookup", r"JITLinkCtx::lookup|ExecutionSession::lookup\(.*JITLinkAsync|JITLinkerBase::getExternalSymbolNames"),
 ("link", "JITLink: phase 3 (fixups, copy to memory)", r"JITLinkerBase::linkPhase3"),
 ("link", "JITLink: phase 2 (after allocation)", r"JITLinkerBase::linkPhase2"),
 ("link", "JITLink: phase 1 (prune, eh-frame passes, layout)", r"JITLinkerBase::linkPhase1|^llvm::jitlink::link|LinkGraphLinkingLayer::emit"),
 ("link", "JITLink: destroy linker + graph", r"ELFJITLinker_x86_64::~|JITLinkerBase::~|LinkGraph::~"),
 ("link", "JITLink: build link graph from object", r"^llvm::jitlink::createLinkGraphFromObject"),
 ("link", "linkOutput: symbol renaming, define absolute symbols", r"^JuliaOJIT::linkOutput"),
 # ---- object cache
 ("objcache", "object cache: key hashing (bitcode writer + SHA1)", r"^hashModule$|^ObjCache::hashModule"),
 ("objcache", "object cache: wake writer thread (futex)", r"^ObjCache::enqueue"),
 ("objcache", "object cache: LMDB lookup + checksum", r"^ObjCache::lookup|^ObjCache::beginTxn|^mdb_"),
 # ---- machine code emission
 ("mc", "MC: inline asm parser for the TLS read", r"^llvm::AsmPrinter::emitInlineAsm"),
 ("dwarf", "DWARF: debug info emission (function + module)", r"^llvm::Dwarf(Debug|CompileUnit|Unit|File|StringPool)::|^llvm::DebugHandlerBase::|^llvm::DIE|^llvm::AddressPool|^llvm::MCDwarfLineTable|^llvm::MCGenDwarf|DwarfDebug"),
 ("dwarf", "unwind tables (CFI, .eh_frame) emission", r"^llvm::DwarfCFIException|^llvm::MCDwarfFrameEmitter|emitCFI|MCObjectStreamer::emitFrames|^llvm::EHStreamer"),
 ("mc", "MC: assemble, layout, write ELF object", r"^llvm::MCAssembler::Finish|^llvm::ELFObjectWriter|ELFWriter::"),
 ("mc", "MC: emit function bodies (AsmPrinter)", r"^llvm::X86AsmPrinter::runOnMachineFunction"),
 ("mc", "MC: module finalize, other", r"^llvm::FPPassManager::doFinalization|^llvm::AsmPrinter::doFinalization"),
 ("mc", "MC: module init (sections, MCContext)", r"^llvm::FPPassManager::doInitialization|^llvm::AsmPrinter::doInitialization|^llvm::legacy::PassManagerImpl::doInitialization"),
 # ---- machine passes, in groups
 ("isel", "isel: FastISel (optnone wrapper)", r"^llvm::FastISel::"),
 ("isel", "isel: SelectionDAG build", r"^llvm::SelectionDAGISel::SelectBasicBlock|^llvm::SelectionDAGBuilder::"),
 ("isel", "isel: SelectionDAG combine/legalize/select/schedule", r"^llvm::SelectionDAGISel::CodeGenAndEmitDAG"),
 ("isel", "isel: other (setup, argument lowering, finish)", r"^llvm::SelectionDAGISelLegacy::runOnMachineFunction"),
 ("regalloc", "regalloc: greedy allocator", r"RAGreedyLegacy::runOnMachineFunction"),
 ("regalloc", "regalloc: liveness (LiveVariables, LiveIntervals, SlotIndexes)", r"^llvm::(LiveVariablesWrapperPass|LiveIntervalsWrapperPass|SlotIndexesWrapperPass)::runOnMachineFunction"),
 ("regalloc", "regalloc: coalescer, two-address, PHI elim, rewriter, other", r"(RegisterCoalescerLegacy|TwoAddressInstructionLegacyPass|PHIElimination|VirtRegRewriterLegacy|LiveDebugVariablesWrapperLegacy|SpillPlacementWrapperLegacy|EdgeBundlesWrapperLegacy|LiveStacksWrapperLegacy|LiveRegMatrixWrapperLegacy|VirtRegMapWrapperLegacy|StackSlotColoringLegacy|DetectDeadLanesLegacy|ProcessImplicitDefsLegacy|InitUndefLegacy|RegAllocScoring|MachineLoopInfoWrapperPass|MachineBlockFrequencyInfoWrapperPass|MachineDominatorTreeWrapperPass)::runOnMachineFunction"),
 ("mpass", "machine: pre-RA scheduler", r"MachineSchedulerLegacy::runOnMachineFunction"),
 ("mpass", "machine: prolog/epilog insertion", r"PEILegacy::runOnMachineFunction"),
 ("mpass", "machine: LiveDebugValues + ReachingDefs (BreakFalseDeps)", r"(LiveDebugValuesLegacy|ReachingDefInfoWrapperPass|BreakFalseDepsLegacy)::runOnMachineFunction"),
 ("mpass", "machine: ~90 other passes", r"::runOnMachineFunction\(llvm::MachineFunction&\)|^fixupSetCC|MachineModuleInfo::getOrCreateMachineFunction"),
 ("mpass", "machine: pass wrapper (MachineFunctionPass::runOnFunction)", r"^llvm::MachineFunctionPass::runOnFunction"),
 ("legacypm", "legacy PM: free dead analyses per pass", r"^llvm::PMDataManager::removeDeadPasses|^llvm::PMDataManager::freePass"),
 ("legacypm", "legacy PM: analysis lookup/invalidation per pass", r"^llvm::PMDataManager::(initializeAnalysisImpl|removeNotPreservedAnalysis|recordAvailableAnalysis|verifyPreservedAnalysis)|^llvm::PMTopLevelManager::"),
 ("legacypm", "legacy PM: run loop self (FPPassManager, PrettyStackTrace)", r"^llvm::FPPassManager::runOnFunction|^llvm::FPPassManager::runOnModule|^llvm::legacy::PassManagerImpl::run|^llvm::PrettyStackTraceEntry|^llvm::LPPassManager::runOnFunction|^llvm::timeTraceProfiler|^llvm::getPassTimer"),
 ("irprep", "codegen IR passes (CodeGenPrepare, BPI, DomTree, ...)", r"::runOnFunction\(llvm::Function&\)$|^runImpl\(|^llvm::EliminateUnreachableBlocks"),
 ("mc", "emitter: reset stream, copy object buffer", r"CompilerT<\d+ul>::operator\(\)|^JuliaOJIT::compileModule|^emit$"),
 # ---- IR optimizer
 ("opt", "opt: RemoveJuliaAddrspaces (clones every function)", r"^RemoveJuliaAddrspacesPass::run|^RemoveAddrspacesPass::run|^removeAddrspaces"),
 ("opt", "opt: LowerPTLS", r"^LowerPTLSPass::run"),
 ("opt", "opt: InstCombine", r"^llvm::InstCombinePass::run"),
 ("opt", "opt: EarlyCSE", r"^llvm::EarlyCSEPass::run"),
 ("opt", "opt: GC lowering (LateLowerGC, FinalLowerGC)", r"^(LateLowerGCPass|FinalLowerGCPass)::run"),
 ("opt", "opt: other function passes", r"^llvm::detail::PassModel<llvm::Function,"),
 ("opt", "opt: loop passes", r"^llvm::FunctionToLoopPassAdaptor::run|^llvm::detail::PassModel<llvm::Loop"),
 ("opt", "opt: analysis invalidation", r"^llvm::AnalysisManager<llvm::(Function|Module)>::invalidate|InnerAnalysisManagerProxy"),
 ("opt", "opt: pass instrumentation callbacks (optnone check)", r"OptNoneInstrumentation|PassInstrumentation"),
 ("opt", "opt: function pass manager loop", r"^llvm::PassManager<llvm::Function, llvm::AnalysisManager<llvm::Function>>::run|^llvm::ModuleToFunctionPassAdaptor::run"),
 ("opt", "opt: other module passes", r"^llvm::detail::PassModel<llvm::Module,"),
 ("opt", "opt: module pass manager loop", r"^llvm::PassManager<llvm::Module, llvm::AnalysisManager<llvm::Module>>::run"),
 ("optsetup", "opt: build pass pipeline (createMPM)", r"^createMPM$|^buildPipeline"),
 ("optsetup", "opt: destroy pass pipeline", r"^llvm::PassManager<llvm::Module, llvm::AnalysisManager<llvm::Module>>::~PassManager"),
 ("optsetup", "opt: analysis managers, PassBuilder, instrumentation setup/teardown", r"^NewPM::run"),
 ("opt", "opt: optimizeModule other (decorate_module, ...)", r"^JuliaOJIT::optimizeModule|OptimizerT::operator\(\)"),
 # ---- materialize rest
 ("ctx", "destroy LLVMContext + Module", r"^llvm::LLVMContext::~LLVMContext|^llvm::Module::~Module|^llvm::LLVMContextImpl::~LLVMContextImpl"),
 ("orc", "materialize: other (flags, opt level, ObjCache::get glue)", r"^JLMaterializationUnit::materialize|^ObjCache::get"),
 ("orc", "ORC: lookup, dispatch, query completion", r"^JuliaOJIT::publishCIs|^jl_compile_codeinst_impl|JuliaTaskDispatcher|^llvm::orc::|^dispatch$"),
 # ---- IR generation
 ("irgen", "IR gen: new LLVMContext", r"^llvm::LLVMContext::LLVMContext"),
 ("irgen", "IR gen: new Module (+flags, datalayout)", r"^jl_create_llvm_module"),
 ("irgen", "IR gen: invoke wrapper (gen_invoke_wrapper)", r"^gen_invoke_wrapper"),
 ("irgen", "IR gen: debug-info type cache init (per function)", r"^initialize$|jl_debugcache_t::initialize"),
 ("irgen", "IR gen: function body (emit_function)", r"^emit_function|^jl_emit_code\b|^jl_emit_codeinst\b"),
 ("irgen", "IR gen: addOutput (materialization unit, JD.define)", r"^JuliaOJIT::addOutput|^JLMaterializationUnit::Create"),
 ("irgen", "IR gen: batch driver (jl_emit_codeinsts_to_jit)", r"^jl_emit_codeinsts_to_jit_impl|^jl_add_codeinsts_to_jit|^jl_codegen_output_t"),
 ("infer", "codegen queue in Julia (add_codeinsts_to_jit!)", r"^add_codeinsts_to_jit!"),
 ("infer", "inference + Julia-level optimizer", r"^typeinf_ext_toplevel|^jl_type_infer|^typeinf"),
 ("runtime", "runtime: dispatch, method cache, compile driver", r"^jl_compile_method_very_internal|^_jl_invoke|^ijl_apply_generic|^jl_apply_generic"),
]
RX = [(g, s, re.compile(r)) for g, s, r in R]
ORDER = {s: i for i, (g, s, _) in enumerate(R)}
MALLOC = re.compile(r"^(_int_malloc|_int_free\w*|malloc|free|cfree|realloc|calloc|__libc_(malloc|free|realloc|calloc|memalign)|malloc_consolidate|operator new\w*|operator delete\w*|_int_realloc|sysmalloc|unlink_chunk\w*|tcache_\w+|_int_memalign|posix_memalign|aligned_alloc|_int_free_\w+|__malloc_\w+|systrim\w*|heap_trim|munmap_chunk|free_perturb|alloc_perturb|checked_request2size|_int_malloc_\w+)(\(|$|@)")
memo = {}
def rule(fn):
    r = memo.get(fn, 0)
    if r == 0: r = memo[fn] = next(((g, s) for g, s, rx in RX if rx.search(fn)), None)
    return r

def main():
    db = duckdb.connect(sys.argv[1], read_only=True)
    run = sys.argv[2]; a, b = [int(x) for x in open(sys.argv[3]).read().split()]; N = int(sys.argv[4])
    hz, t0 = db.execute("select hz, t0 from runs where run=?", [run]).fetchone()
    wall = (b - a) / 1e3 / N
    a -= t0; b -= t0
    rows = db.execute("""select s.funcs, s.dsos, x.tid, count(*) from samples x join stacks s on s.run=x.run and s.stack_id=x.stack_id
      where x.run=? and x.kind='cpu' and x.ts>=? and x.ts<? and x.comm='julia' group by all""", [run, a, b]).fetchall()
    main_tid = db.execute("select tid from samples where run=? and kind='cpu' and comm='julia' group by tid order by count(*) desc limit 1", [run]).fetchone()[0]
    step = collections.Counter(); mal = collections.Counter(); ker = collections.Counter(); grp = collections.Counter(); other = collections.Counter(); offmain = 0
    tot = 0
    for funcs, dsos, tid, c in rows:
        if tid != main_tid: offmain += c; continue
        tot += c
        g = s = None
        for f in funcs:
            r = rule(f)
            if r: g, s = r; break
        if s is None:
            g, s = "other", "unattributed"; other[" <- ".join(funcs[:4])[:160]] += c
        step[(g, s)] += c; grp[g] += c
        if dsos and dsos[0] == "[kernel]": ker[(g, s)] += c
        elif any(MALLOC.search(f) for f in funcs[:3]): mal[(g, s)] += c
    us = lambda n: n / hz * 1e6 / N
    print(f"run {run}: window wall {wall:.1f} us/fn; main-thread CPU samples {tot} = {us(tot):.1f} us/fn; other threads {us(offmain):.1f} us/fn")
    print(f"{'us/fn':>8} {'%':>6} {'malloc':>7} {'kernel':>7}  step")
    cur = None
    for (g, s), c in sorted(step.items(), key=lambda kv: ORDER.get(kv[0][1], 999)):
        print(f"{us(c):8.1f} {100*c/tot:5.1f}% {us(mal[(g,s)]):7.1f} {us(ker[(g,s)]):7.1f}  {s}")
    print(f"{us(tot):8.1f} 100.0% {us(sum(mal.values())):7.1f} {us(sum(ker.values())):7.1f}  TOTAL")
    print("\ngroups:")
    for g, c in grp.most_common(): print(f"{us(c):8.1f} {100*c/tot:5.1f}%  {g}")
    if "--detail" in sys.argv:
        print("\nunattributed leafs:")
        for k, c in other.most_common(15): print(f"{us(c):8.1f}  {k}")
main()
