#!/usr/bin/env python3
"""Inclusive CPU time of loader functions in the profiled baseline loads (eBPF samples). usage: incl.py DB RUN..."""
import duckdb, re, sys, collections
db = duckdb.connect(sys.argv[1], read_only=True)
PAT = [
 ("__require (whole load)", r"^__require$"),
 ("_require_search_from_serialized", r"_require_search_from_serialized"),
 ("_include_from_serialized", r"_include_from_serialized"),
 ("  jl_restore (C image restore)", r"^(ijl_restore_package_image_from_file|ijl_restore_incremental)$"),
 ("  insert_backedges (typeinf world)", r"^insert_backedges"),
 ("  register_restored_modules", r"register_restored_modules"),
 ("  run_module_init (__init__)", r"^run_module_init|jl_module_run_initializer"),
 ("_tryrequire_from_serialized", r"_tryrequire_from_serialized"),
 ("stale_cachefile", r"stale_cachefile"),
 ("  parse_cache_header (any)", r"parse_cache_header"),
 ("  srctext_files", r"srctext_files"),
 ("  read_module_list", r"read_module_list"),
 ("  any_includes_stale", r"any_includes_stale"),
 ("  stale_prefs/get_preferences", r"stale_prefs|get_preferences|get_compiletime_preferences"),
 ("  isvalid/read_cache_header", r"read_cache_header|isvalid_cache_header"),
 ("identify_package*", r"^#?identify_package"),
 ("locate_package*", r"^#?locate_package"),
 ("entry_point_and_project_file", r"entry_point_and_project_file"),
 ("implicit_manifest_*", r"implicit_manifest|implicit_project"),
 ("explicit_manifest_* / manifest_deps_get", r"explicit_manifest|manifest_deps_get|manifest_uuid|explicit_project"),
 ("insert_extension_triggers", r"insert_extension_triggers"),
 ("run_extension_callbacks", r"run_extension_callbacks"),
 ("run_package_callbacks", r"run_package_callbacks"),
 ("cachefile candidates / find_all_in_cache_path", r"cachefile_candidates|find_all_in_cache_path|lazy_cachefile|cache_file_entry"),
 ("parsed_toml / TOML", r"parsed_toml|^#?parse!?$|TOML|get_updated_dict"),
 ("stat/isfile (Julia)", r"^(stat|isfile|isfile_casesensitive|isaccessiblefile|ispath|isdir|mtime|realpath|samefile)$"),
 ("open/close/read IOStream (Julia)", r"^(#?open#?\d*|close|read|read!|seek|position|seekstart|skip|eof|unsafe_read|readbytes!|filesize)$"),
 ("lock_cachefile / cachefile locks", r"lock_cachefile|keep_cachefile_lock|cachefile_needs_lock|trymkpidlock|flock"),
 ("GC: _jl_gc_collect", r"^_jl_gc_collect$"),
 ("GC: gc_mark_* (mark)", r"^(gc_mark_and_steal|gc_mark_loop\w*|gc_mark_outrefs)$"),
 ("GC: sweep", r"^(gc_sweep\w*|sweep_\w+|gc_sweep_pool\w*)$"),
 ("maybe_collect", r"^maybe_collect$"),
]
PAT = [(n, re.compile(r)) for n, r in PAT]
for run in sys.argv[2:]:
    hz, t0 = db.execute("SELECT hz, t0 FROM runs WHERE run=?", [run]).fetchone()
    st = {i: f for i, f in db.execute("SELECT stack_id, funcs FROM stacks WHERE run=?", [run]).fetchall()}
    hit = {i: [any(p.search(fn) for fn in f) for _, p in PAT] for i, f in st.items()}
    tot = 0; acc = [0] * len(PAT)
    for (sid,) in db.execute("SELECT stack_id FROM samples WHERE run=? AND kind='cpu'", [run]).fetchall():
        tot += 1
        h = hit.get(sid)
        if h is None: continue
        for k, x in enumerate(h):
            if x: acc[k] += 1
    print(f"== {run}: {tot} CPU samples at {hz} Hz = {tot/hz:.3f} s")
    for (n, _), a in zip(PAT, acc):
        if a: print(f"  {a/hz*1e3:8.1f} ms {100*a/tot:5.1f}%  {n}")
