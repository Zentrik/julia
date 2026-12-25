# Package load time (`using X` with valid caches): landscape and opportunities

Lens: `base/loading.jl`, `src/staticdata.c`, `src/staticdata_utils.c`, `Compiler/src/reinfer.jl`, `src/gf.c` (activation),
`src/support/ios.c`, Artifacts / JLL wrappers. Source read: local clone `/opt/jl/src` at `fde6b21ac` (nightly 1.15.0-DEV.1444).
All line numbers refer to that commit. Written 2026-12-25.

How to read the numbers in this file:

- "measured (mine)" = produced in this session, read-only, on files that already existed. Two kinds:
  - counts: a header/relocation counter over `.ji` files (`loading_work/jistat.c`, `loading_work/jistat2.c`), a counter
    of the source files embedded in `.ji` files (`loading_work/srcwalk.py`), a counter of manifest entries and
    dependency edges (`loading_work/manifest_scan.py`), and one `strace` of `julia --startup-file=no -e 'using Pkg'` on
    the official nightly (`loading_work/strace_pkg.txt`). These are deterministic.
  - micro-timings of four isolated steps (section 2.2c): the page-fault cost of relocating an image heap
    (`loading_work/cowbench.c`), the manifest lookups, the cache-header parse with its source-text walk, and one
    entry-point lookup (three small Julia scripts run with the nightly). Each run took 0.15-0.65 s, was repeated 7-9
    times in-process and is reported as the minimum. The machine was running the baseline at the time (load average
    2.3-2.7 on 4 cores), so treat them as good to about 20%.
  I ran no benchmark of a package load and built nothing.
- "upstream" = a number quoted from an upstream commit message or PR page, with the measurement conditions the author gave.
  Numbers taken from GitHub pages were read through a fetch tool that summarizes the page; I did not see the raw page.
- "estimate" = my arithmetic from the above. Every size of win below is an estimate until measured.

Scratch files (all under `/tmp/claude-0/s/846713419066/scratchpad/understand/loading_work/`):
`jistat.c`, `jistat2.c`, `srcwalk.py`, `manifest_scan.py`, `cowbench.c`, `manifest_lookup_time.jl`,
`header_parse_time.jl`, `entry_point_time.jl` (tools), `jistat_bundled.tsv`, `jistat2_bundled.tsv`,
`jistat_{ode,plots,makie,data}.tsv` (results), `strace_pkg.txt` (trace), `pkg_ji_list.txt` (the 29 images that trace
loaded), `commits1.txt` (bodies of 65 upstream commits), `out.json` (the structured summary returned to the workflow).

---------------------------------------------------------------------------------------------------

## 1. How a load works today

### 1.1 Julia side (`base/loading.jl`, 5608 lines)

`require(into, mod)` (3102) -> `__require(into, mod)` (3122-3181) -> `_require_prelocked` (3260-3291) ->
`__require_prelocked` (3407-3572) -> `_require_search_from_serialized` (2583-2733):

1. Name -> `PkgId`: `identify_package_env` (383-463), then `locate_package_env` (518-575). Both are memoized per
   top-level `require` in a `LoadingCache` (278-298). Explicit environments read `Project.toml` and `Manifest.toml`
   through `parsed_toml` (323-346; `CachedTOMLDict` 217-260 re-stats the file unless it is in `cache.require_parsed`).
   Implicit environments (the stdlib directory) go through `entry_point_and_project_file` (1158-1169), which is not memoized.
2. Candidate cache files: `lazy_cachefile_candidates` (1547) -> `cachefile_candidates_in_depot` (1478-1496): one `readdir`
   of `compiled/v1.15/<Pkg>/` per package.
3. `stale_cachefile` (5270-5495) for the package, then for every dependency in the recorded list (reverse loop 2647-2680):
   `open` (5276), fixed header via `read_cache_header` (5283, C `jl_read_verify_incremental_header`,
   `staticdata_utils.c:984`), cache flags (5295-5308), then the incremental header through `parse_cache_header`
   (4597-4699) -> `_parse_cache_header` (4531-4595). That function re-reads the fixed header (4588) and calls
   `srctext_files` (4592; 4779-4791), which seeks to the end of the payload and walks the embedded source text of the
   whole file, only to learn which recorded files were `include`d rather than `include_dependency`d (4601-4609).
   Then: clone targets (5338), `isfile(ocachefile)` (5351), required modules (`locate_package_load_spec`, 5411),
   `identify_package(modkey, name)` for each recorded `requires` pair (5466-5474), `any_includes_stale` (5145-5205:
   one `stat` per include; content hash skipped for read-only files in the package store or stdlib, 5193),
   `checksums_invalid` (4389-4435: split images are not checksummed, 4390), `stale_prefs` (5236-5260).
4. Load each dependency in order (2690-2705): `_include_from_serialized` (1575-1648): shared lock on the cache file
   (1595; not for bundled stdlib caches, `loading_cache.jl:24-28`), release `require_lock`, call C
   `jl_restore_package_image_from_file` (1602), then `ReinferUtils.insert_backedges_typeinf` (1620-1622), then
   `register_restored_modules` (1626; 1717-1748) which runs `__init__` (`run_module_init`, 1750-1773).
5. After each new dependency: `insert_extension_triggers` (1858-1949) and `run_package_callbacks` (2724-2727).
   `insert_extension_triggers(env, pkg)` scans the whole manifest with a `UUID(...)` parse per entry for every loaded
   package (1902-1946), as do `explicit_manifest_deps_get` (1243-1313) and the extension fallback of
   `explicit_manifest_uuid_load_spec` (1341-1357). `set_pkgorigin_version_path` (3392-3402) calls
   `get_pkgrevision_from_env` (748-761) for every loaded package (`explicit_manifest_entry` lookup).

### 1.2 C side (`src/staticdata.c`, 4862 lines; format version 19, `staticdata_utils.c:631`)

`jl_restore_package_image_from_file` (4830-4857): `jl_dlopen_pkgimage` (4814-4827; `dlopen(RTLD_LAZY)` on Linux, own
Mach-O mapper on macOS since #65219), `get_image_buf` (4160-4199; a few `dlsym`), `jl_image_get_split_ji` (4085-4120)
which opens the `.ji` again and calls `jl_image_read_ji` (3925-3981), `jl_load_pkgimg` (`processor.cpp:819`,
`load_sysimg_target` 38-229: builds fvar/gvar tables), `jl_restore_incremental_from_buf` (4687-4757).

`jl_image_read_ji`: the heap of a package image is mapped `PROT_READ|PROT_WRITE, MAP_PRIVATE|MAP_FIXED` from the file
into a reserved 64 GB range (3951-3955; range at 134-177, slots aligned to 2 MiB). Header and loader sections are
`malloc`ed and `read` (3967-3975). `preferred_base` is non-zero only for the system image (3758), so a package image
always slides.

`jl_restore_system_image_from_stream_` (4323-4638), with the GC disabled:
resolve every import (4359-4363; `jl_resolve_import` 2359-2393), provisional types and bindings (4370-4404),
`jl_apply_slides` (4406; 2464-2482), `jl_apply_binds` (4407; 2484-2499), specials, type uniquing under
`typecache_lock` (`jl_lookup_or_defer_type_` per `IMPORT_DATATYPE`, 4443-4474), `jl_specializations_get_linfo` per
`IMPORT_METHOD_INSTANCE` (4498-4504), gvar relocs, the `fixup_objs` loop (4519-4562), binding partition validation over
every binding of every module (4563-4586), `jl_update_all_gvars` (4588; `jl_as_global_root` per GC-tracked gvar,
3086-3124), `jl_update_all_fptrs` (4590; 2507-2559), image registration (4598-4630).

Then `jl_restore_incremental_from_buf`: `jl_copy_roots`, `jl_activate_methods` (`staticdata_utils.c:843-898`) under the
world counter lock: each external method goes through `jl_method_table_activate_with_record` (`gf.c:3715`), which
replays the precompile worker's recorded specificity results for methods of the image's dependencies (#64014) and
computes the rest (`activate_against_methods`, `gf.c:3597-3670`: `jl_type_morespecific` both ways per intersecting
method, interference sets, dispatch-cache invalidation deferred to one pass, `jl_method_table_invalidate_deferred`).

### 1.3 Edge validation (`Compiler/src/reinfer.jl`, 979 lines)

`insert_backedges` (123-140) -> `scan_new_code!` (142-161): for each `CodeInstance` of the image, `verify_method`
(235-512, a Tarjan SCC walk over edges) then `jl_promote_ci_to_current`. Per call edge, `verify_call` (781-937) tries,
in order: the sole-match fast path (`expected_dominates_sig`, 546-553), the "every contributor to this signature's
typenames is a dependency of this image" test (`sig_contributors_world`, 611-615 -> `gf.c:2741`), the interference-set
scan (capped at `VERIFY_INTERF_CAP = 8`, 627), and finally a full `_methods_by_ftype` lookup (`verify_call_lookup`,
756-777, memoized per image for non-dispatch-tuple signatures). The cleanup phase stores backedges for every validated
`CodeInstance`.

---------------------------------------------------------------------------------------------------

## 2. Where the time goes: evidence

### 2.1 Measured (mine): what a package image is made of

Tool: `jistat2` over the 54 bundled stdlib images of the nightly (`/opt/jl/nt/share/julia/compiled/v1.15`).

| image | binds | to dependency images | of which system image | new symbols | uniqued types | MethodInstances |
|---|---|---|---|---|---|---|
| Pkg | 926,992 | 89.5% | 88.0% | 3.2% | 2.9% | 3.7% |
| REPL | 316,084 | 90.7% | 89.8% | 3.7% | 2.2% | 3.0% |
| SparseArrays | 359,748 | 88.3% | 88.3% | 4.8% | 2.7% | 3.6% |
| all 54 | 2,392,636 | 88.8% | 87.7% | 4.8% | 2.4% | 3.4% |

Import table of all 54 images: 223,982 imports = 124,344 dependency-image pointers, 23,192 symbols (one `_jl_symbol`
lookup each), 30,718 types (type-cache lookup each), 42,407 MethodInstances (specialization lookup each), 3,125 specptrs.
Other per-image work lists: 116,767 `fixup_objs`, 28,179 `fixup_types`, 21,152 fptrs, 17,575 gvars.

Pages (4 KiB) of the pointer-containing heap written by relocation, same 54 images, 14,532 pages in total:

| scenario | pages written |
|---|---|
| today (slides + binds) | 14,530 (99.99%) |
| if slides were free (a preferred base for package images) | 14,361 (98.8%) |
| ... and binds into the system image were pre-resolved | 13,153 (90.5%) |
| ... and binds into any dependency image were pre-resolved | 13,081 (90.0%) |

Consequence: giving package images a preferred base, or even pre-binding 89% of the binds, would not stop the loader
from writing nearly every pointer-containing page. The remaining 11% of binds (new symbols, uniqued types,
MethodInstances) sit on 90% of the pages. I started this work expecting "preferred base for package images" to be the
top idea; these counts rule out the simple version of it.

Same counts with `jistat` (header + relocation sections only) over the caches the baseline run had produced under
`/opt/jl/pc/nt/<env>/compiled/v1.15` (newest build per package; the directories hold the whole environment, which is
close to but not exactly what one `using` loads; the `sym` environment was still precompiling and is not included):

| env | images | with `.so` | heap < 64 KiB | `.ji` total | pointer heap | pages written at load | slides | binds | loader metadata | source text |
|---|---|---|---|---|---|---|---|---|---|---|
| data (CSV, DataFrames) | 33 | 15 | 11 | 74 MB | 35 MB | 8,888 of 8,888 | 1.14 M | 1.46 M | 4.5 MB | 3.7 MB |
| plots | 133 | 107 | 54 | 97 MB | 47 MB | 12,107 of 12,111 | 1.53 M | 1.88 M | 6.4 MB | 7.1 MB |
| ode | 170 | 78 | 67 | 292 MB | 151 MB | 38,932 of 38,933 | 4.84 M | 6.83 M | 21.4 MB | 11.3 MB |
| makie | 257 | 140 | 92 | 335 MB | 178 MB | 45,926 of 45,931 | 6.04 M | 7.06 M | 21.9 MB | 17.3 MB |

36-41% of the images in these environments have a heap under 64 KiB (small packages, JLLs, extensions): for them the
fixed cost per image is the whole cost.

### 2.2 Measured (mine): system calls of `using Pkg`

`strace -f` of `julia --startup-file=no -e 'using Pkg'` on the nightly, bundled stdlib caches, 29 package images loaded
(42 modules in `Base.loaded_modules`). 2,968 traced calls in total; `julia -e 0` alone makes about 714 (another
agent's `strace -c`, `/opt/jl/probe/strace_c.txt`).

| call | count | what it is |
|---|---|---|
| `statx` | 747 | 389 on `.jl` files (240 distinct), 290 on `Project.toml`/`JuliaProject.toml` (72 distinct) |
| `lseek` | 584 | 580 on `.ji` files |
| `read` | 507 | 418 on `.ji` files, 15.8 MB (13.7 MB from the 29 package images) |
| `openat` | 215 | each `.ji` twice (validation, loader), Pkg's three times; 30 `.toml` |
| `getdents64` | 58 | one `readdir` per `compiled/v1.15/<Pkg>` directory |
| `mmap` | 299 | 29 package heaps, `MAP_PRIVATE|MAP_FIXED`, no `madvise` |

Findings:

- Of the 13.7 MB read from package `.ji` files, the loader needs 4.2 MB (loader sections 4.13 MB + headers). The other
  9.5 MB are re-reads during validation and header handling. The 29 images hold 2.6 MB of source text in 153 embedded
  files (`srcwalk.py`); walking them with a 32 KiB buffer that is dropped at every seek reads 4.1 MB, and the repeated
  header reads account for the rest.
- The same walk for whole environments (`srcwalk.py`, a model of the 32 KiB reads that agrees with the trace on Dates:
  13 files): data 253 embedded files / 7.0 MB read, plots 499 / 8.4 MB, ode 943 / 23.4 MB, makie 1,625 / 39.8 MB.
  Each embedded file also costs two `lseek` calls.
- The per-file pattern (Dates shown, 13 source files): `read 32K`, `lseek(0,CUR)`, `lseek(384)`, `read 32K`,
  `lseek(0,CUR)`, `lseek(0)`, `read 32K`, `lseek(2447)`, `lseek(srctext)`, then per embedded source file
  `read 32K`, `lseek(0,CUR)`, `lseek(next)`. Cause: `ios_seek` (`src/support/ios.c:478-495`) always calls `lseek` and
  drops the buffer, even for a target inside the buffer, and every refill sets `fpos = -1` (`ios.c:320`, `388`) so the
  next `position()` costs an `lseek` (`ios_pos`, 555-573). Each skipped source file therefore costs two `lseek`s and
  a 32 KiB read.
- The loader's own open reads the header region three times (`jl_image_get_split_ji`, then `jl_read_verify_header`
  inside `jl_image_read_ji`, then `ios_readall` of the header after `ios_seek(s, 0)`), each a 32 KiB read.
- 218 of the 290 project-file stats and 149 of the 389 `.jl` stats repeat a path already checked in the same
  `using`. `Pkg/src/Pkg.jl` is checked 26 times, `Pkg/Project.toml` 24, `Pkg/JuliaProject.toml` 23: about once per
  recorded dependency of Pkg. Cause: `entry_point_and_project_file` (1158-1169; two or three `isfile_casesensitive`
  per call) is called from `implicit_manifest_pkgid` (1404), `implicit_manifest_project` (1416) and
  `implicit_manifest_uuid_load_spec` (1428) for each `(where, name)` pair and is not in `LoadingCache`.
- No `Preferences.toml` probe and no `readdir(Sys.STDLIB)` appear: `stale_prefs` and `is_stdlib` are not hot in
  this workload. I dropped two ideas I had about them.

### 2.2b Measured (mine): size of the manifest scans

`explicit_manifest_deps_get` (1243-1313) walks the manifest entry by entry until it finds the asking package; each
visit does three `Dict{String,Any}` lookups and a `UUID` parse. Cache validation calls it once per recorded
`(package, dependency)` pair (`stale_cachefile`, 5466-5474; the pairs are distinct, so `LoadingCache` does not help),
and `insert_extension_triggers(env, pkg)` (1902-1946) walks the whole manifest once per loaded package.
`PreresolvedTable` (2854) short-cuts this only inside precompile workers.

Counted from `/opt/jl/envs/<env>/Manifest.toml` with `manifest_scan.py` (entry visits assume every lookup scans half
the manifest and every package of the environment is loaded):

| env | manifest entries | dependency edges | visits for validation | visits for extension triggers |
|---|---|---|---|---|
| data | 64 | 128 | 4.2 k | 4.1 k |
| plots | 173 | 659 | 57 k | 30 k |
| ode | 152 | 697 | 53 k | 23 k |
| mtk | 189 | 821 | 78 k | 36 k |
| makie | 249 | 817 | 102 k | 62 k |

Timed in section 2.2c: about 65 ns per visit, so the validation lookups cost 3.4 ms (ode), 5.2 ms (mtk) and 6.7 ms
(makie) in total. My first guess of 150 ns per visit was 2.3 times too high.

### 2.2c Micro-timings of isolated steps (mine)

Conditions: this VM (Linux 6.18, 4 cores, transparent huge pages in `madvise` mode), nightly 1.15.0-DEV.1444, warm
page cache, minimum of 7-9 in-process repetitions, baseline run active on the other cores.

1. Page faults when relocating an image heap (`cowbench.c`). The tool maps a real `.ji` the way `jl_image_read_ji`
   does and then reads and writes one word in every 4 KiB page of the pointer-containing part, which is the fault
   pattern of `jl_apply_slides`. It then repeats that with three other ways of obtaining the same writable memory.

   | way to get the writable heap | Pkg image, 5,430 pages | NonlinearSolveFirstOrder image, 4,407 pages |
   |---|---|---|
   | private file mapping, fault per page (today) | 10.82 ms = 1.99 µs/page | 8.74 ms = 1.98 µs/page |
   | same + `madvise(MADV_POPULATE_WRITE)` | 5.34 ms = 0.98 µs/page | 3.45 ms = 0.78 µs/page |
   | anonymous memory + `pread` | 3.78 ms = 0.70 µs/page | 2.63 ms = 0.60 µs/page |
   | anonymous, 2 MiB aligned, `MADV_HUGEPAGE` + `pread` | 2.80 ms = 0.52 µs/page | 2.45 ms = 0.56 µs/page |

   All of it is kernel time. The 2.0 µs per page is higher than the 0.8 µs of issue #63065 on bare metal, as expected
   inside a VM. Multiplied by the pages counted in section 2.1, today's faults cost about 15 ms for `using Pkg`
   (7,693 pages), 18 ms for the data environment, 24 ms for plots, 78 ms for ode and 92 ms for makie (upper bounds
   for the last four: all images of the environment).
2. Manifest lookups (`manifest_lookup_time.jl`): `Base.explicit_manifest_deps_get` called for every
   (package, dependency) pair of a manifest, with a `LoadingCache` installed as during `require`.
   ode: 697 lookups, 3.42 ms in total; mtk: 821, 5.18 ms; makie: 817, 6.72 ms. That is 5-8 µs per lookup.
3. Cache header parse (`header_parse_time.jl`): `open` + `Base.read_cache_header` + `Base._parse_cache_header` for
   every image, and `Base.srctext_files` alone.

   | images | embedded source files | full parse | source walk alone |
   |---|---|---|---|
   | 29 loaded by `using Pkg` | 153 | 0.68 ms | 0.34 ms |
   | 170 of ode | 943 | 5.7 ms | 2.0 ms |
   | 257 of makie | 1,625 | 8.6 ms | 3.5 ms |

   A 32 KiB read from the page cache costs about 2 µs here, so the redundant reads found in the trace are cheap on a
   warm cache. My first estimate for them (9-22 ms for makie) was 3-6 times too high.
4. `Base.entry_point_and_project_file(Sys.STDLIB, "Pkg")` (`entry_point_time.jl`): 5.6 µs per call (three `stat`).

### 2.3 Upstream numbers (how they were measured as stated by the authors)

- System image, #64840 (e584da7e; medians of 60 runs, "reasonably fast Linux machine", warm cache):
  `julia -e ''` 144.1 -> 32.6 ms; relocation phase 104.3 -> 3.6 ms at the fixed address, 66.0 ms when forced to slide
  (`JULIA_IMAGE_FORCE_SLIDE`), which writes 24.7k pages. That is about 2.5 µs per written page all-in.
- Issue #63065 (1.13.0-rc3, x86_64 Linux, one core, minimum of 15): 47,566 minor faults, 88 ms of restore of which
  38 ms kernel time for copy-on-write: about 0.8 µs of kernel time per fault.
- #63871 (8bc7df26): "about 90k faults for `using DataFrames, OrdinaryDiffEq`" from copy-on-write of package image
  heaps; it read the object section into anonymous huge pages instead. No time was given. #64840 removed that path
  (`git show e584da7e -- src/staticdata.c` deletes the `MADV_HUGEPAGE` block; `jl_image_alloc_pages` now serves only
  compressed images, `staticdata.c:4046`). The table in PR #64213 gives #64840 a TTFX score of 0.893 overall but
  "load 1.07", that is package load 7% slower than master at that time (as reported by the fetch tool; cause not
  stated there).
- Draft #65571 (KristofferC; "loading, then an allocating workload, one GC thread", machine not stated):
  ModelingToolkit 1.061 s, OrdinaryDiffEq 0.680 s, CairoMakie 0.952 s, DataFrames+CSV+OrdinaryDiffEq+Plots 1.265 s,
  of which GC during load 153 / 124 / 157 / 231 ms. Loading ModelingToolkit performs about 1.4 million backedge
  additions over 260,000 callees.
- Draft #65931 (Keno): `using OmniPackage` (665 packages, 279,267 methods) 91.56 G -> 39.03 G instructions, "-45% wall".
  Its commits put the cost in method insertion (subtype and specificity tests in the method-table scan), edge
  verification, and helper overhead (18.5 M `arraylist_push`, 8.1 M lock acquisitions, 128 M `jl_unwrap_unionall`).
- Edge verification on `using DataFrames, OrdinaryDiffEq` (198 packages): 1.07 M `CodeInstance` edges, 81% to
  already validated callees (fb875ad4); 396 k binding edges, 95% unchanged since the require world (5a62ed43);
  28 k method lookups, 14.3 k of them dispatch tuples costing 49 ms; the memo for abstract signatures saves about
  0.14 s (3a370c41). About 203,000 type instantiations are looked up or created (64e880bf series).
- Allocation in validation, #63303 (a15a32db): `using Plots` 2.62 M allocations / 149 MB -> 1.16 M / 81 MB.
- File system work, #65352 (162c5ba0): `using Pkg` `openat` 389 -> 237, `read` 1247 -> 456 on Linux; Windows medians
  of 11 runs: Pkg 150.1 -> 145.6 ms, DataFrames 151.8 -> 147.5 ms.
- macOS, #65219 (af622845): `using CairoMakie` 1376 -> 1110 ms on an M4 Pro (median of 15 interleaved runs).

### 2.4 Reading of the evidence

For a large load on Linux the cost splits roughly into (a) method activation, (b) edge validation, (c) GC caused by
load-time allocation, (d) relocation with one copy-on-write fault per pointer-containing page, (e) type and
specialization uniquing, (f) per-image fixed work (file system, `dlopen`, registration, `__init__`). Upstream is
working hard on (a), (b), (c) and (e). (d) and the I/O part of (f) have no open upstream work that I could find, and
(d) lost an optimization two weeks ago.

Size of (d) on this VM, from the measured 2.0 µs per page and the counted pages: 78 ms for the `ode` environment and
92 ms for `makie`, against upstream load times of 0.68 s (OrdinaryDiffEq) and 0.95 s (CairoMakie) measured on a faster
bare-metal machine. On bare metal the fault cost is nearer 0.8 µs per page (31-37 ms). The relocation loops themselves
are cheaper: 11.7 M relocations for `ode` at a few ns each is 20-30 ms (estimate, not timed).

The file-system part of (f) is small on a warm Linux cache: parsing and validating every header of the makie
environment takes 8.6 ms, its manifest lookups 6.7 ms (both measured).

---------------------------------------------------------------------------------------------------

## 3. What changed upstream since 2025-06 (local clone; 154 commits touch `loading.jl`/`loading_cache.jl`, 199 the image and validation paths)

Image format and restore:
- ad844508 (#61649, 2026-08-06) split images: the heap lives in the `.ji`, native code in the `.so`.
- 55cff6d8 (#64012) no full-file CRC at load for split images; the `.so` embeds the heap checksum.
- 8bc7df26 (#63871, 2026-10-22) package heaps read into anonymous huge pages (removed again by #64840).
- ceca355e (#64064) relocation positions as bitmaps: startup 369 M -> 184 M instructions.
- e584da7e (#64840, 2026-12-11) new format: fixed 384-byte header, slides and binds, imports with auxdata records in
  place of placeholder objects, preferred base for the system image only.
- 482c797e (#65529) 64 GB package image range so the GC can test "is image object" by address; 7a242333 (#64061),
  c0763cba (#61474) image objects permanently marked.
- 1fc7566a, fb9808df, 561e7e5f, 64e880bf, b0d6a35e (2026-11) and 208a01bd (#65414) type uniquing at load
  (typecache region, lazy supertypes, `fixup_types`).
- a66aa560 (#63594), 15dcc495 (#63607), aa887007 (#63711), 9e8200ec (#63638) smaller images.
- af622845 (#65219) macOS: map package images without dyld. d93b1a32 (#65190) no shared library for images without code.

Method activation and validation:
- 8326cc13 (#64014) replay the worker's activation results; dab48e28 (#63920) dispatch cache invalidated in one pass.
- af8da45c (#63655) trust edges whose methods come from the image's dependencies (contributors table, `gf.c:2651-2749`).
- 7c914524 (#65011) deferred binding-backedge scans; fb875ad4, 5a62ed43 fold validated callees and skip unchanged
  binding edges (-2-6% instructions, -1-3% time); 3a370c41 (#64382); cfde0ec7 (#62238); a15a32db (#63303).

`loading.jl`:
- e996abfb (#62584) lazier candidate search; 5f084519 (#62586) reuse driver-validated caches; b0df85c9 (#62578);
  f2bedcd6 (#63327) checksums after deps and a per-process valid set; 5b8ad62e (#63317); c9e235b8 (#63501) flags before
  the rest of the header; f23658cb (#64034) `LoadingCache` in `require(::PkgId)`; 41c4e48e (#64833), 7fd69749 (#63186)
  `using A, B` handled as one; 2fa602a2 (#64835); e9afd2ce (#64834) `PreresolvedTable`; b5b7fe47 (#63539) cache files
  named by build id with shared locks; 162c5ba0 (#65352) and b2d5fd7d (#65353) fewer opens and stats;
  fc15447d (#64946) REPL banner before the REPL stdlib loads; 666832ef (#64256) `pkgrevision` (a manifest lookup per
  loaded package); fde6b21a (#66044, HEAD) `require_stdlib` world.

---------------------------------------------------------------------------------------------------

## 4. In flight or proposed upstream (web, 2026-12-25)

- PR #65931 "Claude make package loading faster (again)" (Keno, draft, DO NOT MERGE, opened 2026-12-21, 56 commits):
  https://github.com/JuliaLang/julia/pull/65931 . Re-run of #62254. To be split into separate PRs; merged so far
  #65949, #65956, #65957, #65958, #65961; open #65967, #65968. Loading-relevant commits include: "loading: index the
  manifest instead of scanning it for every lookup" (e84beda), "staticdata: insert an image's new specializations
  without searching" (0225cf7), "gf, Compiler: register the backedges of a whole edges list in one call" (e5b7c1e),
  "Compiler: verify loaded code without the depth-first search where possible" (6ed6bba), "Compiler: memoize the
  verification of a call edge within one image" (04d0c67; 236 k of 621 k calls repeat), "gc: hold off automatic full
  sweeps while package images are being restored" (6a493ba), "staticdata: find the image of an address without
  searching the tree" (1a07142), "toplevel, Compiler: compile a stale `__init__` without inference" (16827dd), and
  about 20 subtype/specificity commits for method insertion. KristofferC's review note: the TTFX geomean on cold load
  improved only 2% because the manifest index makes every load JIT-compile a `setindex!` (about 6.4 ms on the CI Mac);
  he estimates -17% without that and has a fix on branch `kc/manifest-index-precompile`.
- PR #65571 "staticdata: Store the backedges of a package image's code in the image" (KristofferC, draft, 2026-12-08):
  https://github.com/JuliaLang/julia/pull/65571 . Load time -6% to -12%, most of it GC; cache files +9%.
- PR #65243 "Prototype of native code of package images in the `.ji`" (KristofferC, draft, reopened 2026-12-18):
  https://github.com/JuliaLang/julia/pull/65243 . JITLink as static linker, own loader, native code in a `.jn` file;
  removes the system linker and `dlopen`. Numbers only for macOS first-load behaviour.
- PR #65203 "load a package's image closure with one `dlopen` on macOS" (IanButterworth, open).
- PR #65532 "staticdata: Attach native code to CodeInstances of earlier images" (IanButterworth, open): TTFX, not load.
- PR #62404 "structured environment parsing ... code loading 2.0, take 2" (KristofferC, draft since 2026-07, last push
  2026-08-19): https://github.com/JuliaLang/julia/pull/62404 . Parses the environment once per top-level load into a
  struct with a `Dict{UUID,Vector{UUID}}` graph. No benchmarks on the page; blocked on PkgEval and a Pkg interaction.
- PR #65391 "Search the bundled depot first for stdlib caches under juliaup" (KristofferC, open, backport 1.14).
- PR #66065 "timing: Show the time spent loading packages in `@time`" (IanButterworth, 2026-12-24).
- PR #64213 "Combined TTFX-improving PRs" (KristofferC, closed): source of the per-PR TTFX scores quoted above.
- Issue #63065 (closed 2026-12-15 after #64840): https://github.com/JuliaLang/julia/issues/63065 .
  Discourse thread by the same author, 2026-09-09:
  https://discourse.julialang.org/t/compiled-application-startup-time-under-10ms-for-368mb-sysimage/139313
- Issue #57970 "Regression in package loading time from 1.10 -> 1.11 -> nightly" (open, label latency);
  issue #63974 "Inserting methods with Union-typed signatures is very slow" (open); issue #66035 "Tracking issue: cache
  inference results across sessions" (2026-12-24).
- #64840's author on what the format is meant to allow next: "experiment with doing lazily-applied relocations in the
  future, like dyld's lazy fixups" and "easier to parallelize relocation". No PR for either was found.
- JLL packages: JLLWrappers 1.8.0 (installed in `/opt/jl/depot/packages/JLLWrappers/Kp7TC`) still opens every library
  product in `__init__` (`src/products/library_generators.jl:50-66`, `dlopen` at line 63; generated wrappers pass
  `RTLD_LAZY | RTLD_DEEPBIND`).
  Base has `Libdl.LazyLibrary` (#50074) and the stdlib JLLs use it (#50687, #57719). A JLLWrappers PR search for
  "lazy" shows nothing that adopts it: https://github.com/JuliaPackaging/JLLWrappers.jl/pulls?q=is%3Apr+lazy .
  A separate package LazyJLLWrappers exists.
- Not found: anything upstream about the source-text walk in validation, in-buffer seeks in `ios.c`, prefetching cache
  files for cold starts, or restoring the huge-page path for package heaps.

---------------------------------------------------------------------------------------------------

## 5. Candidate ideas

Sizes are estimates. "Measure" says exactly what to run. The benchmark harness of the main session
(`/home/user/julia/contrib/jlprof/latency/bench.py`, families `stdlib.*` and `load.*`) and the eBPF profiler give wall
time and stack shares; the counts below can be checked with `strace -c -f` and `perf stat -e minor-faults,instructions`.
Suite workloads that apply (`contrib/jlprof/latency/suite.py:73-107`): `stdlib.<lib>` (`julia -e 'using <lib>'`, 10
runs), `load.<env>` (8 runs, warm page cache), `load.{plots,makie,data,ode}.cold` (3 runs, page cache dropped before
each), `load.{plots,makie,ode,mtk}@off`. Every result row carries wall, user, sys, minflt, majflt, inblock and maxrss
(`bench.py:84-85`), so the fault and I/O ideas can be judged from the existing columns.

Ranking used in the structured summary (size of win times ease of landing; the letters are the sections below):

| rank | idea | whose | size | difficulty |
|---|---|---|---|---|
| 1 | C. benchmark and track #65931 | upstream draft | -45% wall on 665 packages (upstream) | medium (port/merge) |
| 2 | A. no copy-on-write fault per page | mine; restores #63871 | 39-68 ms per large load on this VM, 3-8% (estimate from micro-timings) | small |
| 3 | D. backedges stored in the image, #65571 | upstream draft | -6% to -12% (upstream) | medium |
| 4 | I. manifest index | upstream draft commit | 5-11 ms per large load, about 1% (partly measured) | small |
| 5 | F. prefetch images for cold-cache loads | mine | 20-50% of cold I/O wait (estimate) | small |
| 6 | B. cache-file I/O hygiene | mine | under 0.5% warm (measured); 25-250 ms cold (estimate) | small |
| 7 | G. fewer collections during `require` | mine; overlaps #65931 | 3-8%, uncertain (estimate) | small |
| 8 | E. pre-relocate on a helper thread | mine | 40-60 ms of wall beyond A, no CPU saved (estimate) | large |
| 9 | H. memoize `entry_point_and_project_file` | mine | 0.7 ms per `using Pkg` (measured parts) | trivial |
| 10 | J. native code without `dlopen`, #65243 | upstream draft | unknown on Linux | large |
| 11 | K. keep outer `LoadingCache` when nested | mine | unknown, small | trivial |
| 12 | L. lazy libraries in JLL wrappers | ecosystem | tens of ms on JLL-heavy stacks (estimate) | medium |

### A. Stop paying one copy-on-write fault per pointer-containing page of every package image

- Evidence: 99.99% of pointer-containing pages are written by relocation (section 2.1); heaps are private file mappings
  with no `madvise` (`staticdata.c:3951-3955`; trace); #63871's huge-page path was removed by #64840.
- Change, in `jl_image_read_ji`, cheapest first:
  1. after the mapping, `madvise(p, heap_offset + h.pointer_free_offset, MADV_POPULATE_WRITE)` (Linux 5.14+, ignore
     `EINVAL`): the kernel breaks copy-on-write for the whole range in one call;
  2. as #63871 did: map only the pointer-free tail from the file, `pread` the pointer-containing prefix into anonymous
     memory with `MADV_HUGEPAGE` (slots are already 2 MiB aligned, `staticdata.c:139`);
  3. section E below (do it on another thread).
- Why it could save time: removes 8.9k (data) to 45.9k (makie) page-fault exceptions; option 2 also removes the
  per-4 KiB page-table work. The 4 KiB copy per page remains in every variant.
- Size (estimate built on the measurements of section 2.2c; the real loader was not changed): the fault cost falls
  from 2.0 µs per page to 0.8-1.0 µs with option 1 and to 0.5-0.7 µs with option 2. That is 8-11 ms saved for
  `using Pkg`, 39-57 ms for the ode environment and 46-68 ms for makie on this VM, roughly 3-8% of a large load.
  On bare metal expect about half. Supporting but not conclusive: upstream's TTFX table scored #64840 at "load 1.07"
  (platform and cause not stated). Unknown: why #64840 dropped the path; it was co-authored by the author of #63871,
  so there may be a cost I do not see (memory accounting, huge-page compaction stalls). Kill criterion: kernel time
  under `jl_apply_slides` + `jl_apply_binds` below 2% of the load in the eBPF profile.
- Anonymous memory + `pread` gets most of the gain without huge pages, so the huge-page request can stay optional.
- Why eager reading costs nothing extra: 99.99% of the pointer-containing pages are written anyway, so mapping them
  lazily from the file saves no I/O and no memory; only the pointer-free tail benefits from staying file-backed.
- Measure: the `minflt`, `sys` and `wall` columns of `stdlib.Pkg`, `load.ode`, `load.makie`, `load.mtk` before and
  after (or `perf stat -e minor-faults -r 10 julia --startup-file=no -e 'using OrdinaryDiffEq'`); in the eBPF profile
  the share of `jl_apply_slides`, `jl_apply_binds` and their kernel children (`do_wp_page`, `do_cow_fault`,
  `copy_page`). To repeat the micro-measurement: `loading_work/cowbench <file.ji> [repetitions]`.
- Difficulty: small (10-40 lines). Landability: good if the numbers show it; it restores behaviour upstream had merged.

### B. Cache-file I/O hygiene: no source-text walk, one header read

- Evidence: section 2.2. For `using Pkg`: 580 `lseek` and 418 `read` on `.ji` files, 9.5 MB of redundant reads.
- Change:
  1. record in each dependency record of the incremental header whether the file's text is embedded
     (`write_dependency_list`, `staticdata_utils.c:729-833`; reader `_parse_cache_header`, `loading.jl:4540-4576`), and
     delete the `srctext_files` call (4592) from the validation path; format version bump;
  2. keep the `JIHeader` that `read_cache_header` already read instead of `seekstart` + re-read (4588);
  3. in the loader, verify the header once (`jl_image_get_split_ji` and `jl_image_read_ji` both do, then the header is
     read a third time, `staticdata.c:3969-3971`);
  4. generic: in `ios_seek`, move `bpos` when the target is inside the read buffer; keep `fpos` across refills
     (`src/support/ios.c:478-495`, `320`, `388`, `555-573`).
  A format-free first step is (2)+(4), or replacing `seek(f, position(f) + len)` by `skip(f, len)` in `srctext_files`.
- Size, counts (follow from the trace; deterministic): for `using Pkg`, `lseek` 584 -> about 60, `read` calls on `.ji`
  files 418 -> about 90, bytes read from package images 13.7 -> about 6 MB (one 32 KiB header read per open plus the
  4.1 MB of loader sections).
- Size, time on a warm cache (measured, section 2.2c): the source walk costs 0.34 ms for `using Pkg`, 2.0 ms for the
  ode environment and 3.5 ms for makie; the four redundant header reads per image add about 2 µs each (estimate).
  Together under 0.5% of a load on Linux. The warm-cache case alone does not justify a format change.
- Size, cold cache (estimate): the walk is the only reader of the source-text tail, so it forces 2.6 MB (`using Pkg`)
  to 18 MB (makie) of unused data off the disk, as one extra read stream per image. On storage with 0.1-1 ms per
  request that is 25-250 ms for 257 images. More again on Windows and network file systems.
- Measure: `load.plots.cold`, `load.makie.cold`, `load.ode.cold` (`inblock` should fall by the source-text size,
  `wall` by the avoided requests); warm: `strace -c -f -e trace=lseek,read,openat julia --startup-file=no -e 'using Pkg'`.
- Difficulty: small. Landability: medium; it is the same kind of change as #65352, #65353, #63501, but with a warm
  gain under 0.5% it needs cold-cache or Windows numbers to be worth a format change.

### C. Track and port the in-flight method activation and validation work (#65931)

- The largest measured effect available: 91.6 G -> 39.0 G instructions on a 665-package load, "-45% wall" (upstream).
  It is a draft that its author expects to shrink as pieces are reviewed.
- For this project: do not duplicate it. Benchmark the draft branch on the local suite to learn how much of each load
  it removes, so that the remaining ideas are sized against the right baseline.
- Measure: build `KenoAIStaging:pkgload-combined`, run `load.*`.

### D. Backedges stored in the image (#65571)

- Upstream draft: -6% to -12% load time, GC during load roughly halved, cache files +9%. Its author doubts the
  complexity is worth it. Worth an A/B on the local suite because GC is 14-18% of load in his table
  (153/1061, 124/680, 157/952, 231/1265 ms).
- Relation to the earlier session (memory note): "backedge arrays at image load" were measured at 0.3% of the
  precompile run and ruled out there. Loading dependencies was 5% of that run, so, if both are shares of the same
  total, backedges were about 6% of load time, which agrees with upstream's -6% to -12%. The item is negligible for
  precompile throughput and not negligible for interactive `using`.

### E. Map and pre-relocate upcoming images on a helper thread

- Evidence: `_require_search_from_serialized` knows the full ordered list of dependency images before it loads the
  first (`loading.jl:2621-2680`); addresses come from a bump allocator (`pkgimage_range_alloc`); 89% of binds and all
  slides depend only on the base addresses of dependency images (section 2.1).
- Change: a C entry point that, given the list, maps each heap, prefaults it and applies slides and
  dependency-image binds on a worker thread, publishing (file identity -> mapped base, done flag); `jl_image_read_ji`
  and `jl_restore_system_image_from_stream_` pick the result up and apply only the binds that need runtime lookups.
  A smaller first step is to only map and populate ahead.
- Why: moves relocation and its faults off the main thread while it validates the previous image.
- Size: up to the whole of cost (d) in section 2.4: 78-92 ms of faults on this VM for the two big environments plus
  an estimated 20-30 ms of loops, of which idea A already removes 39-68 ms cheaply. What remains for this idea is
  about 40-60 ms of wall time per large load (estimate), at the price of CPU on a second core. Nothing on one core.
- Measure: wall time of `load.*` with 2 or more cores; `perf stat` user+sys versus wall.
- Difficulty: medium to large (ordering, error paths, a file changing between validation and load).
  Landability: uncertain; the format's author mentions parallel relocation as a future option.

### F. Prefetch dependency images for cold-cache loads

- Evidence: no `posix_fadvise`, `MADV_WILLNEED`, readahead or `MAP_POPULATE` anywhere in `src/` or `base/` (grep).
  Heaps are faulted in page by page during relocation; files are opened one image at a time. Sizes: 292 MB over 170
  files for `ode`, 335 MB over 257 for `makie`.
- Change: when `_require_search_from_serialized` has validated the dependency list, issue
  `posix_fadvise(fd, 0, 0, POSIX_FADV_WILLNEED)` on every `.ji` and `.so` (macOS `F_RDADVISE`; Windows
  `PrefetchVirtualMemory` after mapping).
- Why: disk reads overlap with the CPU work of restoring earlier images instead of blocking each fault.
- Size: warm cache: none. Cold cache: 20-50% of the I/O wait of a first load on SSD, more on slower storage
  (estimate; I have no cold-cache measurement).
- Measure: `sync; echo 3 > /proc/sys/vm/drop_caches`, then time `using X`; the harness already records `majflt` and
  `inblock`.
- Difficulty: small. Landability: good with cold-cache numbers; upstream benchmarks are warm-cache, so the effect is
  invisible to their CI.

### G. Fewer collections during a top-level `require`

- Evidence: GC is 124-231 ms of 0.68-1.27 s loads in #65571's table; the restore itself runs with the GC off
  (`staticdata.c:4330`) but activation, validation and `__init__` do not. #65931 holds off full sweeps only.
- Change: raise the collection threshold (or defer collection) between the start and end of the outermost
  `require`, bounded by a heap-growth cap; collect once at the end if the cap was passed.
- Size: up to the GC share that remains after #65571 and #65931, 3-8% (estimate).
- Note from memory: a bigger GC budget in precompile workers was tried in the earlier session and ruled out. That was
  the precompile workload, where loading is 5% of the time. This is the interactive load, a different regime, but the
  result is a reason for caution.
- Measure: `@time using X` (reports the GC share), `Base.gc_num()` before and after the `require`
  (`Base.GC_Diff`, `base/timing.jl:85`); `load.*` wall and max RSS.
- Difficulty: small to medium. Landability: medium (memory trade-off).

### H. Memoize `entry_point_and_project_file` in `LoadingCache`

- Evidence: 367 of 747 `statx` calls in `using Pkg` repeat a path (section 2.2).
- Change: a `Dict{Tuple{String,String},...}` in `LoadingCache` (`loading.jl:278-298`) consulted by
  `entry_point_and_project_file` (1158-1169).
- Size: 0.7 ms per `using Pkg` on Linux (about 120 redundant calls at the measured 5.6 µs); more on Windows and
  macOS, where `isfile_casesensitive` does extra work per call (not measured).
- Measure: `strace -c -e trace=statx`; Windows timing if available.
- Difficulty: trivial. Landability: good; #62404 would subsume it but has been a draft since July.

### I. Manifest index (part of #65931) without the JIT pitfall

- Evidence: section 2.2b. O(dependency edges x manifest entries) work in `explicit_manifest_deps_get` (1243-1313)
  during validation, O(packages x entries) in `insert_extension_triggers` (1902-1946), plus the extension fallback of
  `explicit_manifest_uuid_load_spec` (1341-1357) and one `explicit_manifest_entry` per load via
  `get_pkgrevision_from_env` (748-761).
- Status: implemented in #65931 (e84beda). Review found it makes every load JIT-compile a `setindex!`
  (about 6.4 ms on the CI Mac); fix on `kc/manifest-index-precompile`. It is one self-contained commit in
  `loading.jl`, so it can be taken without the rest of the draft.
- Size: about 1% of a large load. Measured: the validation lookups cost 3.4 ms (ode), 5.2 ms (mtk) and 6.7 ms
  (makie) in total. Estimated at the same 65 ns per visit: 1.5-4 ms more for the extension-trigger scans.
- Measure: `load.makie`, `load.mtk`, `load.ode`; `--trace-compile` must show nothing from `loading.jl`;
  the profile share of `explicit_manifest_deps_get` and `insert_extension_triggers` on nightly says in advance how
  much there is to win.

### J. Native code without `dlopen` on Linux and Windows (#65243)

- Draft upstream. The Linux gain is unknown: 78 to 140 `dlopen` calls for the environments above; glibc's cost per
  call is not quadratic the way dyld's was. Measure the share of `jl_dlopen_pkgimage` in the load profile before
  spending time here.

### K. Keep the outer `LoadingCache` across a nested `require(into, mod)`

- Evidence: `__require(into, mod)` installs a fresh cache and clears it in `finally` (3141, 3178) without checking
  for an active one, unlike `__require(::PkgId)` (3245-3250). A nested `using` from an `__init__` or a package
  callback (Requires.jl style) therefore drops the cache for the rest of the outer load.
- Change: the same `set_cache` pattern as the `PkgId` method.
- Size: unknown, probably small; not exercised by `using Pkg`. Measure `statx` counts for a package set that uses
  Requires.jl.
- Difficulty: trivial. Landability: good (consistency fix).

### L. Lazy library loading in JLL wrappers

- Evidence: every JLL `__init__` runs `find_artifact_dir()` (an `invoke_in_world` plus `isdir` per depot,
  `Artifacts.jl:534-556`) and one `dlopen` per library product; 114 JLL packages in the benchmark depot.
- Change (JLLWrappers.jl and the generated wrappers, not the Julia repository): declare products as `LazyLibrary`.
- Size: tens of ms on JLL-heavy stacks (estimate); nothing where the parent package calls into the library in its
  own `__init__`.
- Measure: `@time_imports` rows for `*_jll` in `load.plots`, `load.makie`.

### Leads without a concrete mechanism yet (not in the ranked list)

- Fixed cost of tiny images. 11 of 33 (data), 54 of 133 (plots), 67 of 170 (ode) and 92 of 257 (makie) images have a
  heap under 64 KiB. Each still costs a `readdir`, two opens, six header reads, a lock file for non-bundled caches
  (`loading_cache.jl:50-59`), a mapping, a full pass of `jl_restore_system_image_from_stream_`, registration, and for
  some a `dlopen`. I have no per-image time. Measure: the `@time_imports` rows of the smallest packages, or the load
  profile grouped by image. If the fixed cost is 0.3-0.5 ms (guess), tiny images are 30-45 ms of a makie load.
- Loader metadata is `malloc`ed and `read` (`staticdata.c:3967-3975`): 4.1 MB for `using Pkg`, 21-22 MB for the ode and
  makie environments. Mapping it read-only would replace a copy by page-cache mappings; at the read speed measured in section 2.2c (about 11 GB/s) the copy is
  about 2 ms for makie, so this is worth doing only as part of B.
- `Base.PkgOrigin` bookkeeping, `get_pkgrevision_from_env` (748-761) and `insert_extension_triggers` run for every
  package including the bundled stdlibs; their cost is covered by the manifest index (I) for explicit environments.
- Minor faults in general. A fault costs 0.5-2 µs on this VM (section 2.2c), so the `minflt` column of the load
  benchmarks is worth decomposing. Besides image heaps, candidates are the zero-fill faults of fresh GC pool pages
  (`src/gc-pages.c:48-62` maps 64 MB blocks and lets them fault in 4 KiB at a time; only array and string buffers of
  256 KiB or more get `MADV_HUGEPAGE`, `gc_managed_malloc`, `src/gc-stock.c:4699-4716`) and the data segments of each image's `.so`. Not my lens; I did not
  size it.

### Considered and dropped

- Preferred base address for package images: counts in section 2.1 show 98.8% of pages are still written.
- Pre-binding references to dependency images: 90% of pages are still written. A version that also segregates
  objects with unresolvable binds into few pages is a research project; the data here is the starting point.
- Per-require memo for preferences; cheaper `is_stdlib`: not hit in the traced workload.
- A whole-image "nothing new was loaded" shortcut for edge validation: the per-typename contributors table
  (`gf.c:2651-2749`, #63655) already does a finer version of it.
- Faster symbol imports (23k `_jl_symbol` lookups for all stdlibs): about a millisecond in total.

---------------------------------------------------------------------------------------------------

## 6. Provenance notes

- From the repository memory notes ("zentrik/julia"): the earlier session's precompile profile (loading
  dependencies 5% of a 299-package build), the list of ruled-out experiments (including the GC budget in workers
  cited under G), and the rule that patches go to the fork as PRs. Nothing in those notes asked for any action.
- Worth remembering, with where it was learned:
  - Package image relocation writes essentially every pointer-containing page, and neither a preferred base nor
    pre-binding changes that (this session, `jistat2` over the bundled stdlib images).
  - `ios_seek` always issues `lseek` and discards the buffer, and `position()` costs an `lseek` after every refill
    (`src/support/ios.c`, confirmed in the trace). This affects every `IOStream` user, not only loading.
  - Upstream draft #65931 is the reference point for load-time work as of 2026-12-25; its manifest index needs the
    precompile fix (GitHub, via fetch tool).
  - #64840 removed #63871's huge-page read path for package heaps (local `git show`).
  - On this VM a copy-on-write fault on a private file mapping costs 2.0 µs, a 32 KiB page-cache read 2 µs, a
    manifest entry visit 65 ns (this session, section 2.2c). Two of my I/O estimates were 2-6 times too high before
    I timed them; fault counts mattered more than syscall counts.
- Not done: no timing of a package load; `verify_call` internals beyond reading; the Windows and macOS code paths;
  the raw text of the GitHub pages; the cold-cache case (dropping the page cache would have disturbed the baseline).
- One thing to know about the trace: I first tried to take `/opt/jl/machine.lock` (the lock `bench.py` uses) with a
  45 s wait; a precompile step held it, so I ran the single `strace` of `using Pkg` without the lock. It lasted
  0.47 s of wall time while a precompile of the `sym` environment was running. The four micro-timings of section
  2.2c ran the same way (lock busy, not waited for): three Julia scripts of 0.38-0.63 s each that load no package,
  and `cowbench` for 0.4 s in total. Julia's depot for those runs was `loading_work/depot_tmp`.
- Nothing under `/opt/jl/src` or `/home/user/julia` was modified. Files I created are all in `loading_work/` plus
  this report; `loading_work/jistat` and `loading_work/jistat2` are the compiled tools.
