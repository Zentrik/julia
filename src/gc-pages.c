// This file is a part of Julia. License is MIT: https://julialang.org/license

#include "gc-common.h"
#include "gc-stock.h"
#ifndef _OS_WINDOWS_
#  include <sys/resource.h>
#endif

#ifdef __cplusplus
extern "C" {
#endif

uv_mutex_t gc_pages_lock;
#ifdef _OS_WINDOWS_
// Pages whose commit failed, guarded by `gc_pages_lock`. They can't go back on
// the lock-free stack they were popped from (see the invariants in gc-stock.h).
static jl_gc_pagemeta_t *gc_pages_commit_failed;
#endif

JL_DLLEXPORT uint64_t jl_get_pg_size(void)
{
    return GC_PAGE_SZ;
}

// Try to allocate memory in chunks to permit faster allocation
// and improve memory locality of the pools
#ifdef _P64
#define DEFAULT_BLOCK_PG_ALLOC (4096) // 64 MB
#else
#define DEFAULT_BLOCK_PG_ALLOC (1024) // 16 MB
#endif
#define MIN_BLOCK_PG_ALLOC (1) // 16 KB

static int block_pg_cnt = DEFAULT_BLOCK_PG_ALLOC;

// ---- prototype: first touch of pool pages. Switches, read once in `jl_gc_init_page`:
// JULIA_GC_PREFAULT=N         when a never-used page is needed, take N at once and fault them
//                             in with a single madvise(MADV_POPULATE_WRITE)
// JULIA_GC_PREFAULT_RAMP=1    start with batches of 2 pages and double them up to N
// JULIA_GC_HUGEPAGES=1        align pool blocks to the huge page size and madvise(MADV_HUGEPAGE) them
// JULIA_GC_REUSE_FREED=1      prefer pages released with MADV_FREE to never-used pages
// JULIA_GC_PAGESTATS=FILE     append the address of every block and, at exit, counters to FILE
// JULIA_GC_PAGESTATS_TOUCH=1  (with PAGESTATS) write to every page that may fault when it is
//                             handed out, and time that: the cost of first touch, measured in place
// JULIA_GC_PAGESTATS_SMAPS=1  (with PAGESTATS) copy /proc/self/smaps to FILE.smaps.PID at exit
#if defined(_OS_LINUX_)
#define GC_PAGES_PROTO
#ifndef MADV_POPULATE_WRITE
#define MADV_POPULATE_WRITE 23 // Linux 5.14
#endif
static int gc_prefault_pages;
static int gc_prefault_ramp;
static _Atomic(int) gc_prefault_cur;
static _Atomic(int) gc_populate_unsupported;
static int gc_pool_hugepages;
static int gc_reuse_freed;
static const char *gc_pagestats_file;
static int gc_pagestats_touch;
static struct {
    _Atomic(size_t) blocks;         // blocks mapped
    _Atomic(size_t) from_lazily;    // pages taken from `global_page_pool_lazily_freed`
    _Atomic(size_t) from_clean;     // never-used pages taken from `global_page_pool_clean` (or a new block)
    _Atomic(size_t) clean_spare;    // never-used pages faulted in and moved to `global_page_pool_lazily_freed`
    _Atomic(size_t) from_freed;     // pages taken from `global_page_pool_freed`
    _Atomic(size_t) populate_calls;
    _Atomic(size_t) populate_pages; // never-used pages faulted in by those calls
    _Atomic(uint64_t) populate_ns;
    _Atomic(size_t) touch_pages;
    _Atomic(uint64_t) touch_ns;
} gc_pagestats;
#define GC_PAGESTAT_ADD(field, n) \
    do { if (gc_pagestats_file) jl_atomic_fetch_add_relaxed(&gc_pagestats.field, (n)); } while (0)

static void gc_pagestats_atexit(void)
{
    FILE *f = fopen(gc_pagestats_file, "a");
    if (f == NULL)
        return;
    struct rusage ru;
    getrusage(RUSAGE_SELF, &ru);
    fprintf(f, "exit pid=%d blocks=%zu lazily=%zu clean=%zu spare=%zu freed=%zu populate_calls=%zu populate_pages=%zu "
            "populate_ns=%llu touch_pages=%zu touch_ns=%llu lazily_left=%zu minflt=%ld majflt=%ld maxrss_kb=%ld "
            "utime_us=%lld stime_us=%lld\n",
            (int)getpid(),
            jl_atomic_load_relaxed(&gc_pagestats.blocks), jl_atomic_load_relaxed(&gc_pagestats.from_lazily),
            jl_atomic_load_relaxed(&gc_pagestats.from_clean), jl_atomic_load_relaxed(&gc_pagestats.clean_spare),
            jl_atomic_load_relaxed(&gc_pagestats.from_freed),
            jl_atomic_load_relaxed(&gc_pagestats.populate_calls), jl_atomic_load_relaxed(&gc_pagestats.populate_pages),
            (unsigned long long)jl_atomic_load_relaxed(&gc_pagestats.populate_ns),
            jl_atomic_load_relaxed(&gc_pagestats.touch_pages),
            (unsigned long long)jl_atomic_load_relaxed(&gc_pagestats.touch_ns),
            jl_atomic_load_relaxed(&global_page_pool_lazily_freed_n),
            ru.ru_minflt, ru.ru_majflt, ru.ru_maxrss,
            (long long)ru.ru_utime.tv_sec * 1000000 + ru.ru_utime.tv_usec,
            (long long)ru.ru_stime.tv_sec * 1000000 + ru.ru_stime.tv_usec);
    fclose(f);
    if (getenv("JULIA_GC_PAGESTATS_SMAPS") != NULL) {
        // the mappings at exit (resident and huge page sizes of each), in FILE.smaps.PID
        char path[4096];
        snprintf(path, sizeof(path), "%s.smaps.%d", gc_pagestats_file, (int)getpid());
        FILE *in = fopen("/proc/self/smaps", "r");
        FILE *out = fopen(path, "w");
        if (in != NULL && out != NULL) {
            char buf[4096];
            size_t n;
            while ((n = fread(buf, 1, sizeof(buf), in)) > 0)
                fwrite(buf, 1, n, out);
        }
        if (in != NULL)
            fclose(in);
        if (out != NULL)
            fclose(out);
    }
}

// Write to each kernel page of a pool page that holds no live data and may not be resident.
static void gc_pagestats_touch_page(jl_gc_pagemeta_t *meta) JL_NOTSAFEPOINT
{
    uint64_t t0 = jl_hrtime();
    for (size_t offs = 0; offs < GC_PAGE_SZ; offs += jl_page_size)
        *(volatile char*)(meta->data + offs) = 0;
    GC_PAGESTAT_ADD(touch_ns, jl_hrtime() - t0);
    GC_PAGESTAT_ADD(touch_pages, 1);
}

// Fault in a range of never-used pages with one system call instead of one page fault
// per kernel page. Without the call (Linux before 5.14), the first write faults as before.
static void gc_populate_pages(char *data, size_t sz) JL_NOTSAFEPOINT
{
    if (jl_atomic_load_relaxed(&gc_populate_unsupported))
        return;
    uint64_t t0 = gc_pagestats_file ? jl_hrtime() : 0;
    if (madvise(data, sz, MADV_POPULATE_WRITE) != 0 && errno == EINVAL)
        jl_atomic_store_relaxed(&gc_populate_unsupported, 1);
    GC_PAGESTAT_ADD(populate_ns, jl_hrtime() - t0);
    GC_PAGESTAT_ADD(populate_calls, 1);
    GC_PAGESTAT_ADD(populate_pages, sz / GC_PAGE_SZ);
}

// Take up to `gc_prefault_pages` never-used pages at once and fault them in together.
// The caller gets the first one. The others go to `global_page_pool_lazily_freed`, the
// pool of pages that are resident, where the next calls find them.
// A batch pop needs a stack whose `bottom` never returns to a page that was popped: nothing
// pushes a page to `global_page_pool_clean` twice.
static jl_gc_pagemeta_t *gc_pop_clean_pages_prefault(void) JL_NOTSAFEPOINT
{
    int n = gc_prefault_pages;
    if (gc_prefault_ramp) {
        // a process that allocates little does not pay for pages that it never uses
        int cur = jl_atomic_load_relaxed(&gc_prefault_cur);
        if (cur < n) {
            jl_atomic_store_relaxed(&gc_prefault_cur, cur * 2);
            n = cur;
        }
    }
    jl_gc_pagemeta_t *last;
    jl_gc_pagemeta_t *meta = try_pop_lf_back_batch(&global_page_pool_clean, n, &last);
    if (meta == NULL)
        return pop_lf_back(&global_page_pool_clean);
    // The pages of a block are pushed in address order, so a batch is one run of
    // adjacent pages unless it continues in another block.
    char *lo = meta->data;
    char *hi = lo + GC_PAGE_SZ;
    size_t n_spare = 0;
    for (jl_gc_pagemeta_t *pg = meta; pg != last; ) {
        pg = jl_atomic_load_relaxed(&pg->next);
        if (pg->data + GC_PAGE_SZ == lo) {
            lo = pg->data;
        }
        else {
            gc_populate_pages(lo, hi - lo);
            lo = pg->data;
            hi = lo + GC_PAGE_SZ;
        }
        gc_alloc_map_set(pg->data, GC_PAGE_LAZILY_FREED);
        n_spare++;
    }
    gc_populate_pages(lo, hi - lo);
    if (n_spare != 0) {
        push_lf_back_chain(&global_page_pool_lazily_freed, jl_atomic_load_relaxed(&meta->next), last);
        jl_atomic_fetch_add_relaxed(&global_page_pool_lazily_freed_n, n_spare);
        GC_PAGESTAT_ADD(clean_spare, n_spare);
    }
    return meta;
}
#else
#define GC_PAGESTAT_ADD(field, n) ((void)0)
#endif

void jl_gc_init_page(void)
{
    if (GC_PAGE_SZ * block_pg_cnt < jl_page_size)
        block_pg_cnt = jl_page_size / GC_PAGE_SZ; // exact division
#ifdef GC_PAGES_PROTO
    const char *s;
    if ((s = getenv("JULIA_GC_PREFAULT")) != NULL)
        gc_prefault_pages = atoi(s);
    if (gc_prefault_pages < 2 || GC_PAGE_SZ < jl_page_size)
        gc_prefault_pages = 0;
    if ((s = getenv("JULIA_GC_PREFAULT_RAMP")) != NULL)
        gc_prefault_ramp = atoi(s) != 0;
    jl_atomic_store_relaxed(&gc_prefault_cur, 2);
    if ((s = getenv("JULIA_GC_HUGEPAGES")) != NULL)
        gc_pool_hugepages = atoi(s) != 0;
    if ((s = getenv("JULIA_GC_REUSE_FREED")) != NULL)
        gc_reuse_freed = atoi(s) != 0;
    if ((s = getenv("JULIA_GC_PAGESTATS")) != NULL && s[0] != 0) {
        gc_pagestats_file = strdup(s);
        if ((s = getenv("JULIA_GC_PAGESTATS_TOUCH")) != NULL)
            gc_pagestats_touch = atoi(s) != 0;
        atexit(gc_pagestats_atexit);
    }
#endif
}

#ifndef MAP_NORESERVE // not defined in POSIX, FreeBSD, etc.
#define MAP_NORESERVE (0)
#endif

// Try to allocate a memory block for multiple pages
// Return `NULL` if allocation failed. Result is aligned to `GC_PAGE_SZ`.
static char *jl_gc_try_alloc_pages_(int pg_cnt) JL_NOTSAFEPOINT
{
    size_t pages_sz = GC_PAGE_SZ * pg_cnt;
#ifdef _OS_WINDOWS_
    char *mem = (char*)VirtualAlloc(NULL, pages_sz + GC_PAGE_SZ,
                                    MEM_RESERVE, PAGE_READWRITE);
    if (mem == NULL)
        return NULL;
#else
    size_t align = GC_PAGE_SZ > jl_page_size ? GC_PAGE_SZ : 0;
#ifdef GC_PAGES_PROTO
    // the kernel only uses huge pages for ranges that start on a huge page boundary
    int hugepages = gc_pool_hugepages && jl_hugepage_size > GC_PAGE_SZ && pages_sz >= jl_hugepage_size;
    if (hugepages)
        align = jl_hugepage_size;
#endif
    pages_sz += align;
    char *mem = (char*)mmap(0, pages_sz, PROT_READ | PROT_WRITE,
                            MAP_NORESERVE | MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
    if (mem == MAP_FAILED)
        return NULL;
    if (align != 0)
        // round data pointer up to the nearest gc_page_data-aligned
        // boundary if mmap didn't already do so.
        mem = (char*)LLT_ALIGN((uintptr_t)mem, align);
#ifdef GC_PAGES_PROTO
    if (hugepages)
        madvise(mem, GC_PAGE_SZ * pg_cnt, MADV_HUGEPAGE);
    if (gc_pagestats_file) {
        GC_PAGESTAT_ADD(blocks, 1);
        FILE *f = fopen(gc_pagestats_file, "a");
        if (f != NULL) {
            fprintf(f, "block pid=%d lo=%p hi=%p\n", (int)getpid(), (void*)mem, (void*)(mem + GC_PAGE_SZ * pg_cnt));
            fclose(f);
        }
    }
#endif
#endif
#ifdef _OS_WINDOWS_
    if (GC_PAGE_SZ > jl_page_size)
        // round data pointer up to the nearest gc_page_data-aligned
        // boundary if mmap didn't already do so.
        mem = (char*)gc_page_data(mem + GC_PAGE_SZ - 1);
#endif
    jl_atomic_fetch_add_relaxed(&gc_heap_stats.bytes_mapped, pages_sz);
    jl_atomic_fetch_add_relaxed(&gc_heap_stats.bytes_resident, pages_sz);
    return mem;
}

// Allocate the memory for a new page. Starts with `block_pg_cnt` number
// of pages. Decrease 4x every time so that there is enough space for a few
// more chunks (or other allocations). The final page count is recorded
// and will be used as the starting count next time. If the page count is
// smaller `MIN_BLOCK_PG_ALLOC` a `jl_memory_exception` is thrown.
// Assumes `gc_pages_lock` is acquired, the lock is released before the
// exception is thrown.
STATIC_INLINE char *jl_gc_try_alloc_pages(void) JL_NOTSAFEPOINT_LEAVE_ENTER
{
    unsigned pg_cnt = block_pg_cnt;
    char *mem = NULL;
    while (1) {
        if (__likely((mem = jl_gc_try_alloc_pages_(pg_cnt))))
            break;
        size_t min_block_pg_alloc = MIN_BLOCK_PG_ALLOC;
        if (GC_PAGE_SZ * min_block_pg_alloc < jl_page_size)
            min_block_pg_alloc = jl_page_size / GC_PAGE_SZ; // exact division
        if (pg_cnt >= 4 * min_block_pg_alloc) {
            pg_cnt /= 4;
            block_pg_cnt = pg_cnt;
        }
        else if (pg_cnt > min_block_pg_alloc) {
            block_pg_cnt = pg_cnt = min_block_pg_alloc;
        }
        else {
            uv_mutex_unlock(&gc_pages_lock);
            jl_throw(jl_memory_exception);
        }
    }
    return mem;
}

// get a new page, either from the freemap
// or from the kernel if none are available
NOINLINE jl_gc_pagemeta_t *jl_gc_alloc_page(void) JL_NOTSAFEPOINT
{
    int last_errno = errno;
#ifdef _OS_WINDOWS_
    DWORD last_error = GetLastError();
#endif
    jl_gc_pagemeta_t *meta = NULL;

    // try to get page from `pool_lazily_freed`
    meta = pop_lf_back(&global_page_pool_lazily_freed);
    if (meta != NULL) {
        jl_atomic_fetch_add_relaxed(&global_page_pool_lazily_freed_n, -(ssize_t)1);
        gc_alloc_map_set(meta->data, GC_PAGE_ALLOCATED);
        // page is already mapped
        GC_PAGESTAT_ADD(from_lazily, 1);
        return meta;
    }

#ifdef GC_PAGES_PROTO
    // A page released with `MADV_FREE` keeps its memory until the kernel needs it, so
    // writing to it again usually costs nothing, unlike the first write to a new page.
    if (gc_reuse_freed) {
        meta = pop_lf_back(&global_page_pool_freed);
        if (meta != NULL) {
            jl_atomic_fetch_add_relaxed(&gc_heap_stats.bytes_resident, GC_PAGE_SZ);
            gc_alloc_map_set(meta->data, GC_PAGE_ALLOCATED);
            GC_PAGESTAT_ADD(from_freed, 1);
            goto exit;
        }
    }
#endif

    // try to get page from `pool_clean`
#ifdef GC_PAGES_PROTO
    if (gc_prefault_pages != 0)
        meta = gc_pop_clean_pages_prefault();
    else
#endif
    meta = pop_lf_back(&global_page_pool_clean);
    if (meta != NULL) {
        gc_alloc_map_set(meta->data, GC_PAGE_ALLOCATED);
        GC_PAGESTAT_ADD(from_clean, 1);
        goto exit;
    }

    // try to get page from `pool_freed`
    meta = pop_lf_back(&global_page_pool_freed);
    if (meta != NULL) {
        jl_atomic_fetch_add_relaxed(&gc_heap_stats.bytes_resident, GC_PAGE_SZ);
        gc_alloc_map_set(meta->data, GC_PAGE_ALLOCATED);
#ifdef _OS_DARWIN_
        // the page was released with `MADV_FREE_REUSABLE` in `jl_gc_free_page`
        madvise(meta->data, GC_PAGE_SZ, MADV_FREE_REUSE);
#endif
        GC_PAGESTAT_ADD(from_freed, 1);
        goto exit;
    }

    uv_mutex_lock(&gc_pages_lock);
    // another thread may have allocated a large block while we were waiting...
    meta = pop_lf_back(&global_page_pool_clean);
    if (meta != NULL) {
        uv_mutex_unlock(&gc_pages_lock);
        gc_alloc_map_set(meta->data, GC_PAGE_ALLOCATED);
        GC_PAGESTAT_ADD(from_clean, 1);
        goto exit;
    }
#ifdef _OS_WINDOWS_
    meta = gc_pages_commit_failed;
    if (meta != NULL) {
        gc_pages_commit_failed = jl_atomic_load_relaxed(&meta->next);
        uv_mutex_unlock(&gc_pages_lock);
        jl_atomic_fetch_add_relaxed(&gc_heap_stats.bytes_resident, GC_PAGE_SZ);
        gc_alloc_map_set(meta->data, GC_PAGE_ALLOCATED);
        goto exit;
    }
#endif
    {
        // must map a new set of pages
        char *data = jl_gc_try_alloc_pages();
        meta = (jl_gc_pagemeta_t*)malloc_s(block_pg_cnt * sizeof(jl_gc_pagemeta_t));
        for (int i = 0; i < block_pg_cnt; i++) {
            jl_gc_pagemeta_t *pg = &meta[i];
            pg->data = data + GC_PAGE_SZ * i;
            gc_alloc_map_add_page(pg);
            if (i == 0) {
                gc_alloc_map_set(pg->data, GC_PAGE_ALLOCATED);
            }
            else {
                push_lf_back(&global_page_pool_clean, pg);
            }
        }
        uv_mutex_unlock(&gc_pages_lock);
        GC_PAGESTAT_ADD(from_clean, 1);
    }
exit:
#ifdef GC_PAGES_PROTO
    if (gc_pagestats_touch)
        gc_pagestats_touch_page(meta);
#endif
#ifdef _OS_WINDOWS_
    // The page was previously only reserved (jl_gc_try_alloc_pages_) or has been
    // decommitted (jl_gc_free_page), so it needs to be committed before use. This
    // charges the page against the system commit limit and can fail when that is
    // exhausted; returning it anyway would hand out memory that raises an access
    // violation on first touch, so undo and report out-of-memory instead (as
    // jl_gc_try_alloc_pages does when the reservation itself fails).
    if (VirtualAlloc(meta->data, GC_PAGE_SZ, MEM_COMMIT, PAGE_READWRITE) == NULL) {
        gc_alloc_map_set(meta->data, GC_PAGE_FREED);
        uv_mutex_lock(&gc_pages_lock);
        jl_atomic_store_relaxed(&meta->next, gc_pages_commit_failed);
        gc_pages_commit_failed = meta;
        uv_mutex_unlock(&gc_pages_lock);
        jl_atomic_fetch_add_relaxed(&gc_heap_stats.bytes_resident, -(int64_t)GC_PAGE_SZ);
        SetLastError(last_error);
        errno = last_errno;
        jl_throw(jl_memory_exception);
    }
    SetLastError(last_error);
#endif
    errno = last_errno;
    return meta;
}

// return a page to the freemap allocator
NOINLINE void jl_gc_free_page(jl_gc_pagemeta_t *pg) JL_NOTSAFEPOINT
{
    void *p = pg->data;
    gc_alloc_map_set((char*)p, GC_PAGE_FREED);
    // tell the OS we don't need these pages right now
    size_t decommit_size = GC_PAGE_SZ;
    if (GC_PAGE_SZ < jl_page_size) {
        // ensure so we don't release more memory than intended
        size_t n_pages = jl_page_size / GC_PAGE_SZ; // exact division
        decommit_size = jl_page_size;
        void *otherp = (void*)((uintptr_t)p & ~(jl_page_size - 1)); // round down to the nearest physical page
        p = otherp;
        while (n_pages--) {
            if (gc_alloc_map_is_set((char*)otherp)) {
                return;
            }
            otherp = (void*)((char*)otherp + GC_PAGE_SZ);
        }
    }
#ifdef _OS_WINDOWS_
    VirtualFree(p, decommit_size, MEM_DECOMMIT);
#elif defined(MADV_FREE)
    static int supports_madv_free = 1;
#ifdef _OS_DARWIN_
    // Pages released with `MADV_FREE` stay in the physical footprint of the process until
    // the kernel actually reclaims them under memory pressure, so the memory looks as if it
    // were still in use. `MADV_FREE_REUSABLE` drops them from the footprint right away;
    // `jl_gc_alloc_page` marks them with `MADV_FREE_REUSE` again when they are reused.
    if (madvise(p, decommit_size, MADV_FREE_REUSABLE) == 0) {
        msan_unpoison(p, decommit_size);
        jl_atomic_fetch_add_relaxed(&gc_heap_stats.bytes_resident, -decommit_size);
        return;
    }
#endif
    if (supports_madv_free) {
        if (madvise(p, decommit_size, MADV_FREE) == -1) {
            assert(errno == EINVAL);
            supports_madv_free = 0;
        }
    }
    if (!supports_madv_free) {
        madvise(p, decommit_size, MADV_DONTNEED);
    }
#else
    madvise(p, decommit_size, MADV_DONTNEED);
#endif
    msan_unpoison(p, decommit_size);
    jl_atomic_fetch_add_relaxed(&gc_heap_stats.bytes_resident, -decommit_size);
}

#ifdef __cplusplus
}
#endif
