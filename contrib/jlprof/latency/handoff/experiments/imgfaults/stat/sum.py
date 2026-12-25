import csv, sys
for fn in sys.argv[1:]:
    rows = list(csv.DictReader(open(fn), delimiter="\t"))
    I = lambda r, k: int(r[k])
    n = len(rows)
    bitmap = [r for r in rows if I(r, "slides_sz") == ((I(r, "ptrheap") // 8 + 63) // 64) * 8]
    tot = lambda k, rs=rows: sum(I(r, k) for r in rs)
    print(fn.split("/")[-1], "images", n, "| heap MB %.1f" % (tot("heap") / 2**20), "| pointer part MB %.1f" % (tot("ptrheap") / 2**20),
          "| ptr_pages", tot("ptr_pages"), "| pages with a slide", tot("pages_slide"), "| with a bind", tot("pages_bind"),
          "| with either", tot("pages_any"), "| bind only", tot("pages_bind_only"),
          "| images with bitmap slides", len(bitmap), "holding ptr_pages", tot("ptr_pages", bitmap),
          "| gap-list images: ptr_pages", tot("ptr_pages") - tot("ptr_pages", bitmap), "pages with a slide", tot("pages_slide") - tot("pages_slide", bitmap),
          "| slides bytes", tot("slides_sz"), "| nslides", tot("nslides"), "| nbinds", tot("nbinds"))
    big = sorted(rows, key=lambda r: -I(r, "ptrheap"))[:5]
    for r in big: print("   ", r["file"].split("/")[-2], "ptr MB %.1f" % (I(r, "ptrheap") / 2**20), "heap MB %.1f" % (I(r, "heap") / 2**20))
    sizes = sorted(I(r, "ptrheap") for r in rows)
    ge2 = [s for s in sizes if s >= 2 << 20]
    print("    images with pointer part >= 2 MiB:", len(ge2), "holding MB %.1f" % (sum(ge2) / 2**20), "| THP-able MB (floor to 2 MiB) %.1f" % (sum(s // (2 << 20) * 2 for s in sizes)))
