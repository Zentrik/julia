## What the driver reports per environment (precompilepkgs(verbose=true)), and the trace next to it

| env | images | sum total s | sum include s | of it deps s | of it compile s | sum image generation s | cache MB | trace sum s | trace / compile |
|---|---|---|---|---|---|---|---|---|---|
| tiny | 1 | 0.4 | 0.1 | 0.0 | 0.1 | 0.3 | 0 | 0.1 | 1.38 |
| **sum** | 1 | 0.4 | 0.1 | 0.0 | 0.1 | 0.3 | 0 | 0.1 | 1.38 |

## Per environment (a duplicate = compiled by two or more workers of the same environment)

| env | workers | workers that compiled | trace lines | distinct sigs | total s | recompile s | dup sigs | dup s | dup 1a s | dup 1b s | dup 2 s | dup 3 s | dup unknown s | all 1a s | all 1b s |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| tiny | 1 | 1 | 7 | 7 |     0.08 |     0.00 | 0 |     0.00 |     0.00 |     0.00 |     0.00 |     0.00 |     0.00 |     0.03 |     0.00 |
| **sum** | 1 | | 7 | |     0.08 |     0.00 | 0 |     0.00 |     0.00 |     0.00 |     0.00 |     0.00 |     0.00 |     0.03 |     0.00 |
| share of total | | | | | 100% |   0.0% | |   0.0% |   0.0% |   0.0% |   0.0% |   0.0% |   0.0% |  33.1% |   0.0% |

unparsed trace lines: 0

## Pooled (every image once; a duplicate = compiled by two or more images)

images: 1, images that compiled something: 1, trace lines: 7, distinct signatures: 7, total compile time 0.1 s, of it marked recompile 0.0 s

| class | sigs | time s | share | sigs in 2+ images | their time s | share of total | sigs in 3+ | time s | sigs in 5+ | time s |
|---|---|---|---|---|---|---|---|---|---|---|
| 1a | 6 |     0.03 |  33.1% | 0 |     0.00 |   0.0% | 0 |     0.00 | 0 |     0.00 |
| 1b | 0 |     0.00 |   0.0% | 0 |     0.00 |   0.0% | 0 |     0.00 | 0 |     0.00 |
| 2 | 0 |     0.00 |   0.0% | 0 |     0.00 |   0.0% | 0 |     0.00 | 0 |     0.00 |
| 3 | 0 |     0.00 |   0.0% | 0 |     0.00 |   0.0% | 0 |     0.00 | 0 |     0.00 |
| unknown | 1 |     0.06 |  66.9% | 0 |     0.00 |   0.0% | 0 |     0.00 | 0 |     0.00 |
| **all** | 7 |     0.08 | 100% | 0 |     0.00 |   0.0% | 0 |     0.00 | 0 |     0.00 |

unknown signatures: 1, 0.06 s; of them naming only Base/Core/stdlib modules: 0, 0.00 s (in 2+ images: 0.00 s)
      1  eval: UndefVarError: `TinyPk` not defined in `Main.DupspecEval`
Sugges

## Class 1, pooled: 6 signatures, 0.03 s; in 2+ images: 0, 0.00 s


Top 60 class-1 signatures compiled by two or more images (pooled):

| # | images | time ms | ms per image | class | sysimage state | recompile lines | signature |
|---|---|---|---|---|---|---|---|

Class 1 duplicates by function (top 30):

| function | sigs | time s |
|---|---|---|

Class 2 duplicates (pooled) by the package that could hold the precompile statement (top 25 of 0):

| home | sigs | time s | costliest signature (images, ms) |
|---|---|---|---|

Class 3 duplicates (pooled) by the package that could hold the precompile statement (top 25 of 0):

| home | sigs | time s | costliest signature (images, ms) |
|---|---|---|---|

## The driver process (the julia that calls the precompile driver), not a worker

| env | lines | time s | class 1a s | class 1b s |
|---|---|---|---|---|
