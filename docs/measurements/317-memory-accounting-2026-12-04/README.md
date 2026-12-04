# Allocator refusal, collection and pending response chunks

The diagnostic reproduces premature memory termination on the previously reproducing `9f375320` kernel base. Across all ten observed allocator refusals, V8 immediately performs a major collection and the retried budget reservation fits, while the execution remains marked `MEMORY`. This is evidence of a defect, not evidence that these streams truly retained the 128 MiB limit.

Diagnostic source: [72f63eb98566f6f3e1a34a61eb41becfc50f7a4b](https://github.com/coworkerd/workerd/commit/72f63eb98566f6f3e1a34a61eb41becfc50f7a4b), based on `9f375320addb8a8986d11d97540d25da45d726d7`. Product remains `1e4192a4` and the exact original node binary from the first allocating-stream reproduction. Child SHA-256 `15ba5c35ff08bdede689f59e7bc36a1c6c2091bbeb805e9b0e5809e98c5bdf8b`. Source patch and all binary identities are supplied. The original allocating fixture and 128 MiB limit are unchanged; the marker enables native metadata logging, not payload capture. No collection, limit, allocation result or failure policy is changed by the diagnostic. Two targeted queue/standard suites passed. The first build's const-getter compile failure is retained.

## First refusal, as an auditable example

The full native log's lines 34036–34041 are one same-isolate sequence:

| Event | Relevant bytes / result |
| --- | --- |
| Allocator refuses next 65,536 B | cached non-owned charge 67,174,620 + owned ArrayBuffer bytes 66,977,804 + request exceeds 134,217,728 |
| Major GC starts 6.084 µs later | heap used 1,915,744; V8 external ledger 67,270,508; cause already MEMORY |
| Major GC epilogue | heap used **558,856**; owned buffers sampled at **10,485,772**; V8 external ledger still 67,270,508 |
| Retried reservation, 1.732 ms after refusal | cached charge 57,278,056 + owned after reservation 9,437,196 fits below the limit; cause still MEMORY |

The logger's `cachedHeap` name follows the allocator field, but that field includes **cached used heap plus positive (V8 external minus owned ArrayBuffer bytes)**; it is not just the live V8 heap. The allocator's rejection log does not call new V8 APIs: its heap-stat fields are zero sentinels there, not zero measured heap. V8 statistics are read at the following collector callbacks. Owned bytes may decline on a background sweep between distinct samples, so the report does not assume atomic equality between separate V8 and allocator reads.

Every one of ten refusals has the same sequence: initial cause NONE, major GC type 4 (`kGCTypeMarkSweepCompact`), one higher collection counter, accepted retry reservation below the limit, and cause MEMORY. The post-major-GC heap used is 558,856 B in all ten samples. The V8 external ledger at GC start spans 66,549,612–67,336,044 B. These facts are in `memory-summary.json`; individual sequences retain source line numbers.

The original source explains the ordering: `MemoryBudget::reserve()` marks MEMORY and calls `TerminateExecution()` before returning allocation failure. V8's `Heap::AllocateExternalBackingStore()` then invokes `RetryCustomAllocate()` after a failed embedder allocation. The observed major collection occurs inside this retry path, before that JS allocation unwinds. `reserve()` can subsequently accept the request, but it does not clear the memory cause. The record establishes successful **budget reservation**, not an independently instrumented inner allocator pointer return.

The cached charge also warrants correction/review: immediately before the first refusal, the previous major-GC observation had heap used 559,484 B, owned buffers 65,548 B, but V8 external ledger 66,680,684 B. Subtracting those separately updated ledgers creates about 64 MiB of cached "other" charge, which is subsequently added to new owned buffers. The logs expose this mismatch; they do not by themselves assign the whole mismatch to a particular V8 sweeper/accounting subphase.

## Queued chunks at the refusal

For all ten events, the active response contexts have **seven pending writes, each one 65,536-byte chunk** (458,752 B total). The eighth context has just entered a draining read and refuses the next allocation. Last recorded queue snapshots are zero; no collected native batch remains between drain and write at those instants. Native write spans are counted separately from JS queue snapshots, so a drained queue is not mistaken for a completed write.

The log records context/consumer identity, queue size at drain entry and after each consumed chunk, and chunks/bytes held across each sink write. For this default-size, non-tee fixture those queue units are chunks. It does not instrument every enqueue transition or constitute a general heap-retainer census. Queue numbers are explicitly last drain-transition snapshots, not a claim of continuous observation of every stream object. Source control flow and the per-context drain/write sequence bound this fixture; this evidence does not support 128 MiB of live response chunks.

## Workload and observer limits

The diagnostic c8 window has 16 warmup and 64 timed failures. The c32 diagnostic window passes this time. It does not erase earlier c32 reproductions or exclude the defect at c32. Logging perturbs execution substantially; no throughput inference is made from either diagnostic window. Original released 0.6.0 results remain separately documented in `../317-released-stream-2026-12-04`.

Window 2026-12-04 10:44:24.838–10:45:27.177 +08:00 exited 1 and released the runner. Source and test validation are separate from evidence of a production fix: no production fix is submitted here.

## Recompute

`python3 analyze-memory.py workerd.log.gz recomputed.json` replays the full native metadata log, asserts each refusal/GC/retry ordering and sticky cause, tracks pending write spans, and rebuilds the summary. Line numbers reference the decompressed original log. The supplied raw hash identifies the retained original. Public text paths are redacted to `LOCAL_ROOT/`.
