# #283: paired switch boundary, CPU waits, and waiting-call allocations

Team cow-b. Investigation of the landed session switch; no production source or binary was modified. All figures below are from Linux ARM64 on the same runner used by [the accepted #208 report](https://github.com/coworkerd/coworkerd/blob/024f4285ad23890d2f5f5debabec3a52de774ff5/docs/measurements/208-session-switch-2026-12-02/README.md). This directory contains raw measurements, including failures, and the diagnostic source needed to recompute the findings.

Latest qualification: [child flush scheduling tests](FLUSH-TESTS.md) preserves two original-test failures and a separate ordered-completion audit; no flush ABBA has run.

Latest follow-up: [initiating wakes and response batches](WAKING.md) joins every measured call to scheduler, syscall and wire evidence. The original uninstrumented overlap result is in [SCHEDULER.md](SCHEDULER.md); behavioral controls remain separately documented in [PIPELINE.md](PIPELINE.md) and [CONTROLS.md](CONTROLS.md).

## Findings and limits

1. The local c8/c32 throughput regression exists at the **immediate #255 product/kernel pair boundary**. A valid full ABBA measures −35.1% / −41.3%. The earlier 17-product-commit span is not being assigned wholesale to session reuse. This does not separate the product and kernel contributions within #255.
2. A same-protocol parent profile adds a concrete parallelism difference: **two simultaneously active child copy threads before, one after**. After c32 is dominated by asynchronous work and handoffs, with substantial JSON/RPC CPU activity. The node main and active child copy thread each use roughly half of one core and frequently sleep in epoll. The observed queue/credit peaks are well below the configured credit ceiling; 32 concurrent senders are observed. These observations do **not** establish a saturated writer/credit limit or a contended application mutex as the cause. They also do not rule out brief stalls that sampling misses.
3. The read path changed from buffered read-ahead to `AsyncIoMessageStream` through the counted/observed wrappers. A component probe confirms increased underlying reads. Together with the added HTTP bridge, receipt/ack, RPC and promise work, this identifies concrete mechanisms to investigate. No controlled end-to-end ablation has assigned a share of the throughput loss to any one mechanism.
4. The waiting-call RSS increase is reproduced using the original allocators. It is **not an increase in total requested live bytes**. The old per-call 64 KiB `BufferedMessageStream` allocation disappears, but only about 4–9 KiB of its pages were resident. Additional HTTP request arenas, bridge/capability/promise and body-lifetime objects replace that lightly resident storage. Allocation stacks and resident-page measurements explain why lower requested heap can coexist with higher RSS. Exact physical-page ownership among all new small objects and allocator slack is not claimed.

## Exact inputs

| Use | Product | Kernel |
|---|---|---|
| Immediate parent (throughput) | `683f1a2007d47c863fd041b76d45251f39ad267d` | `abdcb25860244b46c93becee2041e96b2372af39` |
| #255 / after | `453a78e3419a1fe53798dc4be6251e869383a1b3` | `a191065a2ea566437010612732a1acac3e59219b` |
| Accepted original before (memory) | `04ca1beeb97dcbcca1ada07045ff494fb19d0d6f` | `09b2406f06afbd924f889ebe4b680c26568b0d48` |

[Throughput manifest](metadata/inputs.json) and [memory manifest](metadata/memory-inputs.json) include source trees, pinned release archive SHA-256 and every executable SHA-256. Directory fields are normalized placeholders. Parent daemon was built from exact source with clang 19, CMake Release (`-O3 -DNDEBUG`), matching the after build flags; after and original-before executables are hash-verified copies of the accepted report inputs. The original-before CMake cache was not retained in that investigation; that historical limitation remains.

| Executable | Parent | After | Original before |
|---|---|---|---|
| daemon SHA-256 | `74f99fecfc56fc079b0a38c5b4bf63d47603ccbb917ecffddfacd1a83cc65577` | `26d9967ba9faaaeb42057a5e155dbcac38b3d6a5accd72e9eeb9b121ec8fcef6` | `2c535ece03308a164d3536b582457e2aa17cf64f89f3092f9eac98f66aa8eac8` |
| threaded SHA-256 | `f6acf84dd03db70ab6dd82f102d1b387b6525443b9f4ecb9c9863e303488ac04` | `4a6c59374cae622464d35bf52de2e12c75a669bf8d898eb23be04b8fe02adb44` | `a5c50a0668485781c1657fdadfcf27e561375d53ae86c436cf7d8615ca8604d8` |

All timed work used the shared exclusive runner lock. The VM has 10 CPUs; workload containers use CPUs 0–5, quota six, with node memory limited to 4 GiB. Existing unrelated containers were retained and their CPU checked before timing. CPU observation runs on CPUs 6–9. Heavy builds, other benchmarks and TSan were kept outside these windows. [Phase events and resource samples](phases) preserve actual boundaries and exit statuses. CPU, heap and writer-trace timings are instrumented diagnostics, never pooled into uninstrumented ABBA rates.

## Immediate paired boundary

The original 13-byte HTTP fixture, 2 s warm-up and 6 s measurement were reused. Stable PID/generation, source/binary identity, exact dispatch, complete response and zero-reconnect assertions remain. All valid figures use complete raw latency arrays; RPS is total completions / total elapsed seconds, p99 is the nearest-rank quantile of pooled latencies.

| Concurrency | Parent completions / elapsed ms | After completions / elapsed ms | Parent → after RPS | Change | p50 ms | p99 ms |
|---|---:|---:|---:|---:|---:|---:|
| 8 | 82,099 / 12,001.606255 | 53,325 / 12,001.957297 | 6,840.7 → 4,443.0 | −35.1% | 1.125 → 1.745 | 1.856 → 2.258 |
| 32 | 84,063 / 12,005.889840 | 49,390 / 12,010.719797 | 7,001.8 → 4,112.2 | −41.3% | 4.659 → 7.431 | 10.481 → 18.355 |

This separately specified `[8,32]` ABBA passed 8/8 windows, two per pair/width: [raw](raw/switch-parent-local-targeted/windows.jsonl.gz), [summary](raw/switch-parent-local-targeted/summary.json). It was a complete independent ABBA, not retries of individual failed cells.

The initial unchanged `[1,8,32]` ABBA is [retained separately](raw/switch-parent-local-1/windows.jsonl.gz). Both parent c32 windows and the first after c32 window failed exact dispatch by +1. Its valid c8 aggregate was parent 6,267.7 vs after 4,291.8 RPS; it has no valid parent c32 aggregate. Those invalid windows remain excluded. A pre-workload Python 3.9 compatibility failure is also retained.

The subsequent [#208 ruling](https://github.com/coworkerd/coworkerd/issues/208#issuecomment-7352482353) permits exact, identity-linked internal load-check probes to be accounted separately. It does not justify blindly subtracting `loadCheck.checks` or retrospectively accepting a window without the necessary evidence. No subtraction was needed for the valid ABBA or CPU runs here. Original invalid windows have not been reclassified. Default execution/load-check logs from the frame-pointer diagnostic are retained; full per-request identity/native tracing was deliberately not introduced into the performance protocol.

## CPU, scheduling and writer evidence

After only, local c32, original fixture: 2 s warm-up / 20 s measurement, separate 25 s `cpu-clock` profile at 99 Hz. The complete frame-pointer run validated **86,366 replies** under the original guards. It contains **2,212 samples**: node 1,176, active child copy thread 1,027, watchdog 9. [Raw perf](raw/after-cpu-fp/cpu-1/cpu.data.gz), [complete stacks](raw/after-cpu-fp/cpu-1/stacks.txt.gz), [sample summary](raw/after-cpu-fp/cpu-1/cpu-summary.json), [scheduling](raw/after-cpu-fp/cpu-1/scheduling-summary.json).

Inclusive categories overlap; the denominator is samples in that process/thread name. They are not percentages of request wall time and must not be added.

| Stack category | Node samples / % | Child copy samples / % |
|---|---:|---:|
| JSON parsing/encoding | 153 / 13.0% | 320 / 31.2% |
| Cap'n Proto RPC dispatch | 202 / 17.2% | 354 / 34.5% |
| Native execution open | 143 / 12.2% | 117 / 11.4% |
| Native HTTP/body bridge | 72 / 6.1% | 68 / 6.6% |
| Recognized allocation/free paths | 13 / 1.1% | 185 / 18.0% |

Application ELFs are the exact hash-verified binaries. Kernel and several system-library frames remain unknown; in particular recognized allocator percentages cannot be compared as complete allocator totals across the two processes. Every sample has at least one resolved application frame, not necessarily a resolved leaf or complete call chain.

| Thread | Observed interval | Scheduled CPU | Run-queue delay | Voluntary / involuntary switches | Sampled wait channels |
|---|---:|---:|---:|---:|---|
| node main | 24.950 s | 12.342 s | 63.8 ms | 96,665 / 136 | epoll 228, running/unknown 241, futex 1 |
| child copy | 23.040 s | 10.572 s | 22.3 ms | 9,608 / 166 | epoll 210, running/unknown 232 |
| child watchdog | 24.950 s | 0.550 s | 23.4 ms | 93,880 / 3 | futex 427, running/unknown 43 |

Intervals include warm/idle boundaries and differ for threads created during observation. `cwkd-limits` CPU stacks identify `CpuWatchdog`; its futex sleeping is not evidence of an application-session mutex bottleneck. Run-queue delay is small relative to observed time. Epoll sleeping indicates asynchronous waiting, but does not identify which promise or protocol dependency was critical at each instant.

A separate trace-on c32 diagnostic passed the same response/dispatch guards. [Writer summary](raw/after-wire-2/writer-summary.json) reports child peak charged credit **131,488 B**, **32 senders**, peak queued bytes **0**, active write **32,512 B**; node active write **83,456 B**, queued **0**. Socket send window was 212,992 B; the transport credit ceiling is 8 MiB. These are instrumented write-boundary/monotonic observations, not continuous off-CPU tracing. They show multiplexed senders and no observed credit-ceiling pressure, not proof that the writer never delays a call.

The first DWARF run also passed workload guards (82,800 replies), with a complete 2,200-sample leaf report. Full unwinding failed/hung in this tooling: the unbounded conversion was stopped (137), and the bounded export timed out (124). Partial stacks are retained but **not** used as complete evidence. The frame-pointer run resolves this collection limitation without altering production code.

### Follow-up: parent c32 has two active copies; after has one

After reviewing the initial CPU counters, a separate immediate-parent profile was collected with the same original fixture, 2 s warm-up, 20 s measured window, 25 s frame-pointer sampling and unchanged assertions. It passed all guards with **139,869 complete replies**; sources and binaries passed verification before and after. This diagnostic is not pooled into ABBA. [Parent raw profile](raw/parent-cpu-fp/cpu-1/cpu.data.gz), [complete stacks](raw/parent-cpu-fp/cpu-1/stacks.txt.gz), [scheduling](raw/parent-cpu-fp/cpu-1/scheduling-summary.json), [comparison](metadata/parent-cpu-comparison.json).

| Measurement | Immediate parent | After |
|---|---:|---:|
| Active `cwkd-copy` TIDs with sampled CPU | 158 and 208 | 134 |
| CPU samples in those TIDs | 1,068 and 999 | 1,027 |
| Scheduled CPU / observed seconds per copy | 11.275 / 23.014; 10.613 / 22.377 | 10.572 / 23.040 |
| Child total CPU during the measured 20 s, % of one core | 114.88% | 50.84% |
| Node total CPU during the measured 20 s, % of one core | 88.84% | 56.34% |
| Node voluntary context switches during the 25 s observer interval | 12,595 | 96,665 |
| Node sampled epoll waits / observer samples | 85 / 467 | 228 / 470 |

The two parent copy threads overlap for more than 22 seconds; this is not one thread retiring and being replaced. The benchmark serves one Worker in one ordinary child. The after child has only one active copy in its complete thread/scheduling observations. Thus aggregate parallel execution actually differs, even though each observed copy averages roughly half a core. It would be incorrect to describe the total-throughput comparison as a fixed-one-copy before/after experiment. The parent main/accept thread also consumes about 11.65% of a core in the measured interval; after main/accept is about 0.05%.

The exact after source connects this to a specific policy boundary:

- [Product `RuntimeConnection::findSharedSession`](https://github.com/coworkerd/coworkerd/blob/453a78e3419a1fe53798dc4be6251e869383a1b3/node/process-pool.c++#L619) returns the non-draining route-cached session, whose endpoint identifies an execution owner. A warm call therefore does not independently choose another copy.
- [Kernel `rebalanceOrdinarySession`](https://github.com/coworkerd/workerd/blob/a191065a2ea566437010612732a1acac3e59219b/src/workerd/threaded/threaded-server.c++#L6030) returns false while that owner is below `ORDINARY_GROW_PERMILLE = 700`. `RegisteredExecutionBootstrap::open` checks this and returns `FENCED` to refresh the route only when rebalancing is requested. The metric is CPU time over a 500 ms window, not wall time awaiting I/O/RPC.
- The parent routes each ordinary connection through `routeOrdinary` and can distribute calls among accepting copies. It also uses a 700-permille growth threshold; the finding is not a changed numeric threshold. The shared warm path and its opportunities for reassignment changed.

**Inference, with limits:** the observed single after copy is consistent with a feedback loop in which more asynchronous handoffs keep its measured CPU below the growth gate, so warm session reuse retains one owner instead of spreading calls over two copies as in the parent. Averages do not reconstruct every 500 ms policy decision, and a controlled experiment holding copy count fixed has not run. Therefore this identifies the lost parallelism and the relevant cache/rebalance rule, not a proven percentage of the regression due solely to that rule. It materially narrows the earlier writer/lock hypothesis: there is a measured cross-copy parallelism change to explain before attributing the whole loss to one copy's writer or mutex.

### Concrete source mechanisms

At after product `453a78e3`, `common/rpc-clock.h::CountedRpcStream` delegates to `capnp::AsyncIoMessageStream`; the default `TwoPartyVatNetwork(AsyncIoStream&)` used a `BufferedMessageStream`. The paired child uses its corresponding observed writer/message stream. [Component probe source](tools/read-probe.c++) uses the exact after header and pinned Cap'n Proto dependency, feeds complete preloaded frames, verifies decoding, and counts underlying reads:

| Preloaded frames | Bytes | Default buffered reads | Counted stream reads |
|---|---:|---:|---:|
| 1 | 40 | 1 | 2 |
| 8 | 320 | 1 | 16 |
| 32 | 1,280 | 1 | 64 |

[Probe output](metadata/read-probe.txt). These are component reads, not measured kernel syscalls or an end-to-end ablation.

`node/native-web-socket.h::BodyOutput::sendChunk()` reserves credit, obtains a receipt capability, sends `writeChunk`, retains the credit through the response promise and awaits acknowledgment before the next chunk. `HttpBridge::request()` adds an HTTP-capability bridge. The trace does not show these serializing all requests into one sender; it does show the mechanism adds per-call/per-chunk RPC and lifetime work. Buffered-read restoration and bridge/receipt cost isolation are candidate controlled experiments, subject to the maintainer's decision about subsequent production work. No proposed fix is smuggled into this evidence branch.

## Waiting-call memory

Memory compares the **accepted original before pair**, not the immediate parent. SSE and slow-upstream fixtures are unchanged. Each run records idle, 32 waits, 128 waits and released plateaus, with five RSS/PSS readings per plateau, exact populations, stable PID/generation, binary SHA, complete replies and cleanup guards. Slopes are `(plateau128 − plateau32) / 96`.

Three complementary instruments were required:

- **Child live allocations:** existing static Google TCMalloc hooks, addressed through symbols from the exact executable. No replacement allocator. Fixed append records capture alloc/free, requested size, size class and stack; a known allocation/free self-test, all four markers and zero live-pointer overwrites are mandatory. This backtrace hook perturbs resident memory, so its RSS is not used below.
- **Node live allocations:** node-only gperftools heap snapshots. This replaces the node allocator, so it is used for logical allocation attribution only. Snapshot header totals independently match the parsed stack totals. The actual ordinary child does not inherit that allocator replacement.
- **64 KiB residency:** a separate low-overhead fixed-table hook, original allocators on both processes, no backtraces. It tracks 65,536-byte allocations and queries `mincore` only at the four plateaus. Alloc/free self-tests, complete start/end snapshot markers, successful page queries and consistent live pointer sets are mandatory. It verifies the target `/proc/PID/exe` SHA. Unioned resident pages avoid double counting shared boundary pages. Fork descendants are excluded. This is still instrumentation; the table/hook and allocator reuse can affect RSS.

### Resident result and the apparent contradiction

All units below are KiB per additional waiting call. RSS is from the low-overhead residency runs; requested bytes are from the separate allocation traces. **These columns must not be added as an exact physical-memory ledger.**

| Fixture / process | RSS before → after | RSS delta | Requested before → after | Net requested delta | Other requested delta after removing old 64 KiB term | Old 64 KiB buffer resident slope |
|---|---:|---:|---:|---:|---:|---:|
| SSE node | 113.792 → 134.167 | +20.375 | 168.919 → 130.334 | −38.585 | +25.415 | 8.708 |
| SSE child | 108.917 → 138.833 | +29.917 | 156.953 → 128.475 | −28.478 | +35.522 | 4.083 |
| Slow node | 142.208 → 150.500 | +8.292 | 196.595 → 146.851 | −49.744 | +14.256 | 8.333 |
| Slow child | 117.833 → 126.375 | +8.542 | 167.812 → 122.014 | −45.798 | +18.202 | 4.042 |

[Recomputed table](metadata/memory-summary.json). Each before plateau difference has exactly **96 additional 65,536-byte blocks**; after has no per-wait growth in this size. Allocation stacks place the old blocks at `BufferedMessageStream` construction on both ends. The large untouched tail is not resident, so removing 64 KiB of requested space saves much less than 64 KiB of RSS. New touched metadata can therefore increase RSS while net requested space falls. Arena packing, size-class rounding, page reuse, freed-but-retained memory and instrumentation explain why allocation sums are not an exact RSS decomposition.

### Which allocations changed

Full positive and negative stack differences are in each `allocation-stacks.json.gz`; the exclusive grouping rule is published in [explain-allocations.py](tools/explain-allocations.py). Groups describe allocation ownership in a stack, not independently additive causal mechanisms.

- **Removed:** one 65,536-byte read buffer per call at `BufferedMessageStream` → `TwoPartyVatNetwork`; node path is `NativeRpcSession::start()` / `RuntimeConnection::openThreaded()`, child path is `ThreadedServer::startOrdinarySession()`. Related connection objects also change.
- **New retained 8 KiB request arena on each end:** node stack is `MallocMessageBuilder::allocateSegment()` → `QueuedClient::newCall()` → `HttpService::requestRequest()` → `HttpOverCapnpFactory::KjToCapnpHttpServiceAdapter::request()`. Child stack is `MallocMessageBuilder::allocateSegment()` → `LocalClient::newCall()` → `HttpService::requestRequest()` → `native::HttpBridge::request()`.
- **Additional bridge and lifetime objects:** child SSE stacks attributed to `HttpBridge::request()` total 17.523 KiB/wait, including its 8 KiB arena, a 1,136-byte request coroutine and multiple 1,024-byte local-call/fork/revocation branches. Node bridge-owned stacks total 8.871 KiB/wait in addition to the request arena classified under HTTP service. These sums overlap semantically with RPC and promises, but the published first-match classification counts each allocation stack only once.
- **SSE body/receipt lifetime:** node 5.727 and child 6.164 KiB/wait fall in new native body/receipt stacks. Examples include `BodyDestination`/`BodyReceiver`, capability-resolution branches, byte-stream path shortening and revocation branches. Slow-upstream has no response body in flight at the waiting plateau, so this component is much smaller (node zero in this grouping, child 0.188 KiB).
- **Not new:** the two child 8 KiB JSON document arenas in `Invocation::request` and `Channels`/preparation exist before and after. They must not be charged as new session overhead. The node gateway request coroutine also existed before; it grows from 10,344 to 10,608 bytes, rather than becoming an entirely new 10 KiB allocation.

The complete exclusive category totals and all original stack PCs are available for alternative grouping and review. The residual is not presented as a precisely proven allocator-overhead number. Memory attribution spans the accepted original pair; it does not silently establish that every residual change landed in #255.

## Preserved failures

- Initial pre-workload verifier used `hashlib.file_digest`, unavailable in host Python 3.9; corrected to streaming SHA-256 before any actual timing.
- Three initial ABBA windows failed +1 dispatch; remain invalid, raw arrays retained.
- First writer trace workload passed, but post-run capture exceeded the harness buffer; a fresh diagnostic streamed capture to a file and passed. Both attempts remain.
- Full DWARF symbol export stopped/timed out; partial files remain explicitly incomplete.
- First before-slow child heap trace passed workload guards but missed marker 2 because a signal arrived inside the hook recursion guard. Parser rejected it. The marker path was corrected to an independent fixed-size append; a fresh trace has all four markers and passes. No missing marker was fabricated.
- First two residency attempts failed before workload startup: the forked output drainer inherited the hook but closed its file descriptor. The diagnostic was restricted to its owning PID. Four subsequent workloads passed. The second failure's node error is retained; unrelated service startup chatter is excluded from the public log.

## Recompute and reproduce

1. Verify `SHA256SUMS`. `artifact-provenance.json` maps original artifact SHA to normalized published SHA and decoded SHA. Public text replaces runner-specific paths; compressed binary perf/allocation records are unchanged. Selected default logs contain execution/load-check events; selection is explicitly marked in provenance. Executable/library artifacts are represented by hashes, not redistributed here. Per-run diagnostic library hashes are in `metadata/diagnostic-library-hashes.json`; `tools/modern-hook.c` is the corrected marker implementation, and `tools/resident-hook.c` is the corrected owner-PID implementation. Earlier failures and their library hashes remain distinct.
2. Expand `.gz` files in a scratch copy while retaining their parent directories. Run `python3 tools/summarize.py raw/switch-parent-local-targeted` and the equivalent initial directory. `parse-modern.py <raw/modern-...>` reconstructs live allocations from the fixed records. `parse-node-heaps.py raw` reconstructs the four node differences. `parse-resident.py <raw/resident-...-3>` verifies and recomputes each page snapshot. The invalid original before-slow trace is expected to fail its marker assertion.
3. `summarize-cpu.py raw/after-cpu-fp/cpu-1`, `summarize-scheduling.py` on the same directory, `explain-allocations.py raw`, and `measurement-tables.py raw` rebuild derived tables. Group percentages overlap as documented. Raw perf can be reprocessed with the exact ELFs laid out under a symbol root at `opt/coworkerd/bin/`.
4. For a new run, use independent checkouts at the manifest commits and verify pinned archives, source trees and executable hashes. Configure manifest directory fields for those checkouts and staged binaries. Set `COWORKERD_CLUSTER_HELPER` to the after checkout's `tests/cluster/cluster.mjs`; this explicit path prevents accidentally using a newer harness. `http-targeted.mjs <new-directory> local` requires `inputs.json` and `client.mjs` in that directory and runs the complete `[8,32]` ABBA. The original helper is also included.
5. CPU helpers use the same inputs/directory convention, with `COWORKERD_283_SYMBOLS` pointing to the exact symbol root. The profiler image recipe requires the existing clang19 toolchain image. Heap preparation scripts take `COWORKERD_283_EVIDENCE`; inspect them and stage `inputs/{candidate,accepted-before}` before deriving hooks from symbols. Never copy symbol offsets across binaries. Heap/residency helpers take `<kernel-directory> <sse|slow> <new-readings.jsonl> 128 <baseline|candidate> <memory-inputs.json>` and require `COWORKERD_283_HEAP_PROFILE` pointing at a fresh writable mounted output with its diagnostic libraries and offset file. The source shows the mount/environment contract.
6. Coordinate the shared runner lock before building or measuring. Keep timing, full tracing, heap hooks and profiling in separate windows. Do not weaken dispatch/population/lifetime checks to obtain a result. If a future window includes internal probes, apply the accepted #208 identity-linked accounting protocol and publish the protocol change; do not blindly subtract a counter.

The published copy passed 351 artifact hash/path checks, 16 offline recomputations (including the expected rejection of the invalid marker trace), exact equality of regenerated allocation/residency/throughput tables, and syntax checks for all JavaScript helpers; see [validation.json](validation.json).

The requested measurements and allocation investigation are supplied for review. The remaining causal limitation is the share of throughput loss attributable to the observed copy-count change, read-ahead, extra HTTP/RPC work, and asynchronous serialization. A production optimization or cross-version unsupported pairing has not been attempted.

## Per-call stages and message dependencies

[STAGES.md](STAGES.md) adds matched c32 invocation traces, sampled copy-growth history, and a separately captured warmed-call message graph. The additional measured waiting is between dispatcher preparation and HTTP entry, and between response-header offer and the node callback; JS fetch remains about 5 µs. Parent warm-up reaches a sampled 745‰ as a second owner appears, while after samples peak at 474‰ on one owner. Fixed-copy and one-variable throughput experiments remain outstanding; no production gate or buffering change is included.
