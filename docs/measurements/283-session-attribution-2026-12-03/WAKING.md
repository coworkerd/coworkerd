# Initiating wakes, blocked operations, and response batches

The after pair executes in alternating node/copy phases. The new evidence narrows that observation: the copy mostly sleeps in `epoll_pwait` with application calls outstanding, resumes promptly when the node writes, and emits response headers in batches after processing the batch's HTTP calls. The parent usually interleaves response writes with further HTTP processing. This establishes the scheduling/message picture requested in issue #283; it does **not** yet prove that changing the batching policy recovers production throughput.

The original, uninstrumented-kernel scheduler result remains [SCHEDULER.md](SCHEDULER.md): simultaneous node/copy CPU time was 71.995% for the parent and 3.527% after. The present diagnostic capture reproduces the direction (73.948% / 2.790%) but is a separate protocol with substantial path/stage/wire/syscall instrumentation. Its rates and latency magnitudes must not be pooled with the production ABBA measurements.

## Exact pairing and collection

| | Parent, one-copy control | After |
|---|---|---|
| Product base | `683f1a2007d47c863fd041b76d45251f39ad267d` | `453a78e3419a1fe53798dc4be6251e869383a1b3` |
| Product evidence source | `1e6d54852fa177079acdb7c9ad6a3bb9979130d6` | unchanged product base |
| Node SHA-256 | `7204b4220586ed21c27a5cb84a45b750256808d246f26f2b85bf31619db129c0` | `933532704e1446ea418299bea293adc38f15d3169e389795b5b45dc29de59126` |
| Kernel base | `abdcb25860244b46c93becee2041e96b2372af39` | `a191065a2ea566437010612732a1acac3e59219b` |
| Diagnostic kernel source | `047d39f3d6bf7df1cbe30b45029cda77a9d5e2ed` | `32575cd88fa569343ebe6040d4be629798fc174c` |
| Diagnostic child SHA-256 | `e9461d52c605b61f39d48970586010513dd57b00245add4a07cf4b04d4177fdb` | `53a725ac3c76a97e4966e1dd5c6ac1cc26e0235c18c3c70631a0cf0f23f822c1` |

Inputs, preflight hashing, running node/child endpoint hashes, namespace/host thread maps, workload guards and exact monotonic window boundaries are retained under `raw/scheduler-batches-3/`. The parent control changes its inherited ordinary-copy capacity only; the OS allocation remains six CPUs. No pipelining or buffered-read change is enabled.

Each side uses local c32, a two-second warmup and two-second measurement, CPUs 0–5 and a six-CPU quota. Recorders use CPUs 6–9 and write into VM tmpfs, exporting only after normal completion. All 10,292 parent and 6,498 after measured calls have complete replies, route/identity/dispatch guards, nine child stages, and unique wire-header associations. There is one observed copy per side and no probe adjustment.

Both full scheduler streams and both raw syscall streams have zero duplicate samples, zero lost records, and continuous per-CPU scheduler chains. Syscall collection uses per-CPU rings with a kernel filter selecting the existing node/child TIDs; the measured node and copy TIDs are checked against that saved selection.

## Sleeps while calls remain outstanding

An outstanding call is an ingress interval `[received, response-end)`, reconstructed from the complete node path log, including warm calls that cross the measurement boundary. Only sleeps wholly contained in measurement are included below; counts with no outstanding call are separately retained.

| Thread and pair | Sleeps with outstanding calls | Blocked operation | Sleep median / p99 | Initiating wake to running median / p99 |
|---|---:|---|---:|---:|
| Parent node | 1,759 | 1,740 epoll; 19 futex | 57.584 / 1,786.500 µs | 13.250 / 39.208 µs |
| Parent copy | 316 | 178 epoll; 137 futex; 1 syscall 226 | 20.750 / 772.667 µs | 11.959 / 38.458 µs |
| After node | 7,049 | 7,040 epoll; 9 futex | 82.292 / 820.917 µs | 12.500 / 27.917 µs |
| After copy | 416 | 409 epoll; 7 futex | 1,328.166 / 6,491.667 µs | 13.875 / 42.125 µs |

Every included sleep has exactly one initiating `sched_waking`, one activation `sched_wakeup`, and a subsequent switch-in. A wake can begin just before the target switches out; pairing is therefore across the full target event stream, not restricted to timestamps after switch-out. Runnable preemptions are not classified as sleeps.

The after copy's 409 epoll sleeps are initiated by the node during a `writev` on its stable socket. Write entry to copy running is median **19.291 µs**, p99 **48.333 µs**; write return to running is median **7.917 µs**, p99 **34.667 µs**. Negative return-to-running minima are retained because the peer can run concurrently before the writing syscall returns. These measured intervals are much shorter than the copy's millisecond-scale wait before the wake. This is evidence of waiting for peer activity, rather than a millisecond-scale scheduling delay after a wake.

Do not count every copy-to-node wake as an RPC response. Of the after node's 6,991 peer-initiated sleeps with calls outstanding:

- 6,095 are initiated during writes to child FD 3, the **execution event pipe**. Both pipe ends are independently matched by inode in the before/after FD maps; product source defines `EVENT_FD = 3` and drains it in `watchEvents()`.
- 405 are initiated during `writev` on the stable child socket. Write entry to node running is median **20.084 µs**, p99 **33.417 µs**.
- 491 are initiated while the copy reads that socket. These are reported as read-context wakes, without pretending that a response write was observed.

The remaining wakes come from other recorded contexts. All rows retain the initiating thread, activation context, blocked syscall, current waker syscall, and timing. In particular, the remote activation's idle context is not mislabeled as the initiator. Parent wakes differ: the copy is often initiated by child main-thread activity and connection teardown, so its direct node-write subset is small and is not presented as a comparable population-wide write latency.

## Calls and replies per activation

A copy activation episode starts when it resumes after sleeping and ends at its next non-runnable switch-out. Runnable preemptions do not split it. Two episodes intersecting each window boundary are explicitly partial and excluded from complete-batch counts. Every in-window HTTP-decode and header-capture event is assigned; the three unassigned setup calls per side lie outside measurement.

| Complete episode statistic | Parent | After |
|---|---:|---:|
| All complete episodes, including zero-call episodes | 315 | 416 |
| Episodes containing both HTTP decodes and response-header writes | 136 | 363 |
| Median HTTP calls in those nonempty episodes | 50.5 | 31 |
| All response headers after the episode's last HTTP decode | 5 / 136 | **363 / 363** |
| All headers in one stream-write submission | 1 / 136 | **363 / 363** |

Parent episodes can contain more than c32 calls because clients replenish completed calls while the copy keeps running. They are not a claim that more than 32 client requests are outstanding at once. The parent interleaves header transmission with subsequent HTTP decoding in 131 of the 136 nonempty complete episodes.

For after, all **6,498** measured headers map to **363** write batches. A further syscall join proves each such batch has exactly one successful `writev` on the same stable socket, and its returned byte count equals the sum of every captured RPC frame in that batch. This distinguishes a captured buffer from an actual socket write. Header-offered to actual socket-write entry is median **1,979.125 µs**, p99 **3,750.000 µs**. Actual socket-write entry to the node's header continuation is median **1,697.584 µs**, p99 **5,443.708 µs**. These are instrumented diagnostic measurements, not estimates of uninstrumented production latency.

For every one of the 363 batches, the latest read on that same copy socket before the actual write returns `EAGAIN`, and that read ends after the batch's last HTTP decode. Thus this capture directly observes the read side reaching “would block” before headers depart; it does not infer that boundary merely from the last decoded call. The median EAGAIN-return to write-entry gap is 609.292 µs (p99 799.167 µs), which includes diagnostic capture overhead and is not a production delay estimate.

![Fixed 20 ms scheduling and message slice](raw/scheduler-batches-3/wake-batch-timeline-v2.png)

The plot uses a fixed slice beginning one second into each measurement. Purple markers show each header's first captured piece in a stream-write batch; capture itself precedes the underlying syscall and can spread across the batch. The actual syscall join above does not use those markers as if they were syscall entry times.

## Interpretation and next isolating change

The kernel's pinned Cap'n Proto dependency is `4eefccbcf5ea704981a509005ce4f991cf93054f`. Its `TwoPartyVatNetwork::OutgoingMessageImpl::send()` queues messages and schedules the connection's write with `previousWrite.then(... evalLast(...))`. The source explicitly describes delaying small messages to batch them. The node separately pins `59cc025fa0c04d083aafb57604a28e72eb506037`; neither dependency is silently substituted for the other.

The observed response batches and loss of overlap make that deferral a concrete candidate for a single-variable scheduling experiment. They do not yet establish that `evalLast`, rather than a coupled read or continuation dependency, accounts for the throughput regression. The next useful experiment is a narrowly recorded child-side flush scheduling change, with the original product, admission/growth gates and production-style c8/c32 ABBA protocol retained, then a matching check that overlap changes. No production fix is included here, and no recovery is claimed.

## Failed collection and decoder boundaries

All failed captures and parsers remain preserved:

- The first combined diagnostic has valid scheduler and all-call wire/stage joins, but its candidate per-process syscall recorder contains a duplicate **entry** after measurement on node main. It is not deduplicated or used as a clean whole syscall stream. The separate earlier production-kernel overlap report's duplicate was an **exit** on child main; these are different records.
- The next attempt omitted the new directory's diagnostic enable/wire markers. Both stage/wire captures are empty. It is invalid for the requested combined protocol, and its extra marker-file checks make it unsuitable for a performance comparison. The final attempt checks both markers before starting.
- `perf script` can abort while processing type-17 kernel-symbol metadata. The direct decoder reads every original syscall tracepoint sample without symbolizing instruction pointers; metadata and originals remain untouched. All 2,074,907 samples decoded by perf before its metadata failure in the validation capture match the direct decoder's PID/TID/CPU/time/event/syscall/arguments exactly. Remaining samples are decoded from their raw fields; duplicate/lost guards remain mandatory. The successful final streams contain 5,604,618 parent and 3,365,450 after syscall samples.
- Syscall pairing permits an initial exit only before that thread has any recorded entry, representing a syscall already active when capture began. Later unmatched exits or nested entries fail. End-of-capture open syscalls and initial boundary exits are saved explicitly. This does not invent an entry time for an unknown boundary call.

## Recalculation

`raw/scheduler-batches-3/` contains full call/stage and wire correlations, frame metadata/envelopes, target scheduler selections with source line numbers, selected syscall text, FD/thread maps, integrity results, workload endpoints and all summaries. Large text/binary artifacts are deterministically gzip-compressed. `metadata/waking-raw-inventory.json` hashes retained full VM perf streams and original wire archives; unrelated full VM scheduling activity is not published.

The tools under `tools/waking/` decode the original records, join messages, reconstruct sleep/wake episodes, count outstanding calls, classify pipe/socket operations, and generate the plot. `validate-waking-publication.py` independently reconstructs all CPU intervals from published target transitions and verifies the running node/kernel hashes. A replay using only published selected events reproduces every field of all 2,075 parent and 7,468 after sleep/waking/activation/run rows, including blocked and waker syscall fields; see `waking-replay-validation.json`. The provenance manifest maps every published artifact to its original and normalized hashes; `SHA256SUMS` covers the report.
