# Bounded session reader and streamed-response evidence

This follows review7379920876. Candidate [`53ec2513c16efc100e5e6ab8e16ae31700dd9be0`](https://github.com/coworkerd/workerd/commit/53ec2513c16efc100e5e6ab8e16ae31700dd9be0) bounds each held read to one completed tracked write, even if the output queue is replenished. It also rejects a held read if its unsettled write is discarded. The earlier398654649 measurements remain separate and are not used as measurements of this revision.

Product is unchanged fixed main `1e4192a4a6adf4faaa4d86cd3afb5f6de197c701`, tree `432926d1d2e77f989ac66b094c49477348958b80`. Control kernel is published `9f375320addb8a8986d11d97540d25da45d726d7`, child SHA256 `7ea1e83c60664c2ccd076e9226c7ceb1925ff449c994365705bd7b68962efa75`. Candidate child SHA256 is `e5a4c18a6f5f5c712c740cbde26e67d28ffd48c910be3d4a9c851a6c47f12c07`. The same product/companion binaries, limits, routing and #296 registration/reselection fixes are used on both sides. All executable hashes are in the per-batch inputs and matching pre/post records. This remains an evidence branch, not a production PR.

## Qualification and the bound

The original two Cap'n Proto RPC suites, threaded-server-test@, and ten boundary tests passed. A separate executable compiled the exact production node CountedRpcStream header with the candidate: it received a complete4MiB reply while its outgoing4MiB request remained blocked. This directly tests the peer property documented in the header. A pipe-close test reads the first1024bytes of a4MiB write and then closes the peer; both write and held read reject DISCONNECTED. It is a deterministic asynchronous-pipe close, not a TCP-reset test.

The continuous-output test never empties the queue and manually delays each write. Each read resumes after one write. The real message-stream test reads an actual RPC Call after the first completed4MiB reply and its Finish after the second, despite the permanently nonempty queue predicate. The bound is a number of completed writes, not a wall-clock timeout for an unresponsive peer.

Write cancellation is explicit: a per-write lifetime guard rejects a surviving held read when a write promise is discarded without settlement. Tests cover both direct cancellation and destruction of a real TwoPartyVatNetwork with an outstanding write. The guard's settled flag distinguishes a finished prior write from a later active one. The pinned rpc.c++ teardown audit and normal serveExecutionSocket ownership order are documented in [AUDIT.md](bounded-audit/AUDIT.md).

Two real RPC networks share one KJ event loop in the fairness test, matching the multi-session scheduling topology. Both queued writes begin before the end marker for the first idle-queue pass, even while either peer remains slow. KJ evalLast is idle-only and LIFO; newly ready ordinary callbacks run before remaining idle callbacks. Thus this is a first-idle-pass guarantee for the tested queued sessions, **not** a universal next-event or wall-clock guarantee if unrelated work indefinitely keeps the loop ready. No scheduler or dependency patch is introduced to claim such a bound. This limitation is part of the review response.

Initial test compilation errors and the separate node test's C++20 command error are retained. The API usage and command were corrected, and the affected tests then passed. The final idle-pass marker changed only tests after the candidate child build; its header hash exactly matches the built input. The final ten-test log is included. The standalone node test was rerun only for its C++23 command correction; already-passed unrelated suites were not repeated.

## Small response: independent revised-candidate ABBA

Fresh control/candidate/candidate/control clusters, c8 then c32 in each, original13-byte response,2s warmup/6s measured, CPUs0–5/six-core quota,4GiB node, fixed Node22 ARM64 client image. Eight of eight windows passed all complete-reply, routing, dispatch/probe, PID/generation/hash and no-reconnect guards. No lifecycle polling in these primary windows.

| Clients | RPS control → candidate | Change | Full-response p50 ms | Full-response p99 ms |
|---|---:|---:|---:|---:|
|8|4639.53 →6667.06|+43.70%|1.671 →1.135|2.258 →2.114|
|32|4212.54 →6767.40|+60.65%|7.304 →4.464|18.325 →8.393|

## Streaming: failed allocating fixture and independent reusable-chunk fixture

The first streamed ABBA allocated a fresh64KiB Uint8Array on each pull,64 allocations per4MiB response. Five of eight windows failed: the four c8 windows plus the first candidate c32 window. There were509 invalid replies over warmup+measurement; server logs contain508 partial-response MEMORY_LIMIT_EXCEEDED exceptions (101/167/136/104 by trial), and the first control also returned one HTTP503. Those counts are not a per-request identity join. All partial-response exceptions found have the same memory-limit category. Full window records, failure summaries, raw latencies and selected error log rows with line numbers are preserved. The whole batch is unsuitable for a comparative performance claim; its three clean cells are not pooled here. The original helper's summary.json is retained as an unmodified artifact, including its invalid list, not as an accepted comparison.

A separately declared ABBA changed only producer allocation: one immutable64KiB Uint8Array is allocated per request and enqueued64times without mutation. Total4MiB body size,64KiB chunk size, content length, concurrency, durations, CPU/memory limits and validation remain unchanged. Every returned byte is checked against ASCII'a', along with exact length and status. This fixture isolates streamed transport with less producer allocation pressure. Its success does not resolve or exonerate the allocating-producer failures, which occurred on both control and candidate.

All eight reusable-chunk windows passed. TTFB is request-start to the **first body data callback**, not receipt of response headers. Values are raw client monotonic-clock measurements. Throughput counts validated complete-body bytes; elapsed time includes draining in-flight requests as in the original protocol. No state polling or stage/wire trace is active.

| Clients | Validated MiB/s control → candidate | Change | RPS control → candidate | TTFB p50 ms | TTFB p99 ms | Full-body p99 ms |
|---|---:|---:|---:|---:|---:|---:|
|8|1261.33 →1641.09|+30.11%|315.33 →410.27|1.784 →1.230|2.424 →2.057|30.277 →24.542|
|32|1414.82 →2093.61|+47.98%|353.70 →523.40|6.622 →3.127|8.860 →5.741|104.863 →73.123|

These are single-runner, single-fixture ABBA observations with two windows per cell. Byte validation and producer behavior contribute to the measured workload. They are not general streaming performance guarantees, and allocation-heavy producers remain outside the successful result's scope.

## Revised-candidate copy split, separate small-body diagnostic

A separate four-window diagnostic samples the existing HTTP state endpoint after each250ms pause. It passed all guards; its rates are excluded from primary results. There are35–40 samples/window, average sample requests14–19ms, maximum31ms. No process-memory capture is used.

| Side / clients | Maximum sampled copies | Owner1 / owner2 settled deltas | Share | Sampled CPU peak permille |
|---|---:|---:|---:|---:|
|Control /8|1|37262 /—|100%|510 /—|
|Control /32|1|32839 /—|100%|544 /—|
|Candidate /8|2|32507 /19713|62.25% /37.75%|777 /791|
|Candidate /32|2|27468 /26088|51.29% /48.71%|832 /828|

The distributions cover warmup plus measurement, not the exact six-second timer. Initial owner counters are subtracted, observed counters are monotone, starts account for new owners, and all summed deltas equal validated replies with zero internal probes. They remain aggregate lifecycle counters, not per-call owner identities. CPU maxima can miss peaks and need not be simultaneous. No copy distribution is inferred for the streaming fixture from this small-body diagnostic.

## Reproduction and integrity

`BOUNDED-STREAM-PROTOCOL.md` records the separately declared fixture change. Each batch contains the exact helper/client/inputs, raw per-reply latency arrays, raw TTFB for streams, status/error records, and before/after binary hashes. `artifact-manifest.json` maps original hashes to path-redacted/compressed published hashes. Selected probe records preserve full original-log hashes and exact source line numbers; original complete logs remain retained locally. `LOCAL_ROOT/` replaces the private home prefix and needs runner-specific substitution for reproduction.

Run `python3 verify.py` to check all published artifact hashes, recompute successful-batch quantiles/rates/TTFB, verify20 successful windows, retain the5 failed windows, and check copy conservation. It emits no pooled rates for the invalid allocating-stream batch. Run `node verify-probes.mjs` to replay all28 probe-accounting decisions, including invalid windows, and verify all pre/post executable hashes match. `recomputed.json` contains the derived values. The old #308/#316 failures and pre-#296 invalid experiments keep their original classifications. No memory-attribution rerun or production fix is bundled here.
