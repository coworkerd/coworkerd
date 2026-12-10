# CPU cost of a constant Durable Object method

Initial finding for [#367](https://github.com/coworkerd/coworkerd/issues/367), input to
[#95](https://github.com/coworkerd/coworkerd/issues/95). Measured 2026-12-10.
This evidence branch changes no product behavior.

On this local ARM64 machine, the constant-object path adds **0.432 ms in the node,
0.137 ms in the ordinary process and 0.333 ms in the durable process** per reply,
compared with a plain response from the same Worker. These are raw process CPU
deltas, not latency components or estimates of removable work. Named CPU stacks
show descriptor JSON processing, Cap'n Proto protocol work and HTTP bridging on
the plain path already; the object path adds binding setup and a second execution.
The node accounts for about 48% of the additional CPU across the three processes.

The long run's original final guard failed because it counted only client calls.
The three extra dispatches are now reconciled to three individually named,
successful internal load probes. **The original exit remains 1**; the reconciliation
is a separate audit, not a rewritten successful run. No measurement was repeated
to obtain a matching count. Sampling has substantial unresolved stacks and does
not support an exact per-function CPU budget.

## Identity and protocol

- Product: unmodified published **0.6.3**, source
  `4cf4e78ca9e2e8653c55d067465158959101c0d8`.
- Kernel: `2c077b9d888ba28e628ce6764d8336e651879ffc`, archive
  `kernel-2c077b9d888b-run-48318232436-1`.
- [identity.json](identity.json) contains the published package/binary identities,
  loaded image identity and harness commit. All downloaded checksums and package
  binary hashes were verified. Docker's loaded ID is the OCI manifest digest;
  the release metadata's image ID is its config digest. Both archive descriptors
  and all rootfs diff IDs agree.
- Single local Docker node, 2 CPUs on CPU set 0–1, 4 GiB RAM; published compose
  configuration. One ordinary process, two idle quarantine processes and one
  durable process. Client uses CPU set 2–3; sampling uses CPU set 4–5.
- One serial HTTP/1.1 keep-alive client. Same Worker serves `ok` directly or calls
  a fixed object's constant `value()` method and returns `ok`. No storage operation
  in the method. [run.mjs](run.mjs) includes the exact fixture.
- Each direct window warms 200 successful calls, waits 100 ms, measures 10,000
  successful replies, then allows a 50 ms completion tail before reading CPU.
  Order: plain/RPC/RPC/plain. Three-second idle windows bracket this sequence.
  The earlier separate pilot used 1,000 replies per window.
- CPU is `/proc/PID/stat` user + system time, all threads in each process, 100 Hz
  accounting. No idle subtraction. All bodies/statuses are checked by
  [client.mjs](client.mjs). Timed reconnects and cgroup throttling were zero;
  PID/start-time and process-generation checks passed.
- These measurements use a different host and release from the issue's original
  0.6.2 report. They do **not** establish a release-to-release improvement or
  reproduce that host's slow clock source.

## Observed CPU and latency

The first table pools the two unsampled 10,000-reply windows of each path. The
latency column is the range of the two window medians, not a pooled percentile.
Quarantine CPU is retained in the JSON, separately from these three processes.

| Path | p50 latency, ms | Node CPU, ms/reply | Ordinary CPU, ms/reply | Durable CPU, ms/reply |
| --- | ---: | ---: | ---: | ---: |
| Plain | 0.333–0.356 | 0.2095 | 0.1860 | 0.0010 |
| Constant object RPC | 1.097–1.153 | 0.6410 | 0.3230 | 0.3335 |
| RPC minus plain | — | +0.4315 | +0.1370 | +0.3325 |

Node idle CPU was 40 ms over 3.058 seconds before, 60 ms over 3.060 seconds after.
Individual process counters have 10 ms granularity. The raw CPU includes ordinary
background work and the 50 ms tail; it is not billed Worker CPU. The direct RPC
CPU of the three processes totals 1.2975 ms/reply, versus 0.3965 for plain.

Separate sampled windows ran for 20 seconds each, after their own 200-call warm-up:

| Path | Replies | p50, ms | Node CPU, ms/reply | Ordinary CPU, ms/reply | Durable CPU, ms/reply |
| --- | ---: | ---: | ---: | ---: | ---: |
| Plain | 55,376 | 0.342 | 0.2057 | 0.1773 | 0.0004 |
| RPC | 15,609 | 1.233 | 0.6849 | 0.3389 | 0.3684 |

These sampled rates are not substituted into the direct table. Full latency
arrays, CPU snapshots and cgroup counters are in [latencies.json.gz](latencies.json.gz)
and [observations.json](observations.json).

## What the stacks show

Perf sampled `cpu-clock` at 199 Hz with 16 KiB DWARF stack dumps, selecting the
three process IDs and their threads. Each 25-second capture includes warm-up,
the timed window and idle margins. Attribution uses **TGID**, not the copy
thread's TID. A single sample from PID 1197 outside the three selected roles is
retained and excluded from their tables. No lost samples were reported.

The following are **inclusive matching sample counts**, independently recomputable
from the full resolved stack text. Columns overlap; JSON is itself Cap'n Proto
work. They are neither additive CPU buckets nor percentages of avoidable cost.

| Path / process | Samples | Cap'n Proto frames | JSON frames | HTTP frames | Binding frames |
| --- | ---: | ---: | ---: | ---: | ---: |
| Plain / node | 1,704 | 642 | 180 | 201 | 0 |
| Plain / ordinary | 1,538 | 889 | 346 | 626 | 0 |
| RPC / node | 1,586 | 616 | 182 | 112 | 51 |
| RPC / ordinary | 801 | 462 | 129 | 250 | 42 |
| RPC / durable | 734 | 509 | 64 | 0 | 0 |

Concrete call paths, available in the complete [plain](plain-stacks.txt.gz) and
[RPC](rpc-stacks.txt.gz) stack exports:

- Plain node JSON appears under `ServerCore::encodeDescriptor`,
  `RuntimeConnection::openThreaded`, `ordinaryRoutingKey`, and
  `ProcessGeneration::pullEvents`. Ordinary child JSON includes `decodeJson`,
  `ordinaryRouteKey`, and `prepareInvocation`. A constant body therefore does not
  imply a bare HTTP forwarder: it still opens an execution and handles its metadata.
- RPC adds node `BindingRpcService` / `BindingBootstrap` paths and ordinary child
  `openBinding` / `NodeBindingDispatcher` work. The durable child has its own
  descriptor, invocation and Cap'n Proto session work even though JavaScript
  returns a constant. Allocator frames occur throughout both paths.
- `waitpid@plt → ProcessPool::Impl::reap → eachGeneration<refresh> → available →
  ServerCore::admission` is present on the plain path. RPC also reaches
  `durableAvailable → DurableDispatch::runHere`. At the shipped product source,
  `refresh()` checks every live generation using `waitpid(..., WNOHANG)` once per
  event-loop turn. Four live generations means four checks per refresh, including
  both idle quarantine children. It is request-path process supervision, not a
  synchronous wait for JavaScript to finish. The original issue's 28 checks per
  request is not recounted by this CPU sample experiment.
- Clock frames include `PeerForwarder::place`, `ServerCore::loadCheck`, execution
  completion, admission and `DurableLog::openObject` through `monotonicTimeMs`;
  another sampled path is `UnixEventPort::wait → PosixMonotonicClock::now →
  clock_gettime@plt`. Source also separates wall time, monotonic time and lease
  `CLOCK_BOOTTIME`; child CPU accounting uses thread CPU clocks. These clocks have
  distinct contracts. The product's `CoarseTwoPartyClient/Server` already use the
  coarse monotonic clock for outgoing-message queue age. This host's samples do
  not quantify the 155 clock syscalls/request on the original slow-clock host.

### Profile limits and symbol audit

The initial sidecar symbol lookup could not find application executables. Also,
perf recorded libc/OpenSSL build IDs from the profiler's mount namespace instead
of the measured image. The profiler's libc build ID is `dfbd3ffa…`; the release
image's is `5f3926d9…`. Both original files remain unchanged.

Offline rendering uses verified package executables and shared libraries exported
from that exact image. `perf inject -b --known-build-ids` supplies their
[actual IDs](exact-buildids.txt) in derived files; `perf script --no-inline --symfs`
renders those files. [audit-perf.py](audit-perf.py) verifies the complete multiset
of SAMPLE record bytes is identical: 3,249 plain and 3,121 RPC records, including
timestamps, periods, registers and captured stack bytes. Inject reordered records
chronologically; the initial sequence-equality check failed for that reason.
[symbol-audit.json](symbol-audit.json) records both file hashes and the equal
sample-multiset hashes. Inline expansion was stopped offline and its partial
output retained; no new workload was run for symbolization.

Even after correction, no named frame is available in 566/1,704 plain node samples
and 524/1,586 RPC node samples; ordinary unknown counts are 191/1,538 and 99/801,
durable RPC 138/734. Kernel symbols and some stripped-library/JIT frames remain
unresolved. The node's sampled periods sum to 8.56/7.97 seconds for plain/RPC,
while its independently measured request-window CPU is 11.39/10.69 seconds.
The capture intervals also differ. Therefore **no scaling of these samples into
an exact CPU-per-function budget is claimed**. They identify concrete work and
candidate boundaries; they cannot prove that supervision or clocks are negligible.

## Extra-dispatch audit

The final ordinary delta was 112,188 versus 112,185 client calls (all measured and
warm calls); durable was exactly 36,209 versus 36,209. The original equality
assertion failed and the run exited 1.

The saved production log contains successful `node-1.1-load-2`, `-load-3`, and
`-load-4` records, all for p0 generation 1, with their initiating invocation IDs
and timestamps. They are spaced about 30 seconds apart, matching load-check
freshness. The before/after load-check counter increased from 1 to 4. Source
`ServerCore::loadProbe()` dispatches the identified internal request through the
same runtime path. Thus client calls + these named probes exactly reconcile the
ordinary count. [dispatch-audit.json](dispatch-audit.json) retains the four log
records, original assertion inputs and original diagnostic-log hash. This does
not remove the original failure or infer a probe merely from equal totals.

## Proposal for #95 and follow-up measurement

1. **Move the whole warm execution path deliberately.** Route lookup alone leaves
   admission, descriptor work, runtime bridging, binding entry and durable dispatch
   on the control owner. These profiles support #95's planned loop-local,
   generation-scoped execution connections and separate binding/durability owner
   work. They do not predict a throughput gain from route lookup alone.
2. **Measure binding connection reuse as a separate change.** In the pinned kernel,
   `openBinding()` constructs a new HTTP client, performs CONNECT, then creates a
   `BindingConnection`; the node starts its Cap'n Proto binding server and opens
   another execution. Reusing a transport per event-loop/target generation may
   avoid repeated setup. Preserve per-call identity, placement, authorization,
   cancellation and lease lifetime; invalidate on generation loss. A direct
   child-to-child channel is a larger ownership/protocol change, not established
   as necessary by these profiles. Compare reused transport against the unchanged
   path before proposing it as the solution.
3. **Treat descriptor processing and supervision as separate candidates.** Count
   descriptor encode/decode operations and bytes before attempting reuse of stable
   metadata. Evaluate event-driven child-exit observation against the current
   once-per-turn refresh, preserving prompt exit and generation handling. On the
   slow-clock machine, count calls by clock kind and caller before changing clock
   resolution; deadline and CPU-accounting clocks must keep their semantics.

The next experiment should retain the current status/body checks and count named
load probes separately from user calls from the outset. For a precise stage CPU
budget, use matched sample/request boundaries and improve the remaining library
and kernel unwind coverage. No production patch or independent speedup percentage
is asserted by this initial finding.

## Recompute

`python3 docs/measurements/367-do-cpu/summarize.py` verifies the evidence hashes,
recomputes latency percentiles and CPU from raw counters, reconciles named probes,
checks reconnect/throttling/process identity, and regenerates [summary.json](summary.json).
It deliberately preserves `originalRunExit: 1`.

The recorded harness is reproducible with Node 22+ and the repository's cluster
dependencies: provide checkout and evidence-output directory arguments to
`run.mjs`, place the verified release under `release/coworkerd-0.6.3-linux-arm64`,
and preload the named images. `run.mjs` is retained as executed, including its
incomplete original count guard and initial symbolization command. Do not use
those two parts as a corrected future protocol. Raw perf files and full private
cluster diagnostics are retained locally; the branch publishes complete resolved
sample stacks, source scripts, counters, latency arrays, hashes and audit receipts.
All observed failures and offline corrections are listed in [failures.json](failures.json).
