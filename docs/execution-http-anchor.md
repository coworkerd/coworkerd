# What does a warm HTTP GET cost on one core?

This [#1157](https://github.com/coworkerd/coworkerd/issues/1157) experiment follows [the scale study](execution-scale.md). We changed the priority to completed and verified HTTP requests per second and server CPU microseconds per completion. We still test streaming, WebSocket lifecycle, and accounting. The product keeps one independent thread per attached execution environment. The changes leave pressure policy, idle deadlines, process count, runtime pin and GC policy alone.

## Four servers, one workload

A single warmed route returns `default/idlews`, a fixed 14-byte response. The Worker module is `export default { fetch() { return new Response('default/idlews'); } };`. The Node.js handler for the measured route is `res.end('default/idlews')`. It is the archived bare `node:http` server, including an unused upgrade listener. No WebSocket is connected. The platform runs one ordinary execution process. The standalone release uses `workerd serve` with the same module. Neither direct server implements the platform's scheduling, multiplexing, per-call accounting or failure handling.

| Service | GET/s | Range across windows | CPU µs/request | Server core | P99 ms | P99.9 ms | Max ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| Node.js 22.24.0 | 115,007 | 107,773–120,803 | 7.02 | 80.4% | 0.18 | 0.50 | 3.15 |
| Standalone workerd | 54,126 | 36,921–55,218 | 17.10 | 92.3% | 0.35 | 2.19 | 145.51 |
| Platform before | 6,494 | 6,214–6,722 | 148.81 | 96.6% | 2.22 | 10.24 | 25.365 |
| Platform after | 6,727 | 6,449–6,923 | 143.45 | 96.8% | 2.15 | 10.28 | 116.80 |

Three independent process starts per service, with order varied by round. Each start has two windows of 65,536 responses, with 32,768 and 4,096 warmup requests respectively. Rates and CPU use the median of six windows. Percentiles pool 393,216 client timings per service, with nearest ranks and no trimming. Two windows within a boot are correlated. The 3.6% throughput difference has overlapping ranges. The final build had 19 requests at or above 50 ms, the baseline had zero, and standalone workerd had eight. The longer individual stalls deserve investigation even though P99.9 moved very little.

Linux arm64 VM, loopback HTTP/1.1, no TLS, application I/O or compression. The server group shares CPU 2 with a one-core quota, 3,500 MiB memory limit and no swap. The driver runs separately on CPU 1. Benchmark-specific process sandbox and syscall isolation are disabled. Eight preconnected sockets each issue one GET /w0/ping at a time, with no pipelining. The driver checks HTTP status, Content-Length and the entire body before issuing the next request. Server-generated headers can differ. This is a closed-loop load with a concurrency limit. It measures neither production capacity nor the queue under a fixed arrival rate.

The older Node.js observations were real. The first window on three starts using `http.get` and an Agent gave 24,208, 25,302 and 24,569 requests/s. The later median was 39,091. Replaying the original method here gave 21,990 early and 42,143 warmed. In the latter window the client used 89% of its core and the server used 51%. With prebuilt requests and a simple response reader on `node:net` the same service reached 114,396/s in calibration and 115,007/s in the equal-work comparison. Calibration at width 32 reached 116,838/s. These are observed rates for this host and request shape. Even the improved driver leaves some server CPU unused.

## Where the time goes

| Linux CPU µs per verified GET | Before | After |
|---|---:|---:|
| Ingress process | 87.10 | 82.15 |
| ↳ control thread | 40.00 | 40.19 |
| ↳ accepting thread | 46.76 | 41.59 |
| Execution process | 56.95 | 56.35 |
| Full server group | 148.81 | 143.45 |

The process estimates sum per-thread `schedstat` deltas for surviving tasks. The group uses `cpu.stat` less the observer's CPU. It includes helpers and work by threads that exited during a window. Sampling boundaries and independent medians also affect the sum. These figures measure CPU consumed, not elapsed time on an individual call. The 82 µs attributed to ingress alone exceed the full CPU cost of serving the module directly by a factor of almost five. Even free execution would leave a substantial gap. The 56 µs on the execution side includes the platform work around the JS call. The difference between the two Worker configurations cannot all be assigned to IPC.

A separate diagnostic relink of the entry executable sampled CPU stacks on the two principal threads over startup, warmup and 49,152 GETs. It is excluded from all timings. In the baseline, placement and preparation accounted for about 39% of **control thread** samples, usage and logs 15%, completion state 9% and descriptor construction 9%. On the **accepting thread**, generic RPC machinery accounted for 31%, KJ scheduling and promises 22%, and HTTP machinery 19%. Each stack is assigned once by a symbol rule. These are approximate categories with different denominators, not estimates of removable cost.

## What we changed

1. A live execution session already owns a successful registration. In [openThreaded](../node/native-execution-transport.c++), only a miss constructs the wait for registration with a timeout and an interruption watch. Retired sessions and invalid leases are still rejected. A new Open still has its own receipt and deadline.
2. When the executor has already supplied a complete bounded fixed response, [the local bridge](../node/native-web-socket.h) used to reconstruct a stream at ingress, then send headers, write the bytes and finish it. [The local adapter](../node/execution-http.h) now opts into [one call with the complete reply](../patches/capnp-http-inline-response.diff). It accepts a valid nonempty body of at most 65,536 bytes on that path. The acknowledgement waits for the actual downstream write. Cancellation still tears down the write and releases credit. A receiver ignoring the optional field returns a stream. Only the body and end go to that stream. An error never retries the operation. HEAD, streaming responses, upgrades, and the existing interprocess protocol retain their own paths.
3. On the [runtime side](https://github.com/coworkerd/workerd/commit/6b7fd5d2e53cba486ea7949c706fe24ad5bd5a71), an earlier armed idle check can cover a later quiet transition. Reuse that check instead of writing to the thread's wake socket every time. A changed deadline, draining, or retirement can still require a wake. This preserves the one-second idle policy.
4. A [separate correctness change](https://github.com/coworkerd/workerd/commit/4b75fd5e4ad6407d441ab1bb81d6460f775053a4) checks the synchronous memory result at the end of ordinary Worker startup before publication. While running the suite we observed a 40 MiB startup succeed against a 32 MiB cap. Three individual reruns and a full rerun passed before this fix, and earlier runs on other builds show the same failure. The missing check is reproducible in isolation. The timing of that particular failure was not traced.

## Does this help when requests are spread over many Workers?

The second experiment loads 768 Workers from one tenant. Every GET returns `request.cf.workerId`, checked against its intended Worker. This verifies routing across the application set. It changes the module and response from the previous experiment. No socket is upgraded. Each start runs first, last, rotate, blocks of 16, rotate, first, with 1,536 warmup GETs and 8,192 measured GETs at width eight for each window. The permutation uses step 127 modulo 768. Three starts per build.

| Destination | Before GET/s | After GET/s | Before CPU µs | After CPU µs | Before / after P99.9 ms |
|---|---:|---:|---:|---:|---:|
| First | 5,117 | 5,344 | 189.0 | 181.6 | 18.13 / 21.94 |
| Last | 5,760 | 6,143 | 167.5 | 157.6 | 6.23 / 8.87 |
| Change every request | 3,294 | 3,941 | 297.6 | 247.9 | 23.39 / 8.83 |
| Change every 16 | 4,276 | 4,243 | 227.2 | 228.9 | 13.92 / 20.24 |

When changing every request, all six timed windows on both builds began and ended with 768 copy threads, with zero copy thread starts. Ingress went from 153.9 to 125.1 µs and execution from 138.7 to 117.2 µs. Baseline rates varied from 2,710 to 3,761/s versus 3,701 to 4,105/s after. The 19.6% median gain is workload-specific. It would be unsound to attribute it to a single change. The fixed window order also confounds first versus last position with time since warmup.

Changing every 16 lengthens the interval between requests for a given Worker, allowing threads to retire under the existing one-second policy. The three measured windows had 1,248 / 1,210 total thread starts with no additional isolates created. The group CPU measure includes that cost. A breakdown based on surviving threads would undercount it. Performance here was flat with a worse tail.

[The previous study](execution-scale.md) held 783 WebSockets across 768 Workers. HTTP concentrated on one Worker improved from 4,764 to 6,127/s (+28.6%) and spread HTTP from 3,728 to 3,903/s (+4.7%). The corresponding echoes improved from 27,977 to 39,643/s (+41.7%) and from 14,885 to 16,149/s (+8.5%). An echo reuses a prior dispatch. Every new GET still executes the placement, permission, dispatch and completion cycle even on a reused TCP socket. Echo and request rates have different concurrency and units.

## The remaining design question

Follow the successful registered ordinary-HTTP path.

1. [ServerCore](../node/serving/server-core-execution.h) constructs a typed invocation and [encodes the fields as JSON](../node/invocation-json.h).
2. [The native transport](../node/native-execution-transport.c++) opens an attempt on a session. [RegisteredExecutionBootstrap::open](https://github.com/coworkerd/workerd/blob/4b75fd5e4ad6407d441ab1bb81d6460f775053a4/src/workerd/threaded/threaded-server.c%2B%2B#L12350) parses the descriptor to check the attempt and decide acceptance. It [moves the original string](https://github.com/coworkerd/workerd/blob/4b75fd5e4ad6407d441ab1bb81d6460f775053a4/src/workerd/threaded/threaded-server.c%2B%2B#L12491) into a one-use invocation.
3. [The result](../node/native-execution-transport.h) normally already contains a direct HTTP capability. Older peers can still use the dispatcher. [HttpBridge](../node/native-web-socket.h) submits the actual HTTP request on that capability. [Invocation::request](https://github.com/coworkerd/workerd/blob/4b75fd5e4ad6407d441ab1bb81d6460f775053a4/src/workerd/threaded/threaded-server.c%2B%2B#L13330) enforces one use and parses the descriptor again. Local promises can queue work in advance. These are two logical calls, not evidence for two full unoverlapped round trips.
4. The response and final accounting can finish at different times, e.g. with `waitUntil`. Downstream cancellation, resource release and reporting must still converge exactly once.

The next boundary worth testing is a single operation on an already registered session for ordinary bodyless HTTP. Send the selected version, unique attempt, varying invocation fields and request together. Resolve the version against a validated registration. The executor must validate once and either refuse before dispatch or take ownership of the call. Only explicit proof that execution never began permits reselection. A lost reply after acceptance must never silently replay user code. Use the existing stream and cancellation paths for data that outlives the initial call. Keep per-call CPU ownership, tenant separation and the ability to rotate versions. A shared session cannot confer a different tenant's rights.

This would remove a one-use service exchange and duplicated decoding. Keeping the parsed message arena alive for arbitrarily pending invocations would trade CPU for retained memory. The change needs tests for release after refusal, disconnect before and after acceptance, response backpressure, stale placement, version change, billing, and mixed peers. Its gain is unmeasured. The current branch still has both calls.

## Independent component check and regression coverage

After the main experiment we ran the identical single-route driver with all four combinations of the two ingress builds and the two runtime builds. The second round reversed the first. Each combination has two fresh process starts, four windows, 262,144 verified responses. The following measurements are separate from the primary comparison.

| Ingress | Runtime | GET/s | Group CPU µs | Ingress CPU µs | Execution CPU µs | Max ms | ≥50 ms |
|---|---|---:|---:|---:|---:|---:|---:|
| Old | Old | 6,331 | 152.62 | 89.25 | 58.39 | 37.65 | 0 |
| Old | New | 6,218 | 155.18 | 91.08 | 59.08 | 47.39 | 0 |
| New | Old | 6,631 | 146.13 | 83.90 | 57.25 | 55.41 | 2 |
| New | New | 6,651 | 145.75 | 83.47 | 57.37 | 27.96 | 0 |

Changing ingress improved throughput by 4.7% with the old executor and 7.0% with the new one. Changing only the executor yielded −1.8% and +0.3% respectively. This supports localizing a modest single-route improvement to the ingress changes together. It does not establish separate gains for each edit or explain the 768-Worker result. The new pair did not repeat the very long stalls in this run. Two slow responses in the mixed pair mean the tail remains an open question.

After the changes the diagnostic sample contained 1,895 control and 1,970 accepting stacks. Selection and preparation account for 40.5% of control stacks. The accepting side still spends a large fraction in RPC (30.8%) and KJ (22.8%). Optimizing the bounded reply left the front half of the dispatch protocol intact.

The control revisions are node `b588ee24` and [runtime `ab087aaa6`](https://github.com/coworkerd/workerd/commit/ab087aaa63f44df509ad4006c31caafbb8a29602). The candidate is node `f671472e` with [runtime `4b75fd5e4`](https://github.com/coworkerd/workerd/commit/4b75fd5e4ad6407d441ab1bb81d6460f775053a4), on `cow-b/1157-http-anchor` in both repositories. Source manifests were checked against these commits. The new runtime must be supplied separately when reproducing the paired measurements.

The final runs passed 46 distinct entry tests and 544 runtime tests. The latter include a pre-existing expected reproduction of a V8 shared-cage failure with four simultaneous near-GiB objects. It is still unresolved. Ten HTTP API cases matched, 190 WebSocket frames including closes were verified, and the slow-reader, half-close and auto-close checks passed. After 33 seconds of silence, two WebSockets still received callbacks and used their service bindings. Leases and pins returned to zero. The independent CPU billing test saw 4,251.707562 ms summed charges and 4,251.708 ms tenant delta. These checks cover selected behavior and cannot certify all deployment configurations.
