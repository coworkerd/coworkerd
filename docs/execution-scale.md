# Which parts of a request actually require coordination?

This [#1157](https://github.com/coworkerd/coworkerd/issues/1157) experiment follows [transport and JS turns](transport-turns.md). It compares node `e917d179` and [runtime `4576a9d13`](https://github.com/coworkerd/workerd/commit/4576a9d13e9e78b5c81162d815fd30ecb3339d08) with node `b588ee24` and [runtime `ab087aaa6`](https://github.com/coworkerd/workerd/commit/ab087aaa63f44df509ad4006c31caafbb8a29602). Both branches are `cow-b/1157-scale`. The release kernel pin is unchanged. The tables compare `itm-wtp` with `ise-wsd` unless specified. `isr` is node `5a8d7efa` immediately before the change in report decoding. `wsc` is the runtime before watchdog changes.

The routine work of one copy used to involve all copies in two ways. Preparing diagnostics took time under the same directory lock that a registered call needed twice. Entering JavaScript woke a process-wide CPU monitor even when a check was already due sooner. A third, independent error could send traffic off the node altogether. A selected tenant version was looked up again in a global index that does not exist for the object-store catalog.

The final intervention concerns ownership in time. The ingress observer already read completion records immediately. It put off decoding them until another operation such as the one-second supervision pass needed them. With thousands of completions this periodically monopolized the control thread. The ordinary observer now drains available bytes, parses whole rows and keeps an unfinished line. Existing prepared CPU usage still holds charges until dispatch decides. Supervision, recovery, status and exit continue to consume evidence through the same path. Durable calls lack this preparation step and quarantine carries probation decisions, so both retain their old decoding schedule. The work of applying accumulated events remains periodic. A backlog can still make one drain expensive.

## Who owns each decision?

| Question | Owner | When other actors participate |
|---|---|---|
| Is this exact copy accepting work? | Its mailbox, on the registered session's event loop | Selection still uses the directory. A saturated copy can request a fresh selection. |
| Is a CPU check needed earlier? | The process watchdog, under its existing mutex | A new earlier deadline or known failure wakes it. Every turn still registers, accounts and synchronously retires its entry. |
| Can a process drain? | The ordinary manager | It reads current counters on every pass, independent of reuse of the diagnostic text. |
| Can historical secret values be forgotten? | The ingress secret dictionary | A sent holder or pending recovery still requires process evidence. Timeouts and compaction always run. |
| Is a local version warm? | The process pool for the selected Worker ID and definition hash | Placement still applies membership, admission, quarantine, subcall policy and the configured home probability. |

## Where to review the code

- The [registered session](https://github.com/coworkerd/workerd/blob/ab087aaa63f44df509ad4006c31caafbb8a29602/src/workerd/threaded/threaded-server.c%2B%2B#L12410) and [saturation recheck](https://github.com/coworkerd/workerd/blob/ab087aaa63f44df509ad4006c31caafbb8a29602/src/workerd/threaded/threaded-server.c%2B%2B#L6964) define when an open touches the directory.
- The [watchdog](https://github.com/coworkerd/workerd/blob/ab087aaa63f44df509ad4006c31caafbb8a29602/src/workerd/threaded/threaded-server.c%2B%2B#L1816) and [diagnostic rows](https://github.com/coworkerd/workerd/blob/ab087aaa63f44df509ad4006c31caafbb8a29602/src/workerd/threaded/threaded-server.c%2B%2B#L3910) own the process-wide observations.
- The node changes concern [ordinary report intake](../node/process-pool.c++#L2620), [secret cleanup](../node/serving/server-core-execution.h#L1206), and [version placement](../node/serving/server-core.h#L413).

### Resident copies and the request path

The directory protects creation, retirement and selecting a copy. A live registered session already runs on its owner. The owner cannot be destroyed until that event loop has exited and its thread has been joined. The final check of generation, execution owner, detaching, shrink and claim runs under the same mailbox lock as retirement. Publication takes both locks. When saturated, release the mailbox, acquire the directory first, then recheck. The cross-copy tie breaker uses a relaxed sequence and observes each score with its assignment under that candidate's lock. Scores are advisory snapshots. They can change during selection.

The ordinary manager takes numeric samples under the directory, mailbox and reservation locks as appropriate. It formats outside these locks. The sole writer retains the most recent numeric observations and encoded rows. Exact field comparison and a process-unique instance identify a reusable row. Identity fields are immutable before registry insertion. A moved or replaced row is compared anew. There is no cached reference to a Worker, reservation or event loop. The extra text costs memory per resident. The shared channel, complete publication, observation timestamp, log accounting and stale-sample protection remain unchanged. Full scans and snapshot copying still scale with the number of residents. A rapidly changing table reduces reuse.

### Deadlines and isolation

The monitor keeps only its next wake time across completed turns. Even if a short turn exits before the monitor gets the lock, its earlier pending check can cover subsequent turns. No stack pointer outlives removal. Expiry, switching accounts, SQL deadlines, over-limit checks at completion and memory termination remain active. A memory fault during a turn still requests V8 termination directly. If V8 is stuck, diagnostic attribution might start later because unrelated arrivals no longer force a scan. The pre-existing upper bound on the periodic scan is one second. We did not measure that pathological delay.

### Placement at two real nodes

Two independent nodes shared a private Linux network with the API server and SeaweedFS. We uploaded and activated two Workers through the API and waited for both nodes to confirm. A local service binding on node 2 warmed the exact target whose home was node 1. With home probability zero the baseline still answered from node 1 and failed the new assertion. The candidate answered from node 2 and recorded `localHot`. With probability one it answered from node 1 and recorded `probabilityHome`. The two executions had one and two inbound native grants respectively, with zero legacy fallbacks. The report now stores one Worker ID per recent distinct definition to select the same eligible pool. It retains no catalog revision. Recent dispatch remains a hint, so a stale resident reference still needs confirmation. One edge identified in code review was not exercised here. When no quarantine process is configured, a trial on the ordinary pool can warm the process before the first user call. The placement report enumerates entries from business execution and may not yet show it.

## Measurement

Linux ARM64, 3,500 MiB service cgroup, one ordinary execution process. Ingress, runtime and service helpers share the stated CPU set. The load generator has a separate CPU. Each process start uses a separate container. No other build ran during timing. Plain loopback, no TLS, compression or process sandbox. No forced GC. Independent threads, memory watermarks, application limits, frame protocol and delivery semantics were retained.

The production comparison uses one tenant and 768 different Workers with the same minimal module. We first configure all routes with only one loaded Worker. Then we keep 16 WebSockets on the first Worker and one on each of 767 others. The API reported 768 isolates and 768 copy threads. Every GET validates the Worker ID. Every echo checks the socket ID and sequence in 32 binary bytes. Every connection is exercised again and closed cleanly. A separate boot-only file loader covers 768 tenant manifests. The two-node object-store test uses the unmodified production loader.

### Quiet CPU

CPU milliseconds per wall second after a 1.6 s pause, over a six second window without state polls. One fully used logical CPU gives 1,000 ms/s. Thread totals use Linux schedstat. The service group includes helper processes and subtracts the sampler's own process CPU. Independent medians need not sum.

| Workload | Starts | Manager | Ingress | Service group |
|---|---:|---:|---:|---:|
| Before, 1 Worker and 16 sockets | 1 | 1.1 | 27.5 | 35.2 |
| Intermediate isr-wsd, 1 Worker and 16 sockets | 1 | 0.7 | 23.4 | 30.5 |
| Before, 1 Worker and 8,192 sockets | 1 | 1.1 | 37.2 | 44.7 |
| Intermediate isr-wsd, 1 Worker and 8,192 sockets | 1 | 0.9 | 34.1 | 42.0 |
| Before, 768 Workers | 3 | 75.4 | 56.2 | 144.3 |
| Runtime sampling and local open only | 1 | 24.1 | 53.7 | 88.8 |
| Also ingress changes | 1 | 26.4 | 47.0 | 86.7 |
| Also watchdog | 3 | 26.0 | 45.6 | 83.3 |
| Final, including report decoding | 3 | 27.7 | 49.3 | 88.5 |
| Before, 768 test tenants | 2 | 74.8 | 54.9 | 141.6 |
| Tenant fixture on isr-wsd, 768 test tenants | 2 | 25.8 | 47.7 | 85.6 |

The intermediate runtime is `f58da2ff4`. It includes the mailbox and observation changes with the original watchdog. See the starts column for replication. Ordinary steady-state memory is dominated by the resident isolates. Before and after median summed process PSS with 768 Workers was 1,880.3 and 1,875.5 MiB before the distributed traffic, then 2,097.8 and 2,094.2 MiB after it. These are whole-process snapshots with a changing application working set. This experiment does not establish a new idle bytes-per-connection slope.

### Active traffic

A GET window is 6,144 completions at concurrency eight. An echo window is 24,576 completions across 16 lanes with one pending message per lane. The concentrated window targets the first Worker after all residents are present. The distributed window sends to all Workers in turn. The grouped window runs 16 messages per lane on one connection before switching. It does not delay delivery to build batches. Every phase has a warmup. Rates and CPU microseconds per completion are medians of per-start windows. P99.9 is computed from pooled client timings per phase. These short tail samples can move in either direction.

#### One CPU, three starts per version

| Window | Before /s | After /s | Before µs | After µs | Before P99.9 ms | After P99.9 ms |
|---|---:|---:|---:|---:|---:|---:|
| GET, one loaded | 5,137 | 6,119 | 180.1 | 151.4 | 8.39 | 6.00 |
| GET, one target | 4,764 | 6,127 | 201.6 | 158.0 | 17.42 | 5.75 |
| GET, all targets | 3,728 | 3,903 | 262.1 | 250.0 | 16.26 | 5.62 |
| GET, back to one | 4,462 | 5,841 | 214.7 | 166.6 | 13.45 | 6.05 |
| Echo, one target | 27,977 | 39,643 | 31.3 | 22.1 | 10.27 | 10.20 |
| Echo, 16 targets | 24,715 | 27,300 | 37.5 | 33.6 | 7.10 | 6.55 |
| Echo, all targets | 14,885 | 16,149 | 63.4 | 57.9 | 7.33 | 8.15 |
| Echo, runs of 16 | 21,724 | 25,290 | 42.4 | 36.1 | 10.24 | 7.28 |
| Echo, all targets again | 14,824 | 15,902 | 63.6 | 58.7 | 7.69 | 7.34 |
| Echo, back to one | 29,480 | 38,875 | 30.1 | 22.4 | 10.18 | 9.37 |

#### Two CPUs, two starts per version

| Window | Before /s | After /s | Before µs | After µs | Before P99.9 ms | After P99.9 ms |
|---|---:|---:|---:|---:|---:|---:|
| GET, one loaded | 8,493 | 8,783 | 176.9 | 168.2 | 15.86 | 6.01 |
| GET, one target | 8,786 | 9,479 | 184.1 | 171.9 | 14.84 | 8.09 |
| GET, all targets | 6,383 | 6,681 | 275.7 | 266.7 | 13.77 | 4.34 |
| GET, back to one | 8,228 | 9,027 | 202.4 | 181.7 | 8.78 | 8.66 |
| Echo, one target | 57,607 | 70,607 | 26.8 | 21.3 | 7.32 | 8.46 |
| Echo, 16 targets | 43,679 | 48,860 | 38.7 | 33.8 | 5.76 | 6.75 |
| Echo, all targets | 25,950 | 27,138 | 65.4 | 62.6 | 6.82 | 7.06 |
| Echo, runs of 16 | 38,110 | 45,627 | 43.7 | 36.6 | 7.83 | 7.04 |
| Echo, all targets again | 25,153 | 27,012 | 68.3 | 63.3 | 7.17 | 6.82 |
| Echo, back to one | 52,795 | 70,276 | 26.5 | 21.2 | 7.52 | 7.85 |

#### One CPU, boot fixture for 768 separate tenants, two starts per version (before final decoding change)

| Window | Before /s | After /s | Before µs | After µs | Before P99.9 ms | After P99.9 ms |
|---|---:|---:|---:|---:|---:|---:|
| GET, one loaded | 4,944 | 6,001 | 187.9 | 154.8 | 9.58 | 7.93 |
| GET, one target | 4,718 | 6,071 | 203.4 | 159.2 | 15.20 | 15.79 |
| GET, all targets | 3,599 | 3,841 | 272.2 | 254.7 | 16.98 | 16.05 |
| GET, back to one | 4,883 | 5,487 | 197.9 | 179.3 | 14.48 | 13.10 |
| Echo, one target | 27,165 | 39,133 | 32.1 | 22.2 | 9.84 | 9.97 |
| Echo, 16 targets | 24,303 | 27,234 | 38.1 | 33.5 | 5.82 | 4.80 |
| Echo, all targets | 13,842 | 16,029 | 68.0 | 58.4 | 13.25 | 7.20 |
| Echo, runs of 16 | 22,854 | 25,313 | 40.6 | 36.2 | 6.63 | 7.17 |
| Echo, all targets again | 14,640 | 15,535 | 64.4 | 60.4 | 7.96 | 7.47 |
| Echo, back to one | 29,965 | 30,650 | 29.4 | 30.1 | 7.12 | 13.64 |

On one CPU, the monitor ran 1,890.6 and 0.5 times per thousand concentrated GETs before and after. With the ingress and sampling changes alone it ran 1,883.3 times. These count actual scheduler runs, not calls to notify or CPU-limit checks. Subtracting the monitor's CPU alone misses the effect of disturbing the application thread.

### What still scales poorly

In the final single-CPU build, concentrating 32-byte echoes cost 9.3 µs in ingress and 12.7 µs in the execution process per echo. Distributing the same payload changed those numbers to 21.7 and 36.2 µs. The serving copy threads collectively ran 0.52 versus 2.03 times per echo. A distributed GET cost 135.9 µs at ingress versus 91.5 µs concentrated. The load pattern affects costs on both sides of the process boundary.

The following separate diagnostic runs use `/proc/PID/task/TID/io` for all 768 execution threads in the tenant fixture. Counts are per 32-byte echo, with 8,192 measured echoes per window. Read calls include unsuccessful and non-socket reads. They cannot be interpreted as network packet counts.

| Build | Target pattern | Reads | Writes | Bytes read | Bytes written |
|---|---|---:|---:|---:|---:|
| isb-wtp | resident-echo | 0.113 | 1.000 | 240 | 240 |
| isb-wtp | spread-echo | 4.000 | 1.000 | 240 | 240 |
| isb-wtp | repeat-echo | 0.108 | 1.000 | 240 | 240 |
| ist-wsd | resident-echo | 0.166 | 1.000 | 240 | 240 |
| ist-wsd | spread-echo | 4.000 | 1.000 | 240 | 240 |
| ist-wsd | repeat-echo | 0.167 | 1.000 | 240 | 240 |

The distributed case changes the active working set, scheduler activity and opportunities to combine communication. Cold code and data also matter. The experiment cannot assign a fraction to each one. The platform should continue to accept one message at a time without waiting for more work on the same tenant.

In a separate probe, JS issued two sends and then stayed busy for a median 41.27 ms on ise-wsd. The first message reached the client before JS returned in 32 of 32 turns, a median 2.60 ms after the request. The second did so in zero turns, with a median arrival time of 41.45 ms. Ping completed during the turn in 32 of 32 trials. Acknowledging one send still depends on the owner's event loop. The next architectural experiment should put bounded ordered write progress on the native channel, including actual write completion, close ordering, cancellation and failed writes. It must keep per-copy JS isolation. This branch does not implement that protocol or demonstrate 10 KB per idle WebSocket.

## Follow-up checks on adverse results

### Two-CPU distributed requests

In the intermediate isr-wsd build the short distributed GET median fell from 6,383 to 5,229 requests/s on two CPUs. Distributed echo also fell in that comparison. An independent test kept all 768 targets resident and repeated only the distributed GET workload after warmup. Each version had two starts and four windows of 8,192 completions per start. Client CPU is measured separately from the service group. The isr-wsc pair retains the original watchdog. The isr-wsd pair includes the watchdog change. Only ise-wsd also decodes ordinary reports on readiness.

| Pair | Requests/s | Range across windows | Service CPU µs | Ingress µs | Copy CPU µs | Client CPU µs | P99.9 ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| itm-wtp | 6,373 | 6,117 to 6,615 | 275.0 | 143.8 | 121.0 | 37.1 | 8.45 |
| isr-wsc | 6,550 | 6,406 to 6,681 | 272.2 | 143.3 | 120.0 | 36.7 | 6.12 |
| isr-wsd | 6,311 | 3,583 to 6,838 | 263.3 | 140.9 | 116.7 | 36.2 | 13.81 |
| ise-wsd | 6,685 | 6,131 to 6,829 | 266.4 | 143.3 | 116.6 | 37.1 | 5.46 |

### Tail latency

The short one-CPU concentrated GET comparison includes a 169.5 ms request in the third intermediate isr-wsd run. Several adjacent requests stalled together. The cgroup reported no CPU throttling in that window. The window also consumed more CPU on both the service and load generator. We do not have a per-thread trace for that specific burst. The pooled P99.9 of the short runs increased from 17.42 to 21.60 ms. Those observations remain in the results.

A second one-CPU experiment ran two independent starts per build, each measuring 98,304 uninterrupted requests with eight keep-alive lanes to the same Worker among the 768 residents. The client recorded event-loop gaps over 5 ms. An independent observer on a third logical CPU read per-thread Linux schedstat about every 3 ms.

| Version | Requests | P99 ms | P99.9 ms | Maximum ms | Over 50 ms |
|---|---:|---:|---:|---:|---:|
| itm-wtp | 196,608 | 3.53 | 18.26 | 34.06 | 0 |
| isr-wsd | 196,608 | 2.33 | 21.37 | 39.60 | 0 |
| ise-wsd | 196,608 | 2.35 | 8.69 | 28.18 | 0 |

In the first isr-wsd repeat the longest request was 39.60 ms. The surrounding 44.04 ms sample interval contained 31.06 ms of CPU on the serving copy thread and 0.72 ms on the manager, with no overlapping client event-loop gap above 5 ms. Some baseline outliers instead overlap heavy work on ingress CONTROL. These observations are for overlapping work across eight requests. They do not establish which operation ran, whether V8 collected or what caused the earlier 169.5 ms delay.

Group overlapping requests of at least 15 ms and examine the samples just before and after each group. Of 51 groups in the baseline, 36 overlap at least 12 ms of CPU on ingress CONTROL. In isr-wsd, 30 out of 48 meet that criterion, 15 per run with median start intervals of 1.008 and 1.025 seconds. In ise-wsd, zero out of 15 do. These are retrospective thresholds for detecting periodic bursts. Sampling includes work outside the request and other requests. This test separates the regular pattern from the unexplained outlier. The two intermediate runs delivered 5,995 and 5,993 requests/s, the final pair 6,035 and 5,971. Moving decoding chiefly changed the tail in this test.

### Separate idle connection check

Using [the previous idle protocol](transport-turns.md), open 8,192 and then 16,384 WebSockets to one Worker. After 34 seconds without traffic at each level, take five readings and divide the difference of medians by 8,192. This is one new process start per build. Check every socket with a numbered echo, then close all sockets. No forced GC. Values below are bytes per additional connection.

| Build | Ingress anonymous | Execution anonymous | Service kernel | All service anonymous plus kernel |
|---|---:|---:|---:|---:|
| itm | 6,826 | 11,488 | 3,973 | 22,288 |
| isr | 6,867 | 11,602 | 3,973 | 22,442 |
| ise | 6,864 | 11,474 | 3,972 | 22,312 |

Small differences from a single pair cannot establish a change in footprint. A quiet connection still retains both endpoints, the JS event target, the native transport and execution ownership, plus the kernel socket.

## Regression coverage

542 runtime checks across twelve suites, 34 selected ingress tests and ten event tests passed. An execution process test split CPU evidence across two writes, verified the pending prefix, and waited for recovery after the completed record. A live stateless CPU billing test measured 3,610.151804 ms and observed 3,610.152 ms in tenant accounting. The cluster test runner passed 46 unit tests. The two live placement scenarios used the repository's placement assertions with an isolated two-node driver and API upload in place of the full Compose suite. The end-to-end checks compared ten HTTP cases, verified binary snapshots across fragment boundaries, slow readers, half-open and automatic close, and tested service calls with two connected sockets after 33 seconds of silence. The original CPU and memory termination suites, the SQL account switch and an open with a deliberately locked global directory passed. No thread sanitizer or sustained production soak was run.
