# HTTP response delivery and ordinary WebSocket output

This is the cow-b execution branch for [#1157](https://github.com/coworkerd/coworkerd/issues/1157).
The node executable is unchanged from `7cc443c2`. It includes the 0.7.17 removal of live process rotation.
The matching runtime is [workerd 676d8681c](https://github.com/coworkerd/workerd/commit/676d8681c6a9ae42af5680064a097377647dee3a).
The comparison runtime is [b0e9415a5](https://github.com/coworkerd/workerd/commit/b0e9415a5c5d7994e782dd17fd32585800e7b8c2).
The product's published kernel pin is unchanged. The wire schema is unchanged.

## What owns each wait?

* The isolate's own thread runs application code. A client message needs that thread to run the handler. A busy isolate or its collection can delay that work.
* The outgoing pump enforces message order, the output gate and one send at a time. A second message waits for the preceding delivery. A fragmented message and a sender with no credit still use their existing asynchronous paths.
* For an ordinary direct WebSocket, an unblocked message of up to 8 KiB can reserve the same source and wire credits synchronously. A close can also be ready. The old initial wait yielded to the loop even for available credit.
* The registered session owns one ordered Cap'n Proto writer. Normally its scheduler coalesces writes at the end of a loop turn. When a direct frame is ready and the queued batch fits the existing 64 KiB body-write bound, the session can start that whole batch before returning to JS. A write already in progress always wins. The writer never skips older data or reaches past the stream to the file descriptor.
* An early write empties the batch queue. The head of the existing write chain takes the started promise, preserving the completion, cancellation and failure path. Later sends queue behind that head. The session's read boundary sees the write before the stream is called, including a synchronous failure. The session clears the borrowed flush hook before the network is destroyed.
* The kernel and node can process committed bytes independently. A blocked write may still require the isolate's event loop to resume. Receiving a frame at a client does not settle the application's background work or authorize the node to invent a reply.

There is no additional I/O thread, per-connection queue, connection budget, GC trigger or cross-thread access to the isolate. An unblocked send may now perform a bounded nonblocking write inside the metered turn. Batching and CPU cost must therefore be checked under sustained traffic.

### Why the node cannot always reply to a client Close

The node may see a Close while the Worker still has a final message to send. Under automatic close, the runtime orders the reciprocal Close before firing the event. With `allowHalfOpen`, an application may send more data and choose its own code and reason after receiving the event. The node cannot deduce either outcome from the TCP state alone.

## What gets created for fetch?

[Header storage](https://github.com/coworkerd/workerd/commit/78e6aeb85) keeps one presence bit per known name and stores populated headers in wire ID order. Uncommon names still use their map. The size of a header wrapper excludes its dynamically stored names and values.

[Module response handoff](https://github.com/coworkerd/workerd/commit/3c669b8f3) does not construct the listener dispatch event for a module handler. An absent request body does not borrow a native stream or keep input cancellation and proxy completion callbacks. An explicit length, including zero, transfer encoding or unknown length retains the original request body semantics.

An already fulfilled fetch response can use a V8 native microtask in the same FIFO position. This avoids a pair of JS functions and a derived promise. The task carries the response and a context-owned target. The normal checks for cancellation, async context and exception delivery still apply. Pending and rejected results, output gates, inspector sessions, async tracking and snapshot preparation retain the regular reactions.

## How to distinguish transport waits from application work

A loopback probe alternates two operations on a warmed socket. The Worker first calls `send('first')`, runs calibrated synchronous JS, then calls `send('second')`. In a separate turn it calls `close(3001, 'marker')` before the computation. The external client stamps the first data frame and the Close frame separately from TCP completion. The instrumented turn end and the client use the same Linux monotonic clock. Worker-visible time can remain fixed within a turn.

An arrival over 10 ms before turn end establishes that this output needed no further turn. The probe deliberately creates a busy turn. It does not create a GC pause or establish end-to-end percentiles. Measure natural collections and production traffic separately.

## Measurements on this branch

These are local observations on Linux ARM64. The release binaries share one service core under a 3,500 MiB cgroup limit with a separate core for the loopback client. No TLS or external network is included. A fresh client upgrades, sends one 32-byte binary message to a plain module Worker, checks the echo, and closes. At most 16 visits run concurrently.

### Ready output

The Worker continued computing for about 42–43 ms after calling send or close. Each operation below had 32 trials per build. Frame times are medians from the client sending its instruction.

| Operation | Baseline | Branch | At least 10 ms ahead of JS completion, baseline to branch |
| --- | ---: | ---: | ---: |
| First of two data frames | 42.407 ms | 0.185 ms | 0 to 32 |
| Close without an earlier outstanding message | 41.695 ms | 0.195 ms | 0 to 32 |

In four rounds per build the slow-reader check verified 22 ordered messages totaling 8,413,753 bytes per round. The server TCP send queue held over 2.5 MB in consecutive samples. Separate cases retained the half-open final message and custom code 3001, and exactly one automatic reply with code 1000. The four group interruption and node drain checks on this branch exited cleanly after 512 echoes each.

### What the counters can tell us

A separate pair of builds counted wrappers first charged by JSG and recorded natural V8 major collection intervals, without requesting a collection. Each row describes one full visit or one 49,152-visit run as indicated. Each build ran twice. The extra tracking work affects absolute pause durations.

| Per visit | Baseline | Branch |
| --- | ---: | ---: |
| Four request and response objects including both Headers | 2,768 B | 1,296 B |
| A pair and the two WebSocket wrappers | 912 B | 912 B |
| MessageEvent, binary Blob and CloseEvent | 736 B | 736 B |
| Execution context and three internal references | 648 B | 656 B |
| Total self sizes of the 14 charged wrappers | 5,064 B | 3,600 B |

The 1,464 B difference is the reduction in two fixed header tables, less 8 B for the new handoff. Dynamic storage, unwrapped C++ state and V8 functions are outside the count. This measurement covers only the wrappers themselves and cannot establish resident savings. In particular V8's cumulative allocation counter includes allocation areas before they have been used. This version's GetHeapStatistics frees the main thread's linear allocation areas before sampling, and MainAllocator::ResetLab charges the full incoming area. We kept the existing limit checks.

There were 14 and 14 major collections in the baseline and 8 and 8 in the branch. Per-run median intervals were 29.2 and 29.5 ms in the baseline and 43.2 and 41.0 ms in the branch. The combined intervals per run were 411 and 410 ms versus 405 and 358 ms. Fewer collections do not guarantee shorter stalls.

For each of the two branch runs take the 50 slowest echo waits. Of the resulting 100 samples, 54 overlapped a major collection. In 53 of those 54, it was already underway at least 100 µs before the client began the echo. Conversely 57 of all 111 echo waits overlapping a major collection ended during one. The former can still require JS. The latter are consistent with an independent downstream transport. These timings alone do not assign causality.

### Idle memory and teardown

Each release run measured 8,192 and 16,384 live sockets to one Worker, with 34 seconds of inactivity and five readings at each level. In two runs per build the mean slopes were as follows. The kernel charge belongs to the service cgroup. The two processes are measured by anonymous memory.

| Bytes per added socket | Baseline | Branch |
| --- | ---: | ---: |
| Entry | 6,831 | 6,792 |
| Runtime | 11,208 | 11,515 |
| Kernel | 3,974 | 3,973 |
| Combined, rounded independently | 22,012 | 22,281 |

The runtime used less total anonymous memory at both levels, about 116.8 to 107.9 MiB at 8,192 and 204.3 to 197.9 MiB at 16,384. The bigger reduction at the lower tier explains the higher incremental slope. The 10 kB objective remains open.

A separate instrumented run counted 16,384 I/O contexts and 32,768 native pair ends at the high tier. Both reached zero on close. After 35 more seconds the branch still counted 16,384 WebSocket wrappers and 16,384 CloseEvent wrappers, with no intervening major collection. TCMalloc also reported 85,753,856 bytes free on the page heap. Idle pages and wrappers cannot be counted as open native connections. This observation alone cannot prove reachability of the wrappers.


### Release traffic and decision

The full cycle used two blocks with opposite order, four runs per version and 196,608 visits per version. Percentiles pool all visits within a version. Each stage has its own ranking. The P99.9 values are in milliseconds.

| Stage | Baseline | Branch |
| --- | ---: | ---: |
| Upgrade | 28.116 | 35.516 |
| One echo | 19.202 | 9.950 |
| Waiting for Close | 14.795 | 9.430 |
| Close frame to TCP EOF | 3.071 | 3.761 |
| Full cycle | 34.675 | 41.404 |

The median full cycle was 5.144 versus 5.088 ms. Its P99 was 14.967 versus 14.126 ms. The median of per-run service CPU costs was 330.4 versus 329.6 µs per visit. Median throughput was 2,865 versus 2,867 visits per second.

With 16 **persistent** connections, the median of four runs was 27,016 versus 25,197 echoes/s and 31.47 versus 33.82 µs of service CPU per echo. The pooled P99.9 rose from 5.803 to 8.931 ms. An exceptional 168 ms echo occurred on the branch and is included. In a second block of two runs each, per-thread /proc I/O accounting showed median write calls and bytes on the isolate thread still at 1 and 240 per echo. Across the 24 windows per build, median times scheduled for that thread rose from 1.69 to 1.84 per echo. These measurements do not establish the cause of the slowdown.

An eight-way keep-alive GET returning the worker ID used 16 pairs of alternating 4,096-request windows. Median service CPU was 195.4 versus 187.9 µs and median throughput was 4,861 versus 5,063 requests/s. CPU decreased in 11 of the 16 pairs. The two blocks differed enough that this should be treated as a small change.

**Keep this pair on the execution branch.** Ready frame delivery passed its test, but upgrade tail latency, sustained echo throughput and the idle slope do not support release promotion. Preserve the ownership and ordering tests. Isolate the cost of earlier write submission from the change in lifetime of temporary objects before choosing the default. Keep the isolate thread, output gate, real memory checks and bounded queues intact.
