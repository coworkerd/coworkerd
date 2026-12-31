# What can progress while JavaScript is busy?

This follows [the first execution-turn experiment](execution-turns.md) for [#1157](https://github.com/coworkerd/coworkerd/issues/1157).
The performance comparison uses coworkerd `cf5ebc85` and [workerd 4576a9d13](https://github.com/coworkerd/workerd/commit/4576a9d13e9e78b5c81162d815fd30ecb3339d08).
Its baseline is `d0059542` with [workerd 676d8681c](https://github.com/coworkerd/workerd/commit/676d8681c6a9ae42af5680064a097377647dee3a).
This is a research branch. It includes the 0.7.17 removal of process rotation. The release kernel pin and the wire schema are unchanged.

## One client reader

Previously the local relay stopped reading the public socket after a data frame until the Worker endpoint acknowledged that frame.
While this accurately limited delivery, a subsequent Ping also had to wait for a turn on the isolate's event loop.
The ingress decoder already knows how to answer Ping. It needs neither a JS handler nor a new transport.

For an ordinary local WebSocket the same decoder now continues through leading Ping and Pong frames.
At the next data or Close header it subscribes the existing readable event to a gate and stops, without allocating the next payload.
Bytes already read ahead may be present in the decoder's staging space.
An acknowledgement reopens the gate. If only the file descriptor is being watched, opening the gate does not start a second reader.
The decoder never skips over application data. A Ping behind the next blocked message must wait.
Generic sockets that cannot distinguish control frames park before reading. Transferable relays keep their existing handoff.

Reading ahead can expose transport EOF while the previous write is still pending.
The reader retains the failure category in its state until the write succeeds. A write failure takes precedence.
The transport test sends one masked message, holds its delivery, then ends the TCP write direction without sending a WebSocket Close.
The test failed on `b6f781c5`. It checks that delivery settles first, the relay finishes once and all credits return.
Separate tests exercise a Ping on each side of a held frame and cancellation after a wake has already been queued.

## Creating work only for real dependencies

* The isolate still owns one thread. An uncontended turn and a caller sharing that turn need no readiness signal. Contended turns retain their cross-thread FIFO and cancellation. Removing a yield can change the interleaving of unrelated work. Dispatch still runs outside the RPC handler.
* An immediately available small message has one owner for its source and transmission credit. A blocked sender still accounts for its source and waits for the wire window. The amount charged and the maximum frame size are unchanged.
* A receiver accepting an owned frame acknowledges it without allocating a cancellable wait. Its inbound credit travels with the queued frame to dispatch or cancellation. A busy subscription may still have one waiting writer, cancellable by sequence.
* The adapter copies a binary view under the JS lock before queueing it. This removes an intermediate Blob copy while preserving the snapshot even for a mutable or detached buffer. Serialization still copies data across processes.
* Both ends give the message builder the known parameter size for up to 8 KiB of data. The temporary allocation falls with small messages. The two former default allocations per echo were never two idle buffers.
* A registered execution session reads multiple records into one 4 KiB area. Only short-lived controls can borrow the area. Larger or longer-lived records use the library's owning path. This trades a per-session fixed cost for fewer reads. A write completion signal is created only if an observer needs it.
* The direct relay starts an authorized write on its own loop. A racing Close joins the same write. Fragmentation, half-open behavior, slow readers and cancellation retain their ordering guarantees.

## The second send is still different

If a handler calls `send(A)`, `send(B)` and then computes, A can reach the client immediately.
B is in the output queue. Dequeuing it requires A's delivery result and another check that the context is still allowed to send.
A reply waiting in the kernel is insufficient while the isolate loop cannot process it.
The current endpoint contract permits one message in flight in each direction.
Completing a send at enqueue time would change what a slow downstream, a canceled execution or a failed write can observe.

Any further split needs a single owner for the ordered writer and the processing of its acknowledgements.
Before moving that owner, define the point after which an authorized message survives cancellation.
Test that decision with two sends followed by CPU exhaustion, a blocked reader, and a concurrent Close.
A second parser for the same stream would introduce an ordering race.

## Tests and measurements

These are local Linux ARM64 results with one logical service CPU for ingress and execution together, a separate pinned load generator, loopback, no TLS or compression, one warmed ordinary Worker and a 3,500 MiB service cgroup. No other build ran during performance measurement. This is a comparison of source pairs, not a capacity promise. The 18 selected ingress tests and 538 checks across 12 runtime suites passed. The end-to-end probes also checked HTTP behavior, typed arrays detached after send, Blob slices, empty data, both sides of the fragment threshold, slow readers, a single terminal frame and both automatic and half-open close.

### Deliberately busy JS

The handler computes for about 40 ms before replying. The driver sends a tagged Ping during that turn on the same connection and one on a second quiet connection to the same Worker. Client and server times use the same monotonic clock. Only a Pong observed before the end of that turn counts as early.

| Source pair | Busy median (ms) | Early on busy | Quiet median (ms) |
| --- | ---: | ---: | ---: |
| Previous | 33.963 | 0/32 | 0.549 |
| New runtime and batched ingress reads, before control changes | 35.341 | 1/32 | 0.379 |
| Final | 0.433 | 32/32 | 0.478 |

With two sends before the computation the first arrived early in 32 of 32 trials and the second in zero. Their median latencies from the client trigger were 0.334 and 43.219 ms. This is a deliberate computation test. Natural collections are measured separately.

### Isolating the previous changes

Two runs of 49,152 short connections per combination, all with the previous ingress, in reverse order on the second pass. Each connection upgrades, exchanges one 32-byte binary message and closes. There are 16 concurrent lanes. The columns show pooled P99.9 in milliseconds.

| Previous runtime changes enabled | Dial through upgrade | Echo | Whole visit |
| --- | ---: | ---: | ---: |
| Neither | 31.753 | 22.462 | 38.773 |
| Earlier write only | 29.127 | 22.273 | 38.192 |
| Fewer request and response objects only | 34.999 | 8.816 | 39.462 |
| Both | 34.745 | 12.187 | 39.284 |

In this sample, the faster echo tail follows the request object changes more closely than earlier submission. The upgrade tail moves in the opposite direction. Different visits can determine each percentile. The experiment cannot show that the same pause moved between stages.

### Persistent traffic

For 16 live connections with one outstanding 32-byte binary echo per connection, four runs of 49,152 messages per step gave these medians. The read column uses Linux task I/O counters across ingress threads, including other reads, with a median over 8,192-echo windows.

| Step | Echoes/s | Service CPU (µs/echo) | Reads/echo |
| --- | ---: | ---: | ---: |
| Previous | 23,535 | 36.01 | 6.79 |
| Runtime only | 24,798 | 34.31 | 6.77 |
| Plus direct write and lazy completion | 25,237 | 33.31 | 6.78 |
| Plus shared session reader | 26,459 | 31.97 | 3.54 |
| Plus the control gate before the EOF fix | 26,453 | 31.51 | 3.52 |

A separate four-run confirmation compared the previous pair with the final pair including the EOF fix.
Median throughput was 21,969 versus 24,535 echoes/s, median service CPU 39.12 versus 34.53 µs/echo, and pooled P99.9 8.043 versus 7.185 ms. Three of four final runs were faster. The read count fell from 6.79 to 3.55 per echo. The variation between runs makes the precise throughput delta uncertain.

To check host variability we also kept both versions warm, alternating windows of 8,192 echoes on the same core. The first block used ABBA and the second BAAB, with 32 non-overlapping pairs in total. Each version handled 262,144 measured echoes after warm-up. The final pair was faster in 30 of the 32 comparisons and used less CPU in 30. Median throughput was 27,790 versus 30,560 echoes/s. Median CPU was 31.64 versus 28.67 µs/echo. The median of per-pair throughput changes was +11.15%, with +14.51% and +6.23% for the two blocks. Pooled P99.9 was 8.402 versus 8.010 ms. Compare within each experiment because the sustained warm-up and duty cycle differ.

### Short connections

Each version completed 196,608 visits in four further runs with alternating order.

| Measure | Previous | Final |
| --- | ---: | ---: |
| Visits/s, median across runs | 2,563 | 2,629 |
| CPU µs/visit, median across runs | 368.56 | 359.06 |
| Upgrade P99.9 (ms) | 37.265 | 35.504 |
| Echo P99.9 (ms) | 11.649 | 10.808 |
| Waiting for Close P99.9 (ms) | 11.078 | 11.421 |
| Full visit P50 (ms) | 5.455 | 5.346 |
| Full visit P99 (ms) | 16.715 | 14.447 |
| Full visit P99.9 (ms) | 45.354 | 46.601 |
| Full visit maximum (ms) | 268.619 | 155.135 |
| Visits taking over 10 ms | 9,317 | 6,499 |

Fewer visits crossed 10 ms but the full-visit P99.9 was slightly worse. The tail remains an open problem.

### What was actually waiting?

Separate diagnostic builds recorded V8 major collection prologue and epilogue times and the first JSG registration of native wrappers. Instrumentation itself has a cost. These wall-clock intervals include scheduling and are neither production pause predictions nor GC CPU measurements. No collection was requested by the experiment.

* Both builds created 14 counted wrappers (3,600 bytes of fixed fields) per upgrade, one echo and close. Both recorded eight major collections during each 49,152-visit run. The native wait and buffer changes did not remove these JS-facing objects. These counts exclude dynamic fields and ordinary C++ allocations. The V8 cumulative allocation counter includes linear allocation areas and cannot be used as object size.
* Take the slowest 50 samples per stage from each of two final diagnostic runs. For echo, 83 of 100 overlapped a major collection. In 81 of the 83, it had started at least 100 µs before that stage. For upgrade, 58 overlapped one. For the interval between the received Close frame and TCP EOF, zero overlapped one.
* For full visits, 39 of 100 overlapped a major collection. The other 61 were grouped into four overlapping bursts of 12–17 visits. Only one of their 8,192-visit windows had any recorded cgroup CPU throttling. This leaves the cause of these stalls unresolved. A burst counts once when assessing independent incidents, even if many client requests were affected.

### A Ping during a measured collection

During the 16-lane workload a separate, already open socket to the same isolate sent 32-byte messages followed by tagged Pings. There was at most one outstanding message and one outstanding Ping on that socket. Each diagnostic version recorded 16 natural major collections. Use at most one sample per interval. Require the Ping to start with at least 2 ms left in the interval. Do not condition on when the reply arrives.

| Selection | Previous | Final |
| --- | ---: | ---: |
| First eligible Ping returned inside collection | 10/16 | 16/16 |
| Pong inside collection after data sent during that collection | 0/12 | 14/14 |
| Median Ping round trip for this second group (ms) | 38.116 | 0.467 |
| Median application round trip for this second group (ms) | 39.248 | 39.976 |
| Application reply before end of collection in this second group | 0/12 | 0/14 |

The first row includes Pings with no pending application data. The second group requires that the preceding data frame itself was sent after collection started. Four previous and two final intervals lacked such a sample. We cannot infer that a Ping behind a further queued data frame can progress, or that JS callbacks can run during collection.

### HTTP

For eight-way keep-alive GET returning the Worker ID, each version handled 16 alternating windows of 4,096 requests. Median CPU per request was 212.74 versus 200.67 µs, and median throughput was 4,452 versus 4,726 requests/s. CPU was lower in 11 of 16 pairs. Median paired throughput changes by block were +11.36% and +0.71%. The result is sensitive to the block.

### Idle cost

One Worker, 8,192 then 16,384 open connections, 34 s of inactivity and five readings per level. Compute the difference of the two medians divided by 8,192. Average two independent runs per pair. Measure process anonymous memory and service cgroup kernel charges. The client is excluded. Values in bytes per additional connection are rounded independently.

| Component | Previous | Final |
| --- | ---: | ---: |
| Ingress | 6,805 | 6,837 |
| Execution | 11,526 | 11,530 |
| Kernel | 3,974 | 3,973 |
| Combined | 22,304 | 22,340 |

The individual totals were 22,254.5 and 22,354 bytes before, 22,386 and 22,293 after. The difference in means is smaller than the spread between runs. There is no material idle improvement. Even the two processes alone exceed 10,000 bytes.

## Integration with main

After starting the comparison we merged [#1202](https://github.com/coworkerd/coworkerd/pull/1202) from `dcb123fb` into `8409aef1` with the same runtime. This matters for keeping calls to objects valid across changes to unrelated parts of a tenant. The performance tables above keep the pre-merge hash so neither side changes in the middle of a comparison.

The merged build passed the 18 ingress tests again and eight additional checks covering the data port, catalog, invocation identity, leases, parked WebSockets and handoff. All 49,152 extra upgrade, echo and close cycles succeeded. This functional run overlapped a test build on other CPUs and has no role in the performance tables. The busy-connection Ping experiment still returned 32 of 32 during the computation (0.454 ms median). The API, binary snapshot, slow reader and close order probes passed again.

With both builds, two connections resumed activity after 33 s of silence, reached their service bindings and completed background work after disconnection. Leases and pins ended at zero. Two immediate stops and two gateway drains with 512 sockets each exited cleanly on each build. The full multi-node cluster suite was not run.

Keep the change on the research branch. Retain the single decoder and ordered writer. Test sustained traffic, idle capacity and the long tail independently. The next ownership question is how to let a committed write finish while the owner loop is busy, without also authorizing the next queued application message after cancellation.
