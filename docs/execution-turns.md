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
