# Per-call stages and session dependencies

The matched c32 trace locates additional wall time **after the child constructs the dispatcher but before its HTTP request arrives**, and **between the child offering response headers and the node receiving them**. The JS fetch itself remains about 5 µs. This is stage attribution, not yet a controlled causal share for buffering, session reuse, or the number of copies. The fixed-copy and single-variable experiments remain outstanding.

## Exact inputs and scope

| | Immediate parent | Session switch |
|---|---|---|
| Product (unchanged accepted binary) | `683f1a2007d47c863fd041b76d45251f39ad267d` | `453a78e3419a1fe53798dc4be6251e869383a1b3` |
| Kernel base | `abdcb25860244b46c93becee2041e96b2372af39` | `a191065a2ea566437010612732a1acac3e59219b` |
| Diagnostic kernel commit | `047d39f3d6bf7df1cbe30b45029cda77a9d5e2ed` | `32575cd88fa569343ebe6040d4be629798fc174c` |
| Diagnostic ELF SHA256 | `e9461d52c605b61f39d48970586010513dd57b00245add4a07cf4b04d4177fdb` | `53a725ac3c76a97e4966e1dd5c6ac1cc26e0235c18c3c70631a0cf0f23f822c1` |
| Complete measured calls | 35,052 | 22,955 |
| Observed serving copy TIDs | 136 and 189 (PID 39) | 162 (PID 40) |

Diagnostic source: [parent branch](https://github.com/coworkerd/workerd/tree/047d39f3d6bf7df1cbe30b45029cda77a9d5e2ed), [after branch](https://github.com/coworkerd/workerd/tree/32575cd88fa569343ebe6040d4be629798fc174c). Full base-relative patches and source/tree/hash manifest are in `metadata/stage-inputs/` and `metadata/stage-inputs.json`. These branches only instrument; they change no growth, admission, buffering, or protocol decisions. There is no production PR.

Same six-core runner, original 13-byte response, c32, 2s warm-up and 6s measurement. Original reply, dispatch, routing, process identity, and binary guards all pass. Node PATH_TIMING is enabled on both; child records a fixed-size per-thread memory ring with wall/thread-CPU clocks. All measured ingress IDs map to exactly one of each of nine child stages, with no duplicates, overflow, or backwards required intervals. A 100ms lifecycle sampler runs on both. These add diagnostic overhead; do not pool their RPS with the untraced ABBA.

`decoded` below means RPC method entry after decoding, not a physical read syscall. `prepared` is result construction before method return. `headers offered` is the HTTP Response.send boundary; `node headers` is its received-header callback. `response end` and `child body complete` are API continuations. In particular, the child continuation can run after the client already received all 13 bytes, so it is not a client critical-path endpoint. Raw socket message capture is a separate window.

## Stage times

Microseconds, nearest-rank median / p99 over all measured calls. Do not add medians or p99s. The mean of the canonical stages below telescopes to total response time.

| Stage | Parent median | Parent p99 | After median | After p99 |
|---|---:|---:|---:|---:|
| Node ingress → execution send | 424.917 | 1669.333 | 41.417 | 386.042 |
| Execution send → child open decoded | 2224.041 | 8287.375 | 2061.834 | 5077.250 |
| Child open decoded → dispatcher prepared | 1.000 | 5.542 | 14.375 | 26.083 |
| Dispatcher prepared → child HTTP decoded | 130.084 | 857.375 | 2842.166 | 6492.375 |
| Child HTTP decoded → workerd entry request | 210.708 | 601.417 | 31.750 | 45.667 |
| Workerd entry request → JS fetch entry | 218.500 | 693.750 | 8.917 | 30.375 |
| JS fetch entry → synchronous return | 4.375 | 22.333 | 4.833 | 19.208 |
| Synchronous return → resolved Response | 2.125 | 11.250 | 2.083 | 7.291 |
| Resolved Response → headers offered | 1.000 | 5.334 | 1.084 | 3.125 |
| Headers offered → node headers callback | 708.375 | 3762.750 | 2903.500 | 5823.833 |
| Node headers callback → response end | 378.875 | 1726.000 | 47.417 | 144.417 |
| **Total ingress → response end** | 4796.958 | 12501.291 | 7760.333 | 14038.459 |

The mean total increases from 5,071.308 to 8,260.486 µs. Prepared → HTTP increases by 2,818.523 µs mean; headers offered → node callback increases by 2,060.286 µs mean. Improvements elsewhere offset part of those increases. The ordinary open's own synchronous preparation is only 14.375 µs median / 26.083 µs p99 after; its thread-CPU median is also 14.375 µs. The millisecond waits are outside that recorded synchronous preparation. This does not exclude locks or waits elsewhere.

For the after path, prepared → node ready alone is 969.083 µs median / 3,334.625 µs p99. Node HTTP dispatch → child HTTP decoded is 1,855.916 / 8,082.292 µs before and 1,828.583 / 3,892.333 µs after. The extra prepared → HTTP interval therefore exposes the new acknowledgement dependency rather than a slower JS handler. Its contribution to saturated throughput still needs the controlled experiments, particularly with copy count fixed.

The separate child headers-offered → body-complete continuation is 6,002.209 / 13,179.417 µs before and 7,726.625 / 13,855.833 µs after. It is intentionally excluded from the canonical client-response sum.

## Copy growth history

The parent serves 17,557 and 17,495 measured calls on two copy threads. Its lifecycle snapshot first shows a second owner while the first owner's sampled CPU is **745‰**; subsequent samples settle near 450–500‰ on each. The after trace serves all 22,955 calls on one copy; its maximum observed lifecycle CPU is **474‰**. All 72/73 lifecycle samples succeeded. These are sampled histories, not an exhaustive record of every growth decision.

This is consistent with the unchanged 700‰ CPU gate: the parent crosses it during warm-up, then shares work, while the session path remains below it in the observed samples. Exact source conditions: parent `routeOrdinary()` checks all selected owners' sampled CPU and available CPU capacity before starting another owner; after `rebalanceOrdinarySession()` returns without rebalancing while the serving owner is below 700‰. Cached warm sessions stay with that owner. This identifies the observed history supporting the missing-copy explanation; it does not by itself establish why the one-session path stays near half a core. No gate was changed.

## One warmed call: actual messages and dependencies

A separate raw-socket capture performs only the three strictly checked route probes, not a throughput workload. The selected warmed local call is `node-1.1-invocation-2` on each side. The parent connection contains only that call; the after selection starts at its open and stops before the next call's open. Complete surrounding streams, cold/trial/forwarded probes, raw bytes, frame boundaries, envelope decoding and capability tables are retained.

| Selected call | Node → child messages read | Child → node submitted | Child → node completed writes |
|---|---:|---:|---:|
| Parent, per-call connection | 11 | 15 | 14 |
| After, reused session | 12 | 16 | 16 |

The parent's 15th submission is an Abort after peer disconnect with no write-completion record; it is not counted as delivered. Parent counts include its per-call bootstrap. After counts exclude the already-established session bootstrap and observeDrain subscription, both retained outside the selected slice. These are RPC messages, **not syscall counts**; several messages can share one stream read/write.

Before, bootstrap, startNativeEvent, getHttpService and HTTP request all reach the child in one read, before any child return is submitted. The latter calls target promised-answer capabilities. After, open returns Prepared and a dispatcher first; getHttpService then targets that imported dispatcher, while the HTTP request is still pipelined through getHttpService.

```mermaid
sequenceDiagram
    participant N as Node
    participant C as Child
    Note over N,C: Parent: pipelined call setup
    N->>C: bootstrap + startNativeEvent
    N->>C: getHttpService + HTTP request (promised targets)
    C-->>N: setup replies and response
    Note over N,C: After: required Prepared reply
    N->>C: session.open
    C-->>N: Prepared(dispatcher)
    N->>C: getHttpService + HTTP request
    C-->>N: response
```

Both versions pipeline response-body capabilities through startResponse. After, **getReceipt does not gate writeChunk**: both are submitted against startResponse's promised body before either response has arrived. But BodyOutput awaits writeChunk's response before sending ByteStream.end. Before, ByteStream.write and end are both submitted before the write response arrives. The trace and source agree on that additional end dependency. Because a fixed-size 13-byte client response can complete before this child continuation, this is not yet an RPS attribution.

NativeLeaseControl.whenEnded is a lifetime subscription, not a response prerequisite. The session's observeDrain is likewise lifetime work outside the warmed call. Capability/question reuse is retained explicitly in the decoded envelopes; frame order alone was not used to invent a waiting dependency.

Source cross-checks: parent product `node/process-pool.c++` pipelines startNativeEvent's dispatcher; after product awaits the NativeExecutionOpenResult before exposing it. Kernel `native-web-socket.h` SocketContext.startResponse exposes its body pipeline immediately; BodyOutput.sendChunk pipelines getReceipt but awaits writeChunk. The validated selectors in `tools/summarize-stages-and-wire.py` assert these observed relationships against interface/method/question IDs and timestamps.

## Retained failures and recomputation

- First kernel build failed because the diagnostic wrapper forwarded a method present in the product's KJ headers but absent in the kernel's pinned KJ. That method was removed before the successful builds. Original build log and source commit are retained.
- First stage workload passed all original guards, but Docker's archive endpoint could not export the tmpfs records. That capture is incomplete and remains invalid for child-stage analysis. Only post-window export changed to streamed container reads; the second attempt passed.
- Initial RPC-envelope decoder tried copying capability-bearing payloads before imbuing a capability table. It failed on a valid capability pointer. The corrected decoder copies only envelope fields and the descriptor table; original payloads remain in raw frames. No capture was repaired or filtered to make this pass.
- The earlier node-only screen remains a separate diagnostic: its old ready is a route ACK and new ready is Prepared, so those ready intervals are not equivalent stages.

Uncompress published `.gz` files under the same paths, then run `parse-full-stages.py` on `raw/full-stages-2`. It validates every record and recomputes all phase quantiles. `parse-session-wire.py` reconstructs Cap'n Proto frames from the raw stream records; `rpc-frame-summary.c++` and `decode-wire-envelopes.py` decode the envelopes without discarding capability metadata. `summarize-stages-and-wire.py` recomputes copy histories, open CPU and the selected-call dependency assertions. `STAGE-PROTOCOL.md` records instrumentation semantics and exclusions. Original-to-published hashes and decoded hashes remain in `artifact-provenance.json`; binary captures are unchanged.
