# HTTP delivery and WebSocket ownership

An HTTP response can finish while the Worker still has work to do. An open
WebSocket can outlive both the response and the HTTP delivery that set it up.
The [execution model](execution-model.md) accounts for each lifetime separately.

## From a request to an open socket

1. The [accepting loop](threaded-node-forwarding.md) asks control to choose a
   destination. A grant authorizes one attempt. A session can reuse a loaded
   copy only while the route, instance and session still match. With no usable
   resident instance hint, the node sends the full descriptor.
2. For a short HTTP call, the node can lend headers to the client during
   synchronous handoff. It copies fields needed later and accounts for upload
   buffers as it uses them. Response completion releases foreground capacity.
   Cancellation, background work and the final execution result can arrive later.
3. For an eligible local upgrade, the ordinary copy takes an endpoint pin
   before the node answers the adoption offer. A positive receipt lets the
   HTTP delivery retire. The endpoint keeps the event context for callbacks.
   The lifecycle snapshot reports these pins under `retainedEndpoints`, including
   pins on the fallback path. An idle connection can hold a pin with zero
   foreground calls.
4. Ready frames can start writing on the existing ordered session while
   JavaScript is busy. A blocked write still holds up later frames. Closing the
   connection releases the endpoint. A quiet owner can retire its thread while
   its isolate stays cached.

Each active ordinary copy runs on its own thread. In automatic mode, ordinary
processes share [execution memory](execution-model.md#resource-admission-and-lifetime-of-a-process-generation).
They account for sampled resident memory and tracked growth between samples.
Stack pages count as they become resident. A pressure interruption can follow
application side effects, so it does not establish that retrying is safe.

A Durable Object that calls `server.accept()` keeps its socket on a live home.
With `ctx.acceptWebSocket()`, the node can instead retain a parked socket and
wake the object for a new event. See [Durable Object homes](execution-model.md#durable-object-homes)
and the [session schema](../common/schema/coworkerd.capnp) for the separate paths.

## Local GETs on an installed Worker

`ingress.residentHttpMaxInFlight` opts a node into this path. The default is
zero. Values from 1 through 192 bound concurrent direct calls across accepting
loops, including calls that still have background work. For example, to try a
limit of 48 with an upgraded kernel, set the following field alongside the
other ingress settings and restart the node.

```json
{
  "ingress": {
    "residentHttpMaxInFlight": 48
  }
}
```

The first requests use ordinary selection and native execution. In a
single-member deployment, control can publish an exact authority and path
for a plain Worker. With `ingressPlacement: false` the public Worker stays
on its ingress node even in a cluster. In that mode a Worker can also use
Durable Object bindings to its own pinned version, provided the class maps
to a known namespace and the binding has no platform database. Service
bindings, assets, secrets, attached sources, multiple version pins and
outbound policies still prevent publication.

Control checks active local membership, the deployment catalog and the
selected Worker before publication. A route miss, expired proof or retired
executor requires ordinary selection again. Every matched request has its
own URL including query, headers, invocation identity, deadline and
subrequest limit. The published route only selects the public Worker.
The owner of a Durable Object is determined separately for each call.

A warm ordinary Open can ask the threaded kernel to install the selected
descriptor. The kernel must confirm the installation before the node attaches
one multiplexed stream to the same native session and resident instance. Both
ends check the endpoint identity. An older kernel leaves the confirmation bit
clear and continues to serve ordinary requests. The existing RPC session
remains the owner. Registration and the ordinary path still use Cap'n Proto.
If attachment fails, an otherwise healthy session can remain on ordinary
delivery until session replacement. A run with successful GETs alone does
not establish that the direct path was active.

For a bodyless GET with a matching publication, ingress acquires a waiting
slot, checks local capacity and sends one request without a separate prepare
exchange. Closing the shared ingress budget immediately blocks new direct
calls, even before each forwarding loop receives its drain notification. A
new local root refused at this point receives 503 `SERVER_DRAINING` with
`dispatched: false` and `retryable: true`. An admitted stream can finish
until the drain deadline. Hitting the direct limit returns HTTP 503.
A miss before dispatch can use the ordinary path.
After dispatch, refusal, cancellation or channel loss never retries the call.
The executor checks its local generation, deadline, memory and admission
state before entering the Worker. Each response has an independent credit
window. A response with outstanding `waitUntil` work holds its lane and
outbound budget until completion. Uploads, upgrades and other methods keep
their existing delivery paths.

With the option enabled, inspect `residentHttp` under `/__coworkerd/state`.
Look for increases in `starts` and `responses` for a warmed route. The usage
collector applies cumulative start and CPU deltas per registration. It samples
health every 25 ms. These observations can lag, and outstanding direct calls
use a separate limit from ordinary placement. A child crash can lose the
last usage sample. On closure, `unconfirmed` counts submissions for which
the kernel reported neither a start nor a refusal. These calls are never
automatically replayed or billed as confirmed starts.

A path route can depend on the absence of a hostname claim or a competing
tenant. When the catalog's one-second negative cache entry expires, that
route cannot use direct dispatch until the ordinary path verifies and
publishes it again. This can account for short bursts of ordinary GETs
even with an active attachment. Check `sent` and `starts` when comparing
paths.

### Calling an active Durable Object

The first subrequest that needs the parent on the control loop materializes
its budget. Concurrent children, loopback calls and work during drain share
the same allowance for this invocation. Control validates the invocation,
tree, version pin and source. A missing or expired parent cannot grant a
new budget. A separate request gets its own allowance even if both calls
use the same registered copy.

A paired kernel can send a bodyless object GET or start a JS session on
the binding channel directly. A JS session can pipeline its first method
while the node checks placement. A peer that negotiated combined delivery
receives the operation with the invocation. The owner checks membership,
shard ownership, order, admission and the caller's deadline. A confirmed
resident instance and object tree allow the owner to submit the operation
to the existing execution session. A new admission is still required for
each call.

For a complete GET or joined method with a mirrored caller, the receiving
loop passes an owned, capability-free snapshot to control through the
per-loop mailbox. The same admission function handles conventional RPC
requests and mailbox submissions. A rejection must precede commitment.
If control selected an older dispatcher, the receiving loop claims that
exact dispatcher once over the private channel. It cannot open another
call to recover a missing result. Cancellation withdraws pending tickets
before waking the other loop. After commitment, losing a receipt cannot
authorize another execution.

If the operation finishes within the receipt budget, the native session
can include a bounded HTTP response or a JS result with its original live
pipeline. The JS optimization excludes application disposers, externally
pushed values and other capabilities. The caller can issue a speculative
property read before the method returns. A slow result, stream or error
continues on the original invocation. The shared caller lease still
covers cancellation and outstanding background work.

The node and kernel negotiate this local interface at installation. Deploy
the pair together when enabling direct object bindings. Setting
`residentHttpMaxInFlight` to zero disables direct public GETs. It leaves
the object delivery protocol available to calls from ordinary Workers.

### Local GET wire decision

This is the protocol proposed for review following the
[execution boundary discussion](https://github.com/coworkerd/coworkerd/issues/1157#issuecomment-8123800850).
The [node](../node/resident-http-stream.h) and
[threaded kernel](https://github.com/coworkerd/workerd/pull/108) use the
same local, native-endian stream. The registration reply contains four
64-bit values in order, protocol version 3, session cookie, resident instance
and subrequest allowance. A missing confirmation or a mismatched reply
prevents direct dispatch. No shared memory or remote protocol is involved.

Each lane carries one GET at a time. Each frame has a five-byte header
and up to 32,768 payload bytes. An `H` frame supplies the status and
headers and can also carry the first body bytes. Larger heads use full
`h` continuation frames followed by one final `H`. In this case all body
bytes use separate `B` frames. A producer can wait for the client to see
the headers before sending any body data. Field lengths use 16 bits.
A value of 65,535 introduces a 32-bit length.

The receiver accumulates only the fragments received and validates the
whole head before forwarding it. The encoded head is limited to 64 MiB,
matching the size budget of the local RPC reader. Large heads can consume
more memory than the per-lane flow-control window during assembly. Both
ends release that storage after the headers are sent.

| Terminal evidence | Node action |
| --- | --- |
| `N` capacity, `R` owner retiring | Return retryable 503 with `dispatched: false`. For `R`, withdraw only the matching installation for future GETs. |
| `E` admission expired | Return 410 with `dispatched: false` and `retryable: false`. |
| `C`, `M`, `P` | Report the known CPU, isolate memory or process pressure [error](guide/errors.md). |
| `U` native unsupported operation | Return 501 `NOT_SUPPORTED` with up to 256 bytes of feature name. JavaScript error text cannot select this result. |
| `X` or lost reply | Use independently observed termination evidence when available. Otherwise report `RESULT_UNCERTAIN`. |
| `Z`, `W` | Complete the response. With `W`, keep the lane until the final `F` or drain timeout. |

After headers a failure truncates the existing response. The admission
deadline applies before Worker entry. Connected streams can outlive it.
Completion, body failure or disconnect starts the bounded 30-second drain
for pending work. The original identity and remaining subrequest allowance
stay in force during this interval. No failure triggers a second dispatch.

### Capacity and rollback

192 is a conservative configuration ceiling. The transport permits 256
lanes per registration, leaving room for closing lanes even if all 192
active calls use one session. Each lane has a 128 KiB window per direction.
192 full windows total 24 MiB in one direction before other buffers. Memory
is allocated as bytes arrive. Parking a drained lane frees receive buffers
larger than 4 KiB. After the last write completes, the sender releases any
batch buffer whose capacity exceeds 128 KiB. Idle lanes can remain across
multiple registrations.

The immediate limit counts calls across tenants, including background work.
One tenant can exhaust it and cause 503s for another. It provides no tenant
reservation or node memory guarantee. Before enabling, test the intended
mix of slow readers and background work. Sampled health can briefly admit
more work after a load change. Route invalidation and identity fencing do
not wait for this sample.

To disable direct dispatch, set the option to zero and restart. Before
downgrading the node, remove `ingress.residentHttpMaxInFlight` entirely
from its configuration. Older nodes may reject the field even at zero.
Restart with the matching kernel package and syscall allowlists. No
persisted data needs conversion.

Run `ctest --test-dir build -R '^node-resident-http$'` after building
`coworkerd-resident-http-test`. After updating the kernel pin, explicitly run
the [cluster case](../tests/cluster/README.md) with
`node tests/cluster/run.mjs "$kernel" resident-http`. The case compares header fields,
body bytes and public error responses with the option off and on. It
checks the shared drain cutoff before loop notification, direct starts
across a version change, header and query isolation, POST fallback,
headers before the first event, a connected response past its admission
deadline and background completion after a truncated body.

## Measurements for the paired implementation

These Linux arm64 measurements used [coworkerd 7291db43](https://github.com/coworkerd/coworkerd/commit/7291db43f904d32c66ec345b794eab50b3b0a256)
and [workerd 05a3729a](https://github.com/coworkerd/workerd/commit/05a3729a660947df0430be2c0e8066e71259514c)
built together. The service had one CPU and the client ran separately. Each
row describes a separate workload. Check the [kernel manifest](../kernel/artifacts.json)
for the binaries a checkout selects by default.

| Workload | Observed result |
| --- | --- |
| One warm Worker, eight HTTP/1.1 connections, fixed 14-byte response | Median 6,833 requests/s over 12 windows of 65,536 requests |
| One Worker, 16 open sockets, one outstanding 32-byte binary echo per socket | Median 34,892 echoes/s across six starts |
| One Worker, 8,192 then 16,384 sockets, 34 seconds idle at each level | Median 23.14 KiB per additional socket across three starts |
| 1,000 lightweight applications, one open socket per application, 4 GiB without swap | 1,000 active copy threads, zero foreground calls and 2,720 / 2,719 MiB of service cgroup memory in two runs |

The [single-Worker results](https://github.com/coworkerd/coworkerd/pull/1205#pullrequestreview-6572559551)
use warm HTTP connections and established WebSockets. The idle figure divides
the change in anonymous process memory plus cgroup kernel memory by 8,192.
It excludes clients and TLS.
With a different workload, rotating requests across 768 warm applications
without sockets, the measured HTTP P99.9 rose from 8.04 to 15.34 ms compared
with the initial implementation.

The [1,000-application runs](https://github.com/coworkerd/coworkerd/pull/1205#pullrequestreview-6571908017)
used one ordinary process, two quarantine processes, one Durable Object process,
a test loader and test storage, with the sandbox off. Both runs verified 96 HTTP
identities, 1,000 echoes and 1,000 clean closes. Threads and endpoint leases
returned to zero while the 1,000 warm copies stayed cached. This measures
residency and responsiveness. The test stopped at 1,000 applications.
