# Threaded node forwarding

**0.6.4 status.** [Forwarding loops](guide/install.md#forwarding-loops) are on by default.
The accepting loop owns the public connection, selects the route and handles ordinary HTTP transport.
Each loop has its own Binding endpoint and peer sessions. The control loop still decides placement and
admission and manages membership, deployments and shard ownership. The [durable log](durable-log-loop.md#35-peers)
has its own loop and peer sessions. [#439](https://github.com/coworkerd/coworkerd/issues/439) covers the
forwarding loop rollout and the removal of the zero-loop ingress path. Private adapters still serve the
compatibility paths that require the control loop.

Each accepting loop has one pair of local mailboxes with the control loop. On a public native request,
the accepting loop sends the selected request snapshot. Control chooses a destination and sends a
one-use grant. The accepting loop reports whether opening succeeded, and control finishes placement.
Only control can authorize another attempt. The accepting loop posts response completion and releases
the handle separately because backend work and late failures can outlive the response. Cancellation
publishes the client's release time before withdrawing the pending operation. Each loop destroys its
own promises, streams and policy objects.

For a local ordinary WebSocket, control keeps the socket registration and retires the HTTP policy
when setup has finished and the exit watch is gone. Frames do not pass through these mailboxes.
The private capability channel still carries prepared HTTP services, failure services and sockets
requiring transfer. Binding calls and peer protocols retain their own ownership rules. The native
transport to the separate execution process remains in place.

With one forwarding loop per CPU, a comparable four-vCPU node is expected to serve **1,000–1,400 one-row reads/s from one warm database**. In #94 a single forwarding thread capped this path at about 740 reads/s. Removing that shared cap exposes the database's own home as the next single-database limit. Its busiest thread took 0.631 ms CPU per read in #151, equivalent to about 1,580 reads/s at one full core. The lower estimated product range allows for CPU shared with forwarding and the ordinary process. [Database throughput study](database-throughput.md) · [Product profile](node-main-thread-profile.md#dispatch-descriptor-cpu) · [Separate home profile #195](https://github.com/coworkerd/coworkerd/issues/195)

The sections below record the original design, performance estimates and implementation steps for
[#95](https://github.com/coworkerd/coworkerd/issues/95). The measurements refer to the builds named
in each study. [Maintainer's rulings and release order](https://github.com/coworkerd/coworkerd/pull/193#issuecomment-7248392817)

The one-loop node spends 0.296 ms of main-thread CPU per plain reply, 0.876 ms per no-op object call, 1.030 ms per one-row read, and 1.140 ms per confirmed insert in the paired #151 product runs. The bare HTTP forwarder spent 0.078–0.105 ms of its own CPU. Most of the difference cannot be removed by changing how the listeners accept. Moving the work preserves the policy points and gives independent connections independent schedulers. Envoy uses this pattern for downstream affinity and per-loop upstream pools. [Product profile](node-main-thread-profile.md#dispatch-descriptor-cpu) · [Envoy threading model](https://www.envoyproxy.io/docs/envoy/v1.38.5/intro/arch_overview/intro/threading_model) · [Envoy connection lifecycle](https://www.envoyproxy.io/docs/envoy/latest/intro/life_of_a_request)

## Ownership

**Connections.** Each forwarding loop has a KJ I/O provider, timer, task set, HTTP services, and local upstream pools. Start with the effective CPU count from affinity and cgroup quota on Linux. Use a separate Linux `SO_REUSEPORT` TCP listener per loop, and a distinct Unix Binding endpoint per loop. Duplicate the bound descriptor before starting shared Unix accepts such as egress. The loop that accepts or dials a connection owns the stream, HTTP or Cap’n Proto state, capabilities, timeout, and callbacks through its final byte and destruction. The kernel distributes new TCP connections. Existing streams stay on their accepting loop even when one loop has more connections than the others.

On macOS, duplicate a single bound nonblocking TCP listener and register one descriptor in each loop's kqueue. Each loop accepts for itself, yields on a drained queue and tolerates other loops seeing the same readiness. This is a correctness fallback with kernel scheduling, with no Linux distribution or throughput guarantee. It uses the same connection, dispatch and completion code, including per-loop Binding endpoints. There is no acceptor-to-loop socket transfer.

**Control publications.** The control loop publishes one immutable routing view with a monotonic revision. It contains resolved tenant and host routes, deployment version and closure pins, validated configuration and tenant limits, peer instance and address records, and shard route and generation hints. A forwarding loop installs a complete view between callbacks and latches it for a new root. A tree retains its authorized version pins. Later lease and placement checks can still reject it. Share owned immutable buffers and value types with thread-safe reference counting. KJ objects and mutable caches stay with their loop. Coalesce intermediate ordinary publications and keep only the latest uninstalled view per loop. Publish revocations through a separate fenced lifecycle, with acknowledgements where a revoked authority or descriptor may still be in use. A stale view can send a route query to its authority. It cannot grant a generation, lease, or ownership.

| State on today's request path | Owner and boundary |
| --- | --- |
| Host and path matching, tenant lookup, desired versions, compatible flags and binding pins | Main owns `DesiredStateStore` and the tenants index. Forwarders read the installed view and build the invocation envelope. Keep package and asset stores content-addressed. Forwarders cache immutable verified bytes, while the control owner coalesces misses, publishes definition or load decisions, and coordinates invalidation. |
| Secret values, rotation, and log redaction | Main owns the secret dictionary and records what live generations may see. Dispatch consumes the authorized version's immutable secret view. Enable a new generation's redaction before exposing the secret to it. Retain old redaction until the last generation using the value drains. Missing authorization prevents dispatch. |
| Node admission, optional tenant shares, inbound WebSocket places, process slots and mailbox limits | Node root and nested occupancy uses a single packed atomic counter with checked increments and a move-only reservation. Root and nested limits still compare the node-wide sum with their respective thresholds, discounting an already reserved slot on recheck. Separate provisional tenant reservations apply the optional shares and are undone before a refusal returns. Preserve refusal precedence and borrowing rules. Use a node-wide socket counter and generation-scoped process credit counters, with process reconciliation on the control owner. A runtime's admission reply remains authoritative for its own queue and resident state. No per-loop copy multiplies any limit. |
| Placement policy, CPU and process resource admission, code/load checks and process lifecycle | Main owns membership, quarantine, process spawn and replacement, generation transition, load-check coalescing, and policy thresholds. Publish read-only observations and eligibility tokens. The forwarder owns per-attempt selection and retry state. Revalidate a generation credit before dispatch. Release on the existing completion boundary and fail closed when a generation is retired. |
| Live HTTP lease, child sequence, call-tree budget and lease tombstone | The loop that creates the tree owns its root lifetime. Each invocation's receiving loop owns its local capability, budget entry, and children. Route commands to the authority for the parent invocation to consume budget and allocate sequence in one place. Preserve the current split between the caller's allowance and each execution lease. A tree receives the same code pins, expiry, cancel and drain transitions throughout the hop. |
| Usage metering, execution diagnostics and request log | Forwarders account for request, byte and CPU events on the loop that owns the corresponding execution, tagged by node/process generation, tree, invocation and accounting event ID. A metering owner aggregates and flushes immutable deltas. Use bounded asynchronous log queues with the existing sink, redaction and drop semantics. Give billable accounting its own bounded buffering and backpressure, separate from best-effort diagnostics. Deduplicate retried batches at the metering owner. Build state responses from sampled per-loop values and report the age of the samples. |
| Process and peer sockets, RPC pipelines and streaming bodies | The accepting or dialing loop owns its connection and capability graph. Share only immutable endpoint descriptions and generation fences. `ProcessPool` lifecycle and peer membership stay on main. A loop owns each `RuntimeConnection` or `PeerConnection` it creates and the per-connection half-close and keepalive state. |
| Peer authentication, key rotation and replay detection | Main publishes authorized key material and owns retirement generations. Signature verification can run on the accepting loop. The node-wide replay-cache owner reserves a verified nonce during the signed peer CONNECT handshake, before the RPC session is accepted. A second listener must see the same nonce decision. Multiplexed requests on an established session use its authenticated instance and generation and the normal per-call authorization. |
| Managed and hibernated WebSockets | Each active network relay stays on its ingress loop. The registry has a single owner for each socket ID and generation, and persistent hibernation state stays with the object's home/storage authority. Registry commands carry socket and object generation, facet and frame sequence. A transfer changes the authoritative entry after the destination has acknowledged the saved state. Frames already assigned to the old generation either drain in order or fail with the existing reset/close semantics. Node-wide buffered-frame credit still bounds bytes across all loops. |
| Shard authority, alarms, ownership transitions and recovery | Main owns membership and `DurableShards` state, including acquire, renew, fence and publish. An immutable snapshot supplies a hint to locate the current owner. The shard/data epoch and live permit fence every durable admission. A bounded preparation queue coalesces cold opens per object and generation, with alarms going through that same authority and object gate. |
| WAL channels, sequence and confirmation state, replication and local file writes | Each process generation's WAL transport is pinned to its assigned I/O loop. One durability loop owns `DurableLog`, the logical channel and peer tables, sequence and frontiers, and per-object blocked state. A completed WAL record and its acknowledgement cross the queue pair once. Keep the ordered log writer and flushes on that writer. Delegate reconstruct, decode and other blocking file operations to recovery workers in the existing crash-safe order. |
| Egress, outbound authorization, and destination quotas | Each egress socket stays on its loop. Egress checks DNS results and policy before connecting, with the current isolation rules. The view supplies read-only tenant policy. Node-wide and per-tenant egress credits remain shared counters or serialized token grants from one owner when enabled. |
| Control-plane endpoints, shutdown, process sampling and health | Main keeps management and cluster mutations. A forwarding loop routes management traffic to main as an authenticated command if it shares a listener. Collect bounded summaries from the owners for management reads. Stop accepting before shutdown drains invocation and generation state, then close owner-local connections, queues and loops. |

The node preserves the documented admission and object contracts, including the lower new-root threshold, the stronger allowance for already admitted nested work, the WebSocket upgrade credit, and the per-event lease. [Admission and durable state](cluster-state.md) · [Call leases and nested bindings](architecture.md) · [Threaded object homes](threaded-durable-processes.md)

## Calls, returns, and lifetime

1. **Ingress.** Loop A accepts the client, latches a view, reserves a root and registers its invocation before sending any bytes to a child. The registration includes loop and incarnation in a node-local locator keyed by trusted invocation identity. For instance, allocate invocation identifiers in disjoint loop ranges and resolve them against that loop's table. The runtime already carries the invocation identifier. A locator selects a candidate authority, and the receiving side validates the authenticated peer or process generation, parent, tree and event state there. A tenant-supplied identifier grants no rights.
2. **Process delivery.** The launcher and generation controller remain on main. Each loop opens its own connection to the selected generation's private endpoint, owns its own idle connects and RPC pipelining, and obeys the shared generation's descriptor and call credits. Preserve the threaded preface, the admission response, the durable budget ticket and the existing generation checks. Route a ticket acknowledgement or drop by generation and loop to the invocation that owns it. A generation change stops new use, cancels old pools and invalidates outstanding tickets. A pre-execution refusal permits the existing retry policy. Once dispatch may have occurred, a lost reply is uncertain and cannot lead to a replay.
3. **Nested return.** Default to the local tree owner's Binding endpoint. A receives its Worker's callback, debits and authorizes it locally, and writes the object result on that Binding connection. The Worker resumes its root and replies on its original execution connection to A. If a callback must arrive on B, B submits one authorization command to the parent's owner and receives one grant or refusal on B. The object result still returns on B's original connection. A cold object asks the preparation owner by object identity. Every cross-loop completion matches a pending operation and generation and settles the recipient's promise once.
4. **Peers.** Each forwarding loop may dial one authenticated session per current peer instance, plus a bounded replacement while the old session drains. Peer CONNECT verifies the signature and spends a nonce once, at handshake. The main cache returns one grant/refusal to the accepting loop. This exchange belongs to connection setup or rekeying. An established Cap’n Proto request and its result stay with the session's loop. The remote node can use its accepting loop for that node's local subtree. A callback on another loop that needs an existing parent authority uses the same authorization exchange as B above. Track liveness per session, and fence every session for an obsolete instance. A session loss affects the live calls carried on it. The [durability owner](durable-log-loop.md#35-peers) uses a dedicated session per peer and counts distinct authenticated peer identities. The forwarding loop hands an incoming durable-log connection to that owner during setup. Batching, selected replica count and peer traffic are separate from the zero-peer insert case.
5. **Streaming and capabilities.** Keep both ends of each generic HTTP/RPC bridge on one loop whenever possible, including JS RPC arguments, result capabilities and membrane revocation. Keep Cap’n Proto message readers, pipelines, clients and response objects on their original loop. For a route that needs an explicit cross-loop byte transfer, pass a fixed-size ownership transfer plus a return credit. For a cross-loop retained capability, keep the actual capability at its owner and export a loop-local wrapper that submits typed operations with an owner-local handle. Revocation drops the wrapper and releases the handle on the owner. Exercise lifecycle and callback ordering before enabling such paths for multiple loops.

A command carries a reply loop, generation and non-reused operation ID. Store the fulfiller and cancellation state only on the reply loop. Queue push publishes an immutable value before waking the receiver. Wakes are coalesced and drains are bounded so one producer cannot delay socket polling indefinitely. A loop that receives cancellation after completion ignores the stale key. A completion after cancellation can return credit but cannot write to the socket. Reserve control capacity for cancellation, credit return, fencing and shutdown. Backpressure submits only work with byte and command credit, preserving the existing precise pre-dispatch refusal versus uncertain-result boundary. No loop waits synchronously on another. Use a per-connection FIFO for related protocol events and owner sequencing for cross-source order. Arbitrary concurrency between producers is expected. [Current result and error contract](guide/errors.md)

### Binding endpoint selection

The native server currently reads one process-wide `COWORKERD_THREADED_BINDING_ADDRESS`. The ordinary and durable invocation bridges dial that address for callbacks. Give the child a generation-scoped, launcher-authorized table of node-local Unix endpoints. Add an endpoint selector to the trusted invocation data at `startEvent` / `startNativeEvent`. Each execution context latches its local tree loop's selector. HTTP, JS RPC and durable Binding callbacks resolve it inside the native bridge before dialing. Keep socket-control, code source, egress and WAL endpoints on their existing authority paths. The selector is separate from tenant props, isolate/module cache keys and any peer's node-local selector. The receiving listener still validates process generation, invocation and parent/tree identity. When the tree moves to a peer, that node assigns its own local endpoint. This requires a private native protocol change in the workerd fork and a companion product/pin change. Keep the existing endpoint during protocol transition, with an explicit compatibility check and the same authority on every version. Reject a generation mismatch before dispatch instead of guessing a new owner. Once both ends support the selector, one-loop mode uses the same table with one entry. No launcher descriptor per invocation is needed. The additional listener descriptors are budgeted below.

A loop selector and a local table lookup avoid the normal parent authorization round trip. Compare against a shared Binding socket and count actual wrong-loop accepts. With independent, perfectly uniform accepts, 15 out of 16 callbacks would land away from the parent on a 16-loop node. That fraction is a sensitivity, since real sessions have affinity. The measured saving per avoided lookup comes from the loaded mailbox result below. Prefer the per-loop endpoint even when median queue overhead is small, since it removes the cross-loop wait from each same-node child call. Test nested HTTP/JS RPC, same-process different trees, remote subtrees, reconnect, generation retirement, and retained callbacks. Keep peer and exceptional owner crossings explicit.

### Connection and descriptor budget at sixteen loops

Native sessions are per Worker copy, not a fixed pool of 32 per process generation.
With forwarding disabled, the existing CONTROL dialing loop keeps at most one registered
session per copy until the process closes it; no new idle cap is imposed. With forwarding
enabled, each accepting loop owns one least-recently-used idle cache across its generation
transports. Its share is `floor(invocationDescriptorLimit / (2 * forwardingLoopCount))`;
all accepting loops together reserve at most half that descriptor budget for idle native
sessions. Reusing a session removes it from the idle LRU, and only a final use release
returns it at the most-recent end. Active/exported sessions are never eviction candidates.
Physical descriptors remain charged until owner-local destruction; all dialing still obeys
the existing shared descriptor budget. The split is conservative and does not borrow idle
capacity from other loops. A process may temporarily name a cached session whose close it
has not yet observed: registration then retries once with session reuse disabled, before
any invocation submission. Generation retirement still fences all sessions belonging to it.
The native Binding selector adds a listener per loop, not a persistent callback connection
per loop/generation.

For each remote peer, reserve sixteen outgoing and up to sixteen incoming active sessions. Each dialing loop may have one old and one new session during rotation. Inbound limits apply across accepting loops since several dials can land on the same acceptor. Bound old-session drain before opening a third generation. That makes **32 sessions per peer steady, 64 reserved**, including the bounded replacement. For a three-node cluster this is 64 steady and 128 reserved descriptors per node. A durability stream uses the designated forwarding session. Allocate a pre-authentication credit from the declared capacity for `P` remote peers before accepting. After authentication, charge the session to its peer's allotment or refuse it and return the credit. The global cap includes pending handshakes. The signed CONNECT nonce check is at session setup. Standalone peer HTTP requests retain their own authentication rules. The storage replication target of two peers is separate from the number of live peers in the topology.

For a Linux node with four forwarder-owned listeners (HTTP, peer, Binding and enabled egress), allocate 60 more listener FDs than today's one-loop node, and plan up to eight poller/wake/mailbox FDs per forwarding, control or durability loop, or 144 total. The source listener stays on main. As a first conservative reservation, add `204 + 64P` to today's FD requirement while retaining the existing miscellaneous reserve. The fixed thread plan also accounts for sixteen forwarding loops and the durability loop. With `S` effective ordinary call slots, 512 durable slots, the default 2,048 WebSocket places and room for their full reservation, today's computed requirement for this process shape is `16S + 7,296`. The revised sixteen-loop requirement is **`16S + 7,500 + 64P`**. For two remote peers and `S = 512`, that is **15,820** instead of 15,488. For a 16 GiB memory budget and enough tasks and descriptors, today's default slot calculation would yield `S = 2,621`, giving **49,564** instead of 49,232. These are start reservations. Actual use follows live connections and initialized pools. Include the added fixed budget before deriving slots and WebSocket capacity, publish the resulting limits and apply today's host hard-limit/refusal rules. Verify steady and rotation-high-water readings on the implementation. [Current startup limits](../node/main.c++) · [Ingress descriptor limits](guide/install.md#inbound-websocket-capacity)

## Object order, copying, and confirmation

**Object order.** Requests for an object key and data epoch route to one current shard owner and one home. Forwarders can prepare concurrently. The home still admits events through its existing mailbox, actor input gate and tree sequencing, including alarms and WebSocket events. A stream can suspend and interleave only as the existing runtime permits. Use the home order and existing call sequence, never accept time at independent HTTP loops, as the authority. An open, retirement or reset is generation scoped. Home replacement fences or drains the preceding generation and waits for confirmed close where required. Wake or adoption can then resume with the right ordering and committed state.

**Replication and acknowledgement.** The durability owner receives each record from the process channel with its origin generation, shard epoch, data epoch and object identity. Assign log order there. Put a seal behind the writes it covers and drain the old writer before switching epochs. A record becomes eligible for replication only after the local append frontier includes it. Count a positive peer receipt only for the current authenticated peer, instance, epoch and record. Preserve the requirement up to the configured number of reachable selected peers. A nonempty selection with no reachable peers waits or fails under the existing policy. An empty peer selection uses the local flush frontier. A refused or stale receipt cannot advance confirmation or a recovery cursor. The confirmation loop releases a record only when its append and durability condition and all earlier outstanding writes for that object are satisfied. [Existing log contract](cluster-state.md#the-peers-floor) · [Separate append/flush writer](node-main-thread-profile.md#durable-log-io)

Before a positive acknowledgement, check the node membership lease with the existing clock and the shard and process generation fences. The durability owner judges the lease itself, under a lock it shares with the membership ([the durable log on an event loop of its own](durable-log-loop.md), section 3.1). Preserve the current held, wait and lost behavior during a heartbeat. Make confirmation and revocation share a linearization point under the epoch permit. Main closes the fenced permit before announcing an ownership transition. A confirmation either reserves its positive decision while the permit is valid or waits/refuses. A closed or expired permit cannot yield a new positive decision. Main does not wait for confirmations that are already decided: each was decided before the permit closed, when its record was already held where the next owner reads it. Deliver only a matching acknowledgement back to the process channel. The runtime output gate allows a committed write to contribute bytes to the response only after its WAL acknowledgement. Advancing an OS buffer, enqueuing a write or dropping a client connection is insufficient for confirmation.

**Copying and backpressure.** Copy transient headers, descriptor data, identifiers and small control records into owner-neutral values at an inter-loop boundary. Where a header view aliases an input buffer, keep the immutable backing alive or copy that header before posting. Move or share immutable refcounted body, WebSocket and WAL buffers for as long as any operation needs them. Account queued bytes across ownership changes. Keep the existing upload and confirmation lifetime rules. Each subsequent boundary can borrow an owned span on its own event loop and attach the owner until the downstream send or upload acknowledgement. Keep TLS/RPC framing and JS deserialization on the appropriate endpoint. Record bytes copied, held bytes, and queue residency per operation so a hidden whole-body copy or credit leak shows up in tests.

**WebSocket handoff to a remote object.** When an ordinary Worker passes through an untouched WebSocket from a Durable Object, the execution node can retire the Worker bridge. CONTROL matches the upgrade nonce to the object's receipt and checks the parent lease, object identity, membership epoch and authenticated peer session. A replacement session cannot finish an earlier session's offer.

The public socket and the Binding socket each keep their pending read and ordered writer on their own forwarding loop. CONTROL compares the number of messages delivered in each direction after pending writes drain. At the first matching boundary it asks the home to release the HTTP request. The sockets can make progress during that call, so the owners pause and compare counts again before committing. If the counts differ, the original pumps resume and the next write or close wakes the handoff. Once the public owner commits, loss of the home closes the client.

After both owners commit, each direction can pass one decoded frame at a time between loops. The next read waits for the destination write. CONTROL still manages the connection lease and registry. On the object's home node, each managed message still needs a CONTROL decision to order delivery against wake, handoff and close ([#494](https://github.com/coworkerd/coworkerd/issues/494)). Pausing the execution node's CONTROL after handoff therefore tests a different path from pausing the object's home.

**WebSocket memory.** When a process session opens, it takes a fixed charge from the node's byte budget. The session arena keeps the [existing 64 MiB encoded message limit at each end](execution-model.md#resource-admission-and-lifetime-of-a-process-generation). On the accepting-loop path the node-wide byte budget covers the public and Worker receive buffers, the decoded frame held for its ordered write and the node's explicit delivery copies. A pending send or handover keeps the charge until its last owner releases the buffer.

For a peer send, the frame charge lasts through the write to the RPC stream. The stream may retain a separate encoded copy until acknowledgement. Cap'n Proto streaming flow control limits outstanding writes by its own byte window, which a single message can exceed. Those encoded bytes are outside the frame charge. The compatibility relay for guarded upgrades still uses the old Worker-side decoder without this allocator. Its Worker receive buffers remain outside the frame budget until the relay is removed.

## Prototype and performance envelope

### One, two and four KJ loops

The official bare forwarder's test binary runs one HTTP bridge and upstream pool per KJ loop, including its one-loop prototype mode. Linux `SO_REUSEPORT` assigns each accepted connection to a loop. The timed fixture sends persistent HTTP/1.1 requests over IPv4 loopback to a fixed upstream that returns the same small JSON body as the plain profile request. The client verifies status, length and body on every reply. Each connection primes one reply and then keeps one request in flight. All cases used the same standard Ubuntu 24.04 x86-64 hosted VM, runner **1000003126**, with four vCPUs on an Intel Xeon 6975P-C, Linux `7.0.0-1018-aws`, and image `20261122.23.1`. The test isolates accept and HTTP forwarding. The node/child protocol, database work, leases, durability and inter-loop message cost are outside this fixture. [Runner and binaries](threaded-node-forwarding/runner.txt) · [Hosted run and raw artifact](https://github.com/coworkerd/coworkerd/actions/runs/46203804220/artifacts/15286778322)

The job rotates the order and runs three five-second windows for every cell. Across 15 windows the client counted 6,931,925 valid replies within the timed interval. The table reports medians across those windows. P99 uses every 64th reply on each connection. CPU is in cores used, from the Linux tick deltas. A "loop range" is the range across the named forwarding loops' median CPU.

| Path | Connections | Replies/s | Versus one loop | Forwarding loop CPU range | Client / upstream CPU | Host CPU | Sampled p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Direct upstream | 128 | 175,647 | — | — | 1.22 / 2.40 | 3.59 | 2.79 ms |
| One loop | 128 | 48,327 | 1.00× | 0.98 | 0.78 / 0.94 | 2.57 | 8.76 ms |
| Two loops | 128 | 73,978 | 1.53× | 0.80–0.82 | 0.82 / 1.13 | 3.53 | 6.12 ms |
| Four loops | 128 | 81,336 | 1.68× | 0.43–0.49 | 0.82 / 1.18 | 3.84 | 5.20 ms |
| Four loops | 256 | 82,897 | 1.72× | 0.46–0.54 | 0.80 / 1.17 | 3.89 | 9.38 ms |

One loop is almost fully busy. At four loops the guest uses about 96% of its CPU, while its busiest forwarding loop uses about half a core. The sampled cgroup recorded zero throttling. Doubling the connections adds 1.9% throughput and raises p99. The same client and upstream sustain 175,647 replies/s directly. These controls point to shared guest CPU and socket work as the main constraint at four, with about two cores taken by the colocated client and upstream. The measurement does not isolate cache effects or predict the four-loop rate with those processes on separate machines. The earlier #151 measurement supplies a distinct product CPU baseline. [Window records](threaded-node-forwarding/windows.jsonl) · [Computed summary](threaded-node-forwarding/summary.jsonl)

To regenerate the summary from the checked-in windows:

```sh
python3 -B tests/cluster/main-thread-profile/measure-forwarding.py docs/threaded-node-forwarding/windows.jsonl
```

To repeat the prototype, use a quiet four-vCPU Linux host with Clang 19, Go, CMake, Ninja and the [node build dependencies](../CONTRIBUTING.md#building). The same checkout builds both binaries, and the driver holds the runner and fixtures constant.

```sh
export CC=clang-19 CXX=clang++-19 GOMAXPROCS=4 CMAKE_BUILD_PARALLEL_LEVEL=4
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --target coworkerd-bench-http-forwarder
go build -o build/forwarding-load tests/cluster/main-thread-profile/forwarding-load.go
python3 -B tests/cluster/main-thread-profile/measure-forwarding.py build/forwarding-windows.jsonl \
  --forwarder build/coworkerd-bench-http-forwarder --load build/forwarding-load
```

### Loaded mailbox round trips

The separate mailbox prototype ran on one four-vCPU Ubuntu 24.04 hosted VM, runner **1000003178**, Intel Xeon 6975P-C, Linux `7.0.0-1018-aws`. Two caller loops send fixed-size 32-byte records to one shared owner and get matching completion records back. Each mailbox is a bounded 4,096-record MPSC ring protected by a short mutex, with an `eventfd` wake on empty-to-nonempty and a receive slice of at most 32 records. A runnable queue yields to the socket/timer polling turn between slices. The caller and owner use a pollable timer to spend 100 µs of each 500 µs period on the same synthetic background work. Caller phases are staggered and each issues a fixed batch on its timer. The inline control keeps all three loops and their timed background work, but applies the response operation on each caller instead of posting it. [Hosted artifact and provenance](https://github.com/coworkerd/coworkerd/actions/runs/46213202617/artifacts/15290298778) · [Runner record](threaded-node-forwarding/mailbox-runner.txt)

All 18 four-second windows completed, with 1,248,000 validated queued exchanges and the same number of inline controls. CPU uses each loop's scheduled thread clock, and latency runs from enqueue attempt to receipt validation. Added values are medians of three within-round differences between queued and inline. Caller CPU adds both calling loops and divides by all completed exchanges. The owner column uses just the owner clock. Absolute queued CPU cores are shown in caller 0, caller 1, owner order.

| Offered exchanges/s | Queued CPU, cores by loop | Added caller CPU/exchange | Added owner CPU/exchange | Added p50 | Added p99 | Peak queue |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 4,000 | 0.23 / 0.24 / 0.24 | 12.28 µs | 8.31 µs | 25.94 µs | 32.85 µs | 2 |
| 20,000 | 0.23 / 0.24 / 0.25 | 2.33 µs | 1.78 µs | 25.50 µs | 31.38 µs | 30 |
| 80,000 | 0.24 / 0.24 / 0.25 | 0.68 µs | 0.47 µs | 23.77 µs | 34.28 µs | 60 |

Use 4,000/s, the lightest measured cell, as a planning charge for the forecast. The two ownership crossings cost about 20.59 µs of aggregate CPU there. For a same-node callback whose shared listener would land on another loop, a per-loop endpoint removes that exchange and its measured 25.94/32.85 µs added p50/p99. At sixteen loops the uniform-accept sensitivity above would save about 19.30 µs of CPU per nested call averaged across matching and mismatching accepts. The per-loop selector's lookup and any connection-pool consequences still need measurement in the product. Larger bursts amortize wakes in this fixture. Across the three rates, the paired added p99 reached 45.02 µs in an individual window. Each loop used about a quarter of one core, so this demonstrates a small-command handoff under paced background work. Saturated-owner behavior and KJ/Cap’n Proto latency remain unmeasured. Variable payloads, actual event-loop load, affinity, fan-in, priority control messages, and full-queue behavior need separate product measurements. [Raw windows](threaded-node-forwarding/mailbox-windows.jsonl) · [Computed summary](threaded-node-forwarding/mailbox-summary.jsonl)

Recompute from the raw windows or build the test-only diagnostic on Linux:

```sh
python3 -B tests/cluster/main-thread-profile/summarize-mailbox.py docs/threaded-node-forwarding/mailbox-windows.jsonl
c++ -O3 -std=c++20 -Wall -Wextra -Werror -pthread \
  tests/cluster/main-thread-profile/mailbox-prototype.c++ -o mailbox-prototype
./mailbox-prototype local 1 4
./mailbox-prototype queued 1 4
```

Batches of 1, 5 and 20 produce 4k, 20k and 80k exchanges/s. The [hosted workflow](https://github.com/coworkerd/coworkerd/blob/381da14e533076d697483dea54f8ff57440366a4/.github/workflows/mailbox-prototype.yml) rotates mode and batch order. The accepted job's workflow checkout is `381da14e533076d697483dea54f8ff57440366a4`, and the benchmark source is `c9d996cfa69937d43dc1b8c28e10ee00baca128d`.

Define one exchange as a command crossing to an owner and its completion crossing back. That is **two queue deliveries**. The return is part of the same exchange even if it needs a wake of its own. Reuse of a peer RPC session is a wire round trip and carries its own transport CPU and latency. The following deliberately counts only new in-process mailbox exchanges, for warm local requests with a current view, no retries, and one confirmed WAL record per insert.

| #151 workload | Per-loop Binding endpoint | Shared Binding listener, if the callback lands on another loop | Exchange whose owner serves the request |
| --- | ---: | ---: | --- |
| Plain response | 0 | 0 | Routes and limits are local or read from the installed view. |
| No-op object | 0 | 1 | Only the alternate listener needs a grant from the parent invocation owner. |
| One-row read | 0 | 1 | Same authorization as the no-op. The read sends no committed WAL record. |
| Confirmed insert, local flush | 1 | 2 | The process WAL I/O loop exchanges one record and ACK with the durability owner. The alternate Binding accept adds its own authorization exchange. |

The existing append-worker job and completion already occur in #151. Do not charge them again as new forwarding mail. A cold preparation, a stale-generation recheck or an actual additional wrong-loop operation adds its own measured exchange. Count extra WAL chunks, cancellation/credit signals, incoming replicated records and remote ACK forwarding separately. A verified peer CONNECT adds one replay-owner exchange per newly accepted session, including rekey or reconnect. It adds zero to each request multiplexed on a warm session. A warm peer request can keep both its calls and replies with their endpoint owners. Count an authorization exchange for each actual parent lookup on another loop, whether the callback uses a common listener or shares a peer session with another tree.

### Node and database ceilings

Use workload-specific CPU budgets. With `F` usable forwarding cores and forwarding demand `tF` ms per request, a perfectly distributed forwarding ceiling is `1000 * F / tF` replies/s. Also bound the result by the busiest serial owner (`1000 / tOwner`), the whole-host budget, active execution/admission credits, and the runtime or storage service rate. For uneven connection placement, use the most heavily loaded loop. Reserve headroom for the main loop, child processes and kernel work rather than multiplying rates by the loop count.

The following estimates reuse the three direct #151 candidate windows. Let `C` and `O` be the added caller and owner CPU per mailbox exchange. Charge `k*(C+O)` to the shared host per reply with `k` from the table. A forwarding-only estimate provisionally charges the entire historical main-thread cost to forwarding. For each exchange add `C` to the forwarding sender and `O` only when its owner is also a forwarding loop. Separately limit the busiest owner. Dividing four cores by median node, ordinary and durable CPU plus the added exchange CPU gives an optimistic shared-host ceiling before client, other control work, and unmeasured queue payload work. Assign a caller/owner cost to each actual loop when comparing owner ceilings. The model uses CPU deltas for capacity. Synthetic per-exchange p99s do not compose into an end-to-end p99. [Paired raw CPU windows](node-main-thread-profile/dispatch-cpu/) · [Earlier one and eight database study](database-throughput.md)

| Request | Old node main CPU, ms/reply | Default exchanges / added total CPU | Four forwarding cores only | Four shared vCPUs, node plus children |
| --- | ---: | ---: | ---: | ---: |
| Plain response | 0.296 | 0 / 0 | 13,500/s | 5,250/s |
| No-op object | 0.876 | 0 / 0 | 4,570/s | 1,690/s |
| One-row read | 1.030 | 0 / 0 | 3,880/s | 1,400/s |
| Confirmed insert | 1.140 | 1 / 20.59 µs | 3,470/s | 1,260/s |

If authorization also crosses a loop, charge one additional 20.59 µs on the host, with 12.28 µs on the caller and 8.31 µs on the forwarding owner. That would put the mismatched no-op and read at about 1,675 and 1,388/s in the shared-host model. A mismatched local insert carries 41.18 µs total added CPU and a shared-host ceiling of about 1,255/s. These figures assume the historical operations remain comparable and the synthetic charge applies. They expose where the handoffs count and bound the precision claimed for the forecast.

**One database.** Its one home and one writer project about 1,580 reads/s or 1,380 inserts/s at one fully busy home thread using 0.631/0.723 ms per operation from #151. On a comparable shared four-vCPU host the expected range is 1,000–1,400 reads/s or 900–1,250 locally confirmed inserts/s. Reaching the upper ends needs available CPU, bounded queue delay and storage comparable to the measurements. Peer-confirmed inserts also depend on replicas, network and local append. The home CPU breakdown belongs to [#195](https://github.com/coworkerd/coworkerd/issues/195).

**Node-wide durability owner.** The #116 trace attributed 0.096 ms of 1.511 ms insert CPU per reply to the durable-log stage (6.4%). It included about 0.033 ms of on-CPU local flush work, plus other stages of the log path. The #151 release windows give 1.140 ms on the node's main thread after append and flush moved out, with no new stage split. Transferring the 6.4% share gives about 0.072 ms. Retaining the full older 0.096 ms assigns 8.4% of the #151 total, including work now on the file writer. Treat 0.072–0.096 ms as two planning scenarios and add `O` for the local record/ACK exchange. This is a proxy estimate for one serialized owner. The profiles do not directly attribute current owner CPU, unclassified RPC work, peer work or recovery load. Report owner, file writer, and replica cost separately in the product test. [Sampled stages and flush trace](node-main-thread-profile.md#where-the-node-spends-cpu)

Adding the measured 8.31 µs owner charge puts the proxy at **80–104 µs per local insert**, equivalent to roughly **9,600–12,500 inserts/s** at a fully busy coordinator. One home reaches about **1,380 inserts/s** on CPU. On four shared cores the node-wide forecast is about **1,260 inserts/s** for the profiled shape even across independent databases, since forwarding and children share those cores. The serial durability estimate and one-home estimate are far apart. The home and shared-host ceilings are close on this resource budget. A heavily loaded replica, disk, or larger-record workload can tighten the node-wide ceiling. If the measured coordinator later approaches the home-scale rate despite spare CPU elsewhere, divide its ownership by shard while preserving one ordered WAL stream per object. A partitioned coordinator and its on-disk implications would need a separate design.

Keep the two passes for the first implementation. At four vCPUs the retained cost is compatible with increasing aggregate throughput, but a no-op object still uses about three times the forwarding CPU of a plain reply in the old profile. If the four-loop product hits the forwarding budget while the home, load generator and durability owner still have headroom, profile the second pass again and return with an explicit design for combining work that preserves the admission, lease, metering and confirmation boundaries. A home or WAL limit calls for work on that stage first.

**Product acceptance.** On one isolated hosted machine, compare the old service and the new path using the same release kernel, load generator, object versions and disk. Sweep offered load with one, two and four loops using the new implementation at every count. Run all four profile workloads, one and eight independent databases, and a balanced multi-Worker plain case. Keep at least 1.4× the one-loop plain throughput, 1.25× the one-database read throughput and 1.2× the locally confirmed insert throughput as floors on a comparable four-vCPU host. At the #151 rates these are about 4,300 replies/s, 1,070 reads/s and 910 inserts/s.

- At the four-loop ceiling of **each workload**, report validated replies/s, p50/p99, refusal reasons, and one CPU row per owner. Show F0/F1/F2/F3 separately, main, durability coordinator, log writer, busiest database home, ordinary process, and client and host totals. Include CPU in cores and µs per reply, per-owner queue depth/wait and handoff counts, and make the limiting stage explicit. If the colocated guest saturates before the forwarders, repeat with reserved cores for the children and load generation, or a separate client, before attributing a forwarding limit. Keep those measurements labeled separately.
- Compare `sum(F0...Fn CPU) / successful replies` for one and four loops both at common offered load and at their own ceilings. A proposed structural check is at most 10% additional forwarding CPU/reply with four loops for the matched load. Investigate any larger increase and annotate the comparison at saturation with the limiting stage.
- Warm a valid plain Worker and its execution connections, then hold the **main control event loop** for one measured second with a test barrier and keep independent warm traffic offered at a steady rate below saturation. Require valid replies in every 100 ms bucket of the hold and at least 90% of the matched no-hold completions over the second. Report observed pause duration, established and new warm connections, per-loop completions and timing, and a control-dependent request that waits. Run the same workload without the hold for comparison.
- Read back every acknowledged insert. Measure one long-lived connection, one busy tenant beside a low-rate tenant, and peer-confirmed writes. Compare p50, p99 and queue waits at matched offered load. Bring a material tail or resource regression back with the trace.

## Landing and race checks

The plan and progress notes below describe each step at the time of its review. For the current default
and node state, see the [operator guide](guide/install.md#forwarding-loops).

1. Extract the read-only view and explicit lifetime/credit handles while using the existing single loop. Use temporary owner adapters to compare routing, pinned versions, secret rotation and overload disposition in existing fixtures. Add deterministic generation and reservation tests that fail on stale completion or double release.
2. Put listeners, timers, connections and stateless request/response forwarding on a single dedicated forwarding loop. Keep an owner-thread adapter for the state that has not moved. Turn on a second and fourth loop in tests before changing the production default. Prove keep-alive/stream/WebSocket affinity, per-tenant and global saturation, deployment flips, first/cold opens and one- and multi-node placement. Exercise egress isolation with concurrent snapshot churn.
3. Move Binding and peer invocation bridges to their owning loops and introduce the native per-loop selector, ordered lease/credit exchanges and peer-session generation fences. Exercise HTTP, JS RPC and retained handles, live client FIN, early reset, slot recovery, peer pause and an uncertain result with no replay. Force completion, drain, and cancellation reorderings using a small injected mailbox scheduler. Verify exact debit/refund and one execution per accepted attempt.
4. Move the durability and socket ownership boundaries, retaining the existing per-object protocol. The durable log has a loop of its own and reads the processes' channels there, so a record and its confirmation cross no queue, and it has sessions of its own with its peers ([the durable log on an event loop of its own](durable-log-loop.md)). Run replication, ownership, readback after confirmed writes, alarms, hibernation/adoption, home retirement and restart through all loop counts. Include a lost old-generation ACK, a stale peer answer, an object waking while its home retires, and backlog while a shard moves. Inject failures at every durable record boundary and keep the crash-order and disk-stall checks from #22.
5. Switch Linux to the effective CPU default after the performance gates. Remove temporary compatibility adapters and the old single-structural-loop path. A count of one keeps the same ownership, mailbox, and dispatch implementation for diagnosis. Measure descriptor reservations, objects in flight, queued/streaming bytes, long-lived peer distribution, main-loop stall attribution, and per-worker CPU on every accepted step.

Keep the existing CI component and cluster suite green at each step. First run the normal Linux/macOS builds and all cluster shards. Additionally run Linux with the one-loop and four-loop modes against the same packaged kernel. Use deliberate async barriers to cover publication while a dispatch starts, cancellation racing an ACK, stale generation reuse, concurrent budget release, WAL ACK versus lease loss, and pending operations during shutdown. Run each failing mutation with its matching regression to show the assertion observes the ordering error.

Add a dedicated Linux x86-64 CI job that compiles and links the **node and the node's C++ dependencies**, including KJ and Cap’n Proto, with ThreadSanitizer. Build the launcher and test binaries as usual, and use the pinned release kernel in the other processes. A suggested sanitizer build is:

```sh
export TSAN_OPTIONS=halt_on_error=1
KERNEL_DIR=$(python3 scripts/fetch-kernel.py)
npm ci --prefix cli
CC=clang-19 CXX=clang++-19 cmake -S . -B build/tsan -G Ninja \
  -DCMAKE_BUILD_TYPE=RelWithDebInfo \
  -DCMAKE_CXX_FLAGS='-fsanitize=thread -fno-omit-frame-pointer' \
  -DCMAKE_CXX_FLAGS_RELWITHDEBINFO='-O1 -g -DNDEBUG' \
  -DCMAKE_EXE_LINKER_FLAGS=-fsanitize=thread \
  -DCOWORKERD_TEST_WORKERD="$KERNEL_DIR/workerd"
cmake --build build/tsan --target check coworkerd-apiserver coworkerd-launcher
COWORKERD_CLUSTER_BIN_DIR="$PWD/build/tsan" \
  node tests/cluster/run.mjs "$KERNEL_DIR"
```

Set `TSAN_OPTIONS=halt_on_error=1` in the job before running any tests. Collect symbolized stderr and fail the job on a race or sanitizer startup failure. Set the ASLR/shadow-memory environment on a suitable runner and verify it with a tiny known-race test that must fail, then run the ordinary tests cleanly. Allow wider fixture deadlines for sanitizer runs while preserving the event ordering and liveness assertions. Keep Release throughput jobs separate. Sanitizer coverage reaches in-process shared memory and queue synchronization. The independent process protocol and durable crash semantics still need the explicit fault tests. [Clang ThreadSanitizer](https://clang.llvm.org/docs/ThreadSanitizer.html)

The design preflight built the current node and its instrumented C++ dependencies with Clang 19 on a separate Ubuntu 24.04 x86-64 VM. The deliberately racy program returned 66 with a symbolized race, the node ran `--version`, and all seven selected CTests passed. Those cover the event loop, tree lease, admission, placement, peer half-close, live lease and descriptor JSON on the existing node. The production multi-loop race and cluster gates apply once those paths exist. [TSan baseline job and logs](https://github.com/coworkerd/coworkerd/actions/runs/46203967338/artifacts/15286568149)

### Step 1 follow-up

The next Step 1 PR under [#95](https://github.com/coworkerd/coworkerd/issues/95), **Extract invocation lease records and fence stale completions**, owns the generation tests. The ingress and admission increment provides the routing differential and tests for duplicate credit release and owner teardown. [Ingress and admission PR](https://github.com/coworkerd/coworkerd/pull/199)

Keep the follow-up on the existing loop. Use a deterministic barrier to hold a completion from the old invocation tree or process generation, publish a replacement under the same logical key, then deliver the old completion and its duplicate. Check that the replacement's lease stays open and its counters stay charged until its own completion, when they return exactly once. Repeat with cancellation or teardown before the delayed completion. Run the tests with the generation check removed and require a failure before considering Step 1 complete.

### Step 2 entry checks

- Publish the routing view with explicit ordering between the control loop and its forwarding readers. Cover a reader retaining the previous view during publication. The publication pairs routes with hostname ownership. Each loop compares the monotonic publication revision before selecting. A changed revision takes the mutex to acquire a new handle, and unchanged requests use the loop's cached handle.
- Keep reservations and their map iterators on their owning loop. Route completions to that owner or use an explicitly synchronized representation.
- Take a coherent admission count and combine the limit decision with the reservation. The current `reserve()` assumes its caller already checked the limits. Cover simultaneous last-credit attempts and rechecks of an existing reservation against node and tenant limits.
- Before moving dispatch, pin the observable `AdmissionSlot::finish()` order with a deterministic test. Check execution decision, lease close, process completion, durable notification, credit return and object activity cleanup. Include duplicate completion.
- Serve namespace ownership through an owner-thread lookup or an immutable projection. Cover a dispatch during a namespace update. The catalog's `namespaceOwnerIndex` performs lazy mutation.

These checks came from the review of the single-loop increment. The implementation is planned for 0.6.4. [Maintainer review](https://github.com/coworkerd/coworkerd/pull/199#issuecomment-7251831099)

### Owned execution grant on the current path

`ServerCore::execute()` now hands the existing `ProcessPool::open()` path an owned,
move-only `ExecutionGrant`. It carries the invocation/lease/process identities, definition
hash, serialized descriptor and SQL transport choice. The consumer checks the invocation
sequence and process generation against its control-owned operation before opening it.
The descriptor moves from the grant into the native send coroutine frame; its local
view remains valid for the lifetime of that send. Load checks
and trials continue through their existing entry point without an invocation lease.

This preparatory step keeps every socket and all mutable attachments on the control loop:
`ProcessCall`, `AdmissionSlot`, request leases, native properties and budget capabilities
are not grant fields. Descriptor encoding also remains on control. The subsequent transport
move must reserve completion/cancellation capacity when issuing a grant, bound accepting-loop
idle sessions by the descriptor budget with LRU eviction, and handle retire/cancel/drain before
open. The default CONTROL path keeps its existing per-copy session reuse without an artificial cap. No transport migration or control-loop performance improvement is claimed here.

`node-admission-finish-order` runs the production finish routine with real admission
reservations and request leases. Observers check decision-before-close, closed lease before
process completion, durable notification before credit return, and returned credits before
object activity cleanup. It covers pending/sent ordinary and durable calls, early durable
admission return, root/nested reservations, shared leases, absent process and duplicate finish;
another operation's reservation stays charged. `node-execution-grant-ownership` destroys
and changes the producer's inputs before consuming the grant, and checks operation identity
and the exact descriptor after the move.

### Incremental routing publication

The directory object-store fixture starts normally, then calls the production refresh entry point for 32 incremental catalog revisions. The control thread alternates an exact route and its hostname owner. A reader thread uses the ordinary publication reader and selects from the current and retained views while updates run. It checks each revision, the selected Worker's definition pin, and the tenant filter on a wildcard route. Ordinary Linux CI runs the routing CTests under ThreadSanitizer using the node contract target and its dependencies. [Publication review](https://github.com/coworkerd/coworkerd/pull/213#issuecomment-7261246339)

The index places the full host/path slot key with `std::hash<std::string>(key) % 4096`, in 64 pages with 64 buckets each. The fanout bounds the number of references in each copied array. Bucket occupancy is bounded only by the total number of indexed route keys. Copying a touched bucket copies every map entry in that bucket and shares the immutable route records. Apply also copies the path-prefix length counts, whose size is the number of distinct indexed lengths. The fixture measures one ordinary key distribution. Collision-heavy catalogs can copy larger buckets.

Build and run the in-tree measurement on a quiet Linux host with Clang 19 and Release build dependencies.

```bash
CXX=clang++-19 cmake -S . -B build/routing-release -G Ninja -DCMAKE_BUILD_TYPE=Release -DCOWORKERD_TEST_WORKERD=
cmake --build build/routing-release --target coworkerd-bench-routing-apply
python3 tests/cluster/main-thread-profile/measure-routing-apply.py \
  build/routing-release/coworkerd-bench-routing-apply build/routing-measurement
```

The probe alternates one effective route between two already-activated Workers. The changed tenant has 20 routes. The catalogs have 50 and 500 tenants, for 1,000 and 10,000 routes. It times `DeploymentState::apply` with `full=false` plus the normal combined-view publication, using a prebuilt hostname map. A reader retains the last view across the timing window. Manifest I/O, diffing, hostname map construction and selection are outside that window. The driver records the source and binary digest and pins nine 128-sample windows at each size to the same CPU.

The earlier #213 measurements timed apply only. The original pre-publication code was `51412a8bc5ec0a6bd65fddea58dce8e273352b2d` with an unretained view. The first head the maintainer reviewed was `0c431f2d040bbd9ea407c06b949341c8965c0661` with a retained full table copy. The preceding candidate in the final pair was the intermediate tenant-index commit `518098c8167a1334bdb906bdf0f9e678432da5aa`, paired against the retained slot-only head `44da481d3f13bcd1dfffea3bc7bf2cbd2fe3fe22`. The earlier apply-only results and the apply-plus-publication measurements cover different timed work. [Original three-way readings](https://github.com/coworkerd/coworkerd/actions/runs/46289618500/job/141430002272) · [Final paired readings](https://github.com/coworkerd/coworkerd/actions/runs/46295274301/job/141447722784)

### Dedicated ingress loops

By default, the node starts one forwarding loop per available logical CPU, up to 16. On Linux the count follows process affinity and cgroup v2 CPU quotas, rounded up. Component tests exercise one, two and four forwarding loops with a port assigned to the first listener by the kernel. Each loop owns its KJ context, public HTTP server, listener and accepted client connections until close. Linux binds a reuse-port listener per thread. The macOS fallback registers duplicates of the same listening socket. Tests set `COWORKERD_FORWARDING_HEADER_FOR_TEST=1` to enable the `X-Coworkerd-Forwarding-Loop` diagnostic header for connection-affinity assertions.

The management state reports the loops' outgoing peer sessions in `forwardingPeerConnections`.

A private socket pair per loop adapts requests back to the control-owned Gateway. The Gateway still runs route selection, admission and the existing Worker and peer relay, including #218's local HTTP path. Each side constructs and destroys its own KJ streams and Cap’n Proto capabilities. The adapter moves public HTTP framing and client I/O onto the forwarding loop. While it is in use, dispatch still depends on control progress and streaming crosses the private channel. Native placement, generation-scoped execution connections and removal of the temporary adapter are separate steps. Drain closes every forwarding listener before draining the accepted HTTP connections, with the control loop still available to complete their requests.

Combining this path with #207 requires counting forwarding-thread sockets in the shared ingress descriptor budget from accept through stream destruction. The control loop still owns the admission decision. [Descriptor interface discussion](https://github.com/coworkerd/coworkerd/issues/207#issuecomment-7263818304)

Each forwarding thread queues complete KJ diagnostics for the control thread to redact and write as single lines. If a record is too large, too old or the queue is full, the control thread reports the number omitted.

The single-loop cluster case holds a Worker's event stream at its origin while the same loop completes ordinary requests on other connections. It then starts a drain with that request already in flight, checks that a new root is refused, and releases the held response. The client receives its final event and the node records a clean drain with the ordinary process generation serving the request.

The cluster suite also runs this fixture with the default quarantine pool. The admitted response must finish and all process generations must drain before the deadline, with no calls or processes killed. [Node drain issue #237](https://github.com/coworkerd/coworkerd/issues/237)

```sh
node tests/cluster/run.mjs <kernel-directory> http-drain-default-quarantine-on
```

The cutover checklist also covers the remaining work to retire the CONTROL ingress path. [Maintainer review](https://github.com/coworkerd/coworkerd/pull/225#issuecomment-7265392203)

- Bound sockets and parsed headers awaiting control-loop work while control is stalled, using the shared ingress descriptor accounting with #207.
- Linux holds an abstract Unix socket for each ingress and peer TCP port. A second node in the same network namespace cannot reserve that port, even on a different address. For an ephemeral port, binding the first TCP socket selects the port. The node reserves it before that socket starts listening. CONTROL and forwarding use the same address parser.
- Account for requests parsed on a forwarding loop and awaiting admission at drain, alongside the existing control-owner drain policy.
- The diagnostic owner header is available only with `COWORKERD_FORWARDING_HEADER_FOR_TEST=1`.
- Hand forwarding-thread diagnostics to the control thread for redaction and single-line logging, so operators can distinguish failures when forwarding becomes the default. [Diagnostics requirement](https://github.com/coworkerd/coworkerd/pull/225#issuecomment-7267115800)
- Cover return of a WebSocket place after the client disconnects on a forwarding loop.

## Relationship to #22

Moving blocking file work away from today's loop remains necessary. Retain the file-only change, including its crash checks, order of side-file deletion, file and directory syncs and atomic replacements. Recovery workers return immutable results to the durability owner. They leave request threads available and avoid blocking that owner while it decides confirmation. The observed 24.308 and 37.767 ms candidate pauses on the busy-disk run occurred during predecessor tail collection. The 21.730 ms traced repeat implicated `fetchTails` and record decoding/encoding. It still belongs to #22's CPU slicing work or a separately reviewed handoff to a worker. [#22 file-I/O PR](https://github.com/coworkerd/coworkerd/pull/191) · [#22 measurements](https://github.com/coworkerd/coworkerd/issues/22#issuecomment-7247010993) · [Maintainer sequencing](https://github.com/coworkerd/coworkerd/issues/22#issuecomment-7247025497)

An established plain request with a valid view and a warm generation continues while the main loop is busy. A request waiting for a new view or revocation result, cold generation, shard transition, or object preparation still pays the corresponding control-queue delay. A write waiting for the durability owner also pays that owner's queue and storage delay. Shared CPU or disk pressure can affect every loop. Measure all loop gaps and per-owner queue wait during a busy-disk takeover, sampling state every five seconds. Put ordinary warm traffic, unaffected-object reads, and reads and writes for the recovering shard in the same trace with their wait reasons. Keep #22's 20 ms recovery-loop gate and replication/ownership regressions visible. Forwarding progress elsewhere cannot substitute for the remaining recovery attribution or crash evidence.

### Forwarder-owned route selection

Each forwarding loop has its own reader of the immutable routing publication.
Before it retains a selection, it reserves the request's metadata from the node's existing
`NativeExecutionByteBudget`, under `INGRESS`. This is the same shared budget used by the
control owner and native execution metadata; it is not a separate allowance per loop.
Each request charges at least 4 KiB plus its URL, host, path and header allowance, so a
control loop that stops consuming cannot accumulate an unbounded number of selections.
The ledger serializes reservations, releases and snapshots across owners. Descriptor
pressure is also checked before selection. Excess requests receive `503 OVERLOADED`,
with `dispatched: false` and `retryable: true`, without waiting for the control loop.
Both paths use the same rejection formatter, including observation and expiry timestamps.
Each loop counts its refusals atomically; the control owner folds them into the existing
`refusal|localIngress|OVERLOADED` counter every 100 ms while it can make progress, and
once more after drain. Each collection adds the count in one operation, retains one
60-second-window entry and writes one refusal log row with `count: N`. Single refusals
carry `count: 1`; log consumers sum that field rather than count rows. The window is
measured from control collection time, including after a stall. A loop never reads mutable
control state to refuse.

A node-private capability hands the request over by a single-use ticket. The ticket
names an owned selection and its version/closure pins; it is not taken from an HTTP
header. Its mailbox holds a weak reference while the sending request owns the record.
Cancellation removes the ticket and returns its memory credit when the last owner
releases it. The selected version is retained across a later routing publication.
At consumption the control owner checks that the Worker still exists and is valid and
that its tenant is still served. A snapshot grants neither of those permissions.
Management traffic still uses the control service.

The route-selection increment retained the private HTTP/body adapter. The HTTP transport
increment below now opens eligible ordinary executions on the accepting loop, while
admission, placement, Binding/peer entry and durability remain control-owned. This still
does not satisfy the final warm-traffic/control-stall or throughput gates. Those need the subsequent owner
moves, not a change to the default thread count. The historical root-count and whole-node
memory-band thresholds in this design are not reinstated: 0.6.3 resource admission remains
the authority.

The forwarding component fixtures run at one, two and four loops. They change the Worker's
active record or tenant status between selection and owner consumption, publish a new
version while retaining the old request, race the last shared metadata credit, cancel a
pending ticket, and hold the control event loop while a bounded set of requests receives
memory and descriptor refusals. They verify complete response bodies and that periodic
collection and drain count every refusal exactly once. Existing HTTP affinity, streaming, WebSocket, cancellation and drain
checks run through the same handoff.


### Step 2: ordinary HTTP transport

On a forwarding loop a selected ordinary HTTP root retains its immutable
version/closure selection while CONTROL performs live authorization, admission, code/load
checks and placement. For each local candidate CONTROL reserves a move-only execution
grant and bounded return storage. A node-private, single-use ticket delivers that grant to
the accepting loop. That loop owns the native Unix connection, RPC session, client upload,
response streaming, timers and destruction. CONTROL still decides candidate retry/commit;
an accepted execution is never replayed. The shared generation's idle native-session cap
is enforced across all loops, rather than copied into each cache.

Native submission, acceptance/refusal, HTTP headers/finish, response-end and request-release
notifications preserve operation identity, ordering and producer timestamps in reserved
records. Invocation-budget release is a separate lifetime. Neither an HTTP response nor
an early client disconnect prematurely releases retained backend work. CONTROL consumes
reports before dependent policy decisions. Transferable grants contain owned values and
synchronized records, never a `ProcessCall`, `AdmissionSlot`, borrowed KJ capability or
foreign event-loop callback.

The fixture pauses CONTROL after a real native request has been accepted and its response
has begun, but before its upload ends. With loops 1, 2 and 4 the same request finishes its
upload and complete response while the external pause marker still says paused. This proves independence of that
accepted transport; it does **not** claim that a new admission or a control-dependent call
can progress during a pause. The release executable does not enable the pause fixture.

**Compatibility paths in this PR:** HTTP upgrade/WebSocket, assets, management requests,
Binding and peer entry, durable execution/storage, load checks and non-transferable fixture
preparations retain their existing owner adapters. Upgrades are selected before live
preparation, so fallback does not repeat route/admission or an accepted attempt. The default
remains unchanged (the test override defaults to `0`); this is not completion of #95.

[Local HTTP CPU measurements](threaded-node-forwarding/http-cpu.md) include total node CPU,
CONTROL CPU, the workerd process and observed busiest worker-thread counters. At 32 clients,
loops 2 lowered CONTROL from 234 to 104 microseconds/request, while total node CPU rose from
234 to 302. At one client, total node CPU rose from 364 to 587 and throughput fell. These
are local ARM64 observations, not release thresholds or the final four-vCPU gate.

### Step 3: local Binding transport

Each receiving loop now exposes its own private Binding endpoint. The kernel selects
that endpoint using the `nodeOwner` of the session that delivered the governing event.
A retained object's later event can select a different endpoint. Work without a governing
event, including an object timer, uses CONTROL. A single configured address preserves the
previous route. The address selects transport only: CONTROL still validates the process
generation, invocation, parent, tree, pins and deadline before issuing any grant.

Local Service Binding HTTP/JS RPC, object stubs and D1 Bindings use the same owned execution
grant as ordinary HTTP ingress. CONTROL allocates the child and decides placement and
retry; the receiving loop opens the native target and owns its props, capabilities and
response. For remote Service Binding, object and D1 calls, the Binding loop opens the
CONTROL-selected candidate on its own peer session. The peer's accepting loop consumes
the CONTROL grant and carries the response on that session. An object's open first
acknowledges the shard decision, then waits for the peer to use the dispatcher before
submitting the native event. CONTROL keeps the shard, placement and admission decisions.
An addressed node that no longer holds the shard returns the existing refusal. If an
object's open reply is lost before the dispatcher is used, the node returns
`PEER_UNAVAILABLE` and can refresh the shard route once. A lost ordinary invocation
open or a transport failure after the object dispatcher is used leaves the result uncertain.

Native capability props, additional relays, socket handoff offers and preparations
without a transferable grant use the CONTROL adapter. Alarm invocations use it at both
ends because the Binding handoff does not carry the alarm's scheduled time, retry count
or facet. When a shard probe finds a restarted owner before its new epoch is published
in membership, a stale-directory refusal before send allows CONTROL to dial the probed
address and let the receiver check the epoch. The fallback makes no second native
submission. The wire caller lease carries the state and time remaining at send. Each
loop initializes its local mirror before it can wait for execution. Child completion
leaves the parent lease in force. Retained RPC capabilities hold their session until
release and revoke with that lease.

Object admission and `DurableLogPort::ObjectHold` stay on CONTROL;
`DurableLog::ObjectHold` stays on the log's loop. In the reservation turn,
CONTROL marks the hold sent before handing out the grant. The reserved terminal report
ends it with `neverSent()` only when transport positively proves no Open was submitted;
otherwise it uses `finish()`. Submission wins over a contradictory non-send fact. Neither
a late report after file open/close nor an abandoned grant can strand the next object open.
The receiving owner retains a Durable admission receipt even if its HTTP caller disappears;
CONTROL cannot finish that admission before the receipt, refusal or terminal fact arrives.

The generation's parent-channel writer remains on CONTROL. A synchronized, prepaid queue
carries SQL cancellation frames and budget returns, with full endpoint identity including
node owner. Pre-ACK cancellation stays on the native RPC connection; post-ACK cancellation
uses the parent channel. A lost reply cannot return a possibly submitted budget ticket.
When the parent returns the budget before the ACK, cancellation metadata remains until
both have settled. No KJ capability or callback crosses this queue.

Binding upgrades are discovered after native preparation. Until #438 moves the socket
registry, only a GET upgrade transfers the already prepared HTTP capability back to the
CONTROL admission/socket service. A single atomic ownership transition includes admission,
lease and object hold, with later withdrawal routed to the winning owner. It issues no
second debit or native Open. An upgrade answered without 101 retains its ordinary status,
body and completion. Public root upgrades still take the earlier CONTROL compatibility path.

Component barriers cover unused grants, an ended parent, registration held across drain,
cancellation against completion, retained SQL receipts, parent return before ACK and
process/shard loss before and after ticket take. The real two-loop Binding fixtures inspect
native receipts, rather than inferring ownership from the ingress header alone. The upgrade
fixture starts an upgrade inside an ordinary HTTP parent so the new handoff is exercised.
The kernel and product changes do not enable the forwarding-loop default or satisfy the
remaining whole-node performance gates by themselves.

### Static assets

For a bucket deployment, CONTROL resolves the hostname and path, checks the
Worker and its bindings, and admits the verified tenant package. An
`ASSETS` call identifies the caller by its loader manifest. The node also
checks the stored package pin on that same caller's live lease.

For public path routes without an outbound policy, CONTROL shares the
admitted asset readers with the accepting loops. Each resident path tenant
retains at most one hostname proof and one reader per admitted asset Worker.
An accepting loop compares the path tenant and the system tenant under the
normal route rule. A cached hostname miss keeps its original expiry and
loses authority as soon as the catalog drops it. Replacing or withdrawing
either tenant invalidates the selection. A stopped bucket admits no new
asset reads. A hit uses the selected package. The thread that owns the
[file cache](cluster-state.md#6-code-distribution) reads and verifies
the bytes, so neither a disk nor a download holds up a loop. Worker fallbacks
and requests without a current proof go through CONTROL.

For a file deployment, one package I/O owner
maintains the verified manifest cache and shares its immutable indexes across
loops. That owner also runs package/code prefetch, module reads and cache disk
I/O, so an asset wait or disk read does not hold up an accepting loop.
The owner counts queued or active asset reads and code requests separately,
so neither kind's admission count can block admission of the other during a
burst or an owner stall (including entries whose callers have gone away);
both kinds still wait on the same owner in arrival order. Asset reads carry
bytes back and are refused with `ASSET_UNAVAILABLE` at 48 pending requests.
Code requests (`ensureCode`, bounded in time by the caller's deadline, and
`source`, which has no deadline of its own) wait under their own high fuse
(65,536 pending requests) before receiving `CODE_UNAVAILABLE`.
Owner initialization must succeed before the node serves. A failed owner
ends the node just as a failed forwarding loop does. The state endpoint
exposes the package owner's object-store client counters at
`bundles.packageClient` from startup. `deployment.poll.client` reports the
CONTROL client's counters. A local ingress asset response counts toward
drain until it completes, is canceled or reaches the ingress drain deadline.
On a Worker fallback, the loop reacquires a CONTROL wait before forwarding.

### Remaining steps after the HTTP PR

The [maintainer's updated order](https://github.com/coworkerd/coworkerd/issues/95#issuecomment-7611704888)
puts Binding/peer movement before WebSocket ownership. The list below remains required;
HTTP review does not shorten it.

| Step | Work still to implement and verify |
|---|---|
| 3 — Binding and peer invocation | Complete the final acceptance of the local Binding transport above and move peer-session transport/credit ownership with peer-generation fences. Preserve nested admission, version pins, outbound-policy/tenant checks, HTTP/JS RPC/retained handles, live FIN and early reset, slot recovery, peer pause, uncertain results without replay, and exact debit/refund across reordered completion/drain/cancellation. |
| 4 — durability and WebSocket | Move object/home, storage and replication transport ownership while preserving the per-object durable protocol. Move ordinary WebSocket native/client sockets, ordered frames/close timers and completion reports together with the socket that becomes a local or peer DO handoff. Keep registry and policy authority on CONTROL; preserve admission at 101, per-message lease/log budgets, retained frames and writes, abrupt close, drain/limits, hibernation/adoption, alarms, owner retirement/restart, stale ACKs/answers, shard movement, crash order and acknowledged-write readback. |
| 5 — default and cleanup | Keep the default off until performance, race and fault gates pass. Quantify whole-node CPU and latency overhead, several-Worker saturation and worker-thread limits, descriptors/memory and idle-session bounds, peer distribution, fairness and CONTROL/disk stalls. Validate one/two/four loops with the packaged kernel and instrumented node dependencies; then choose the Linux effective-CPU default and remove temporary compatibility adapters. |

The complete warm-traffic bucket, database/write throughput and durable crash/replication
acceptance gates above remain pending. A lower CONTROL CPU share alone is not sufficient
to enable the default.
