# Durable Objects

> A Durable Object is a named instance of a class with SQLite storage. Its shard has one owner in the cluster; a call through any ingress reaches that owner. Start with the [durable-counter example](../../examples/durable-counter), or follow the [quickstart](quickstart.md).

## 1. Write a class

Export a class extending `DurableObject` from `cloudflare:workers`. Its constructor receives `ctx` and `env`. Store persistent state in `ctx.storage`; ordinary instance fields disappear when the object is evicted, its version changes or its process restarts.

```js
import { DurableObject } from "cloudflare:workers";

export class Counter extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS counter (n INTEGER)");
    ctx.storage.sql.exec("INSERT INTO counter SELECT 0 WHERE NOT EXISTS (SELECT 1 FROM counter)");
  }
  value() {
    return this.ctx.storage.sql.exec("SELECT n FROM counter").one().n;
  }
  async fetch(request) {
    if (request.method === "POST") this.ctx.storage.sql.exec("UPDATE counter SET n = n + 1");
    return Response.json({ count: this.value() });
  }
}

export default {
  fetch(request, env) {
    return env.COUNTERS.getByName("shared").fetch(request);
  },
};
```

`ctx.storage.sql` exposes workerd's SQLite API. Key-value methods such as `get`, `put`, `delete` and `list`, and storage transactions, use the same database and durability path. The object's env contains the version's variables, secrets, Durable Object bindings and D1 bindings; Service Bindings are not installed in it. Facets have separate databases but belong to the root object's storage, eviction and recovery tree; `ctx.facets.clone()` is refused.

SQLite execution in a tenant object's event draws from that event's CPU budget. The home tracks the budget
across awaits and checks it while SQLite runs. Each fetch, RPC method, alarm and delivered WebSocket
message gets its own budget. An event that uses up its CPU budget receives
`503 CPU_LIMIT_EXCEEDED` and the home resets its object tree. A subsequent event reopens the confirmed
state. SQL interruption is cooperative, so native work can run until its next progress check.
The platform's [D1 and HTTP SQL queries](databases.md#sql-deadlines) have their own wall deadline.

Each SQLite connection has a 32 MiB heap budget for
`ctx.storage.sql`. The budget covers SQLite's live allocations, including prepared statements, page caches and
query working memory. Each facet uses its own connection. The durable process reserves the heap
in 64 KiB steps alongside its other memory use. The connection retains one step across small
drops while busy. After one second of inactivity, the home releases reclaimable page cache and
excess reserved credit, including while an ordinary WebSocket stays open. Opening and internal
maintenance are accounted for. Confirmed close returns the connection's remaining reservation.

A statement that exceeds the connection heap limit throws `SQL_MEMORY_LIMIT_EXCEEDED`. A shared
reservation refusal throws `OVERLOADED` with `dispatched: false` and `retryable: true` for
the failed SQL operation. The active transaction rolls back. A refused explicit transaction
cannot commit, even if the callback catches the error. If rollback affects earlier writes or a
pending alarm change, responses waiting for storage confirmation fail with HTTP 503 and the
object resets. The next call opens the last confirmed storage. If the statement opened its own
implicit transaction or the rollback stays within an isolated explicit transaction, the same
object can serve further statements. When shared headroom returns, retry the transaction.
Side effects elsewhere in the handler may have run.

Isolate copies and SQLite reservations share seven eighths of the configured
`processPool.threadedMemoryBytes`. By default, the node derives that setting from its memory
budget and process count. At 128 KiB per idle connection, 4,096 root objects reserve 512 MiB for SQLite. Isolate memory, additional connections and larger
live heaps also draw from this budget. Current default placement holds up to 256 ordinary
object trees per process.

After a declared secret or binding changes, or the Worker's CPU or memory limit, the object's next request selects the updated definition. This uses the same bounded drain as a code update. Other objects reopen on their own next requests. Stateless Workers keep their loaded values until their isolates are evicted.

## 2. Declare the namespace

Add to the Worker project's Wrangler configuration:

```jsonc
{
  "durable_objects": {
    "bindings": [{ "name": "COUNTERS", "class_name": "Counter" }]
  },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["Counter"] }]
}
```

`cowctl deploy` builds the project and the migrations declare the class. Each class gets a random namespace id recorded in the tenant manifest. `new_classes` also declares a SQLite class; `renamed_classes` preserves its namespace id, `deleted_classes` marks it deleting, and migration tags are applied in order. A binding may name only a class of this Worker (`script_name`, if given, must name itself); `transferred_classes` is refused. An active object request uses the Worker's currently active version, so redeployment changes the class code on the same namespace and data. Keep schema changes compatible with that data.

A running request keeps its code version during the drain. The first new-definition request refused with `503 DO_VERSION_DRAINING` starts the `durableObjects.versionDrainTimeoutMs` clock, which defaults to 30 seconds. At the deadline, the home resets the old tree and ends any sessions still holding it, including retained RPC capabilities. The new definition opens on the same confirmed storage. The node can replace the whole durable process if the home fails to acknowledge the close within `durableObjects.confirmTimeoutMs` after the deadline.

A call still waiting for response headers can receive `503 DO_CODE_UPDATED` with an uncertain result. Its writes may already have committed, and the platform never replays that call. A response body already streaming ends early. A class rename preserves object IDs and the existing databases. After the node applies a class deletion, it refuses old-generation opens for that namespace.

```bash
cowctl do list
cowctl do inspect Counter
```

The first lists this Worker's namespaces; the second reports its shard owners and approximate object and byte totals. Deleting a namespace through `/v1` or a migration makes it unreachable; retained deleting namespaces still count against the namespace quota. 0.5 does not reclaim their stored history or allow their names to be reused.

## 3. IDs, fetch and methods

```js
const id = env.COUNTERS.idFromName("shared");
const stub = env.COUNTERS.get(id);
const response = await stub.fetch("https://counter/", { method: "POST" });
const count = await stub.value();
const again = env.COUNTERS.get(env.COUNTERS.idFromString(id.toString()));
```

`getByName(name)` is shorthand for `get(idFromName(name))`. Named IDs are SHA-256 of the namespace's 32 bytes, the text `name`, and the supplied name. `newUniqueId()` uses 32 random bytes. IDs stringify as 64 lowercase hexadecimal digits; `idFromString` checks that shape, without proving an ID came from this namespace. `get` rejects an ID object made by another namespace; the namespace always separates the underlying storage. `locationHint` and the options passed to `get` / `getByName` are ignored. `jurisdiction()` and `newUniqueId({jurisdiction})` are refused.

A stub exposes `fetch` and the class's public methods. workerd serializes RPC arguments and results in the isolates; the node validates the trusted envelope and proxies the capability, also across nodes. Returned capabilities last only for the tree's lease. See [compatibility](https://github.com/coworkerd/coworkerd/blob/main/docs/compatibility.md), section 7, for RPC types, the 32 MiB serialized limit and exception shapes.

A Worker calling an object spends one subrequest. An object's Binding calls charge the event running them while it has an active allowance. When a newer request takes over background Binding work, its balance pays for that work. The callee starts with its own invocation allowance and inherits a live HTTP or alarm lease when one is available. A timer between events can start a bounded call tree of its own. A chain longer than eight object-to-object hops is refused with `508 DO_HOP_LIMIT`. These calls follow ownership, independently of `placement.subcalls`, which controls stateless Service Binding placement.

Outgoing `fetch()` uses the event governing its async context, without choosing a newer request. Once that event has been answered, the object owns the operation; a different client's disconnect cannot end it. A live governing event still pays the fetch debit and can refuse it when its budget is exhausted. With no live governing event, an attached outbound policy gets a fresh source root with one debit, while direct egress has no invocation debit. See [outbound ownership and accounting](../egress-and-auth.md#10-proposed-tenant-outbound-workers).

## 4. WebSockets and hibernation

Accept a connection through the object's context to let it hibernate:

```js
async fetch(request) {
  const pair = new WebSocketPair();
  this.ctx.acceptWebSocket(pair[1], ["room"]);
  return new Response(null, { status: 101, webSocket: pair[0] });
}
webSocketMessage(ws, message) { ws.send(message); }
webSocketClose(ws, code, reason, wasClean) { ws.close(code, reason); }
webSocketError(ws, error) { console.error(String(error)); }
```

Use `ctx.getWebSockets(tag?)`, `ctx.getTags(ws)` and `ctx.setWebSocketAutoResponse()` to manage accepted connections. An idle object's eviction leaves hibernatable connections open; the next delivered message constructs the object again with those connections and the same storage. Reconstruct in-memory state from storage in the constructor. Calling `ws.accept()` instead uses the ordinary WebSocket API and does not opt into this hibernation path.

Inbound upgrades use the [WebSocket ceiling shared by all tenants on the ingress node](install.md#inbound-websocket-capacity). Compression is disabled. CPU is charged as message handlers execute.

Text and binary messages may contain up to **32 MiB (33,554,432 bytes)**. Delivery needs headroom in
both the node and the home process. The [home mailbox](#threaded-object-admission) counts the event's
descriptor and queue metadata, not its message payload. If the home cannot reserve the resources
needed for delivery, the socket closes with `1013` and reason `Durable Object socket wake refused`.
The per-message maximum does not reserve that capacity for every connection.

The home receives a payload of `P` bytes only if its available auxiliary memory can reserve
`2 * P + 16 KiB`. The total auxiliary allowance is one eighth of
`processPool.threadedMemoryBytes`, shared with admission metadata and other native transfers.
For a 32 MiB payload alone, that setting must therefore be at least **512 MiB plus 128 KiB**,
with additional headroom for the other users of the allowance. By default it is 80% of the node's
memory budget divided by the ordinary, quarantine and Durable process counts plus one. With
the default counts (one ordinary, two quarantine and one Durable), this requires about **3.2 GiB
of node memory**. A 1 GiB node has room for a message of about **10 MiB**, and a 2 GiB node about
**20 MiB**, before subtracting other uses of the allowance. These are capacity estimates, not
delivery guarantees under memory pressure.

An eligible tree retires after about ten seconds from its last event or the end of its last blocker. An otherwise idle tree with a standard `ws.accept()` connection has a deadline between 70 and 140 seconds. An I/O or wait-until operation can protect the tree for up to 15 minutes from that operation's start. The home checks for queued and live requests before retiring a tree and closes its idle standard sockets on retirement.

When a threaded tree retires, the node parks the upgraded hibernatable WebSockets accepted by its root and facets. The home transfers them before canceling expired work or closing ordinary sockets. While parking is in progress, changes to hibernatable sockets such as `send()`, `close()`, `serializeAttachment()` and `ctx.setWebSocketAutoResponse()` throw `InvalidStateError`. The node answers WebSocket pings and matching auto-responses while the tree sleeps. An application message or a close requiring a handler opens the tree on its current shard owner and reaches the root or facet that accepted the socket. Each actor gets its sockets, tags, serialized attachments and automatic response configuration before its constructor runs.

On the owning node, the authenticated `GET /__coworkerd/state?managedSocket=<id>` reports the managed relay, its peer and whether the socket is parked. Use the durable execution relay's invocation ID from the `[websocket]` upgrade log. After the registry releases the socket, the lookup returns 404.

For deliveries to threaded homes, the shard owner's node shares a 128 MiB budget across tenants, configured by
`durableObjects.socketFrameBytesPerNode`. A text or binary message reserves twice its payload size in bytes
from receipt by the managed relay until the home acknowledges the internal upload, covering the received
message and room for its copy in the internal byte stream. A canceled upload returns the reservation too.
If the reservation would exceed the budget, the node discards the message
and closes the socket with `1013` and reason `Durable Object socket frame capacity`. The node attempts to
deliver a close event to the object during the close grace period. A close reason longer than 123 bytes
instead gets a protocol-error close with `1002`. The object's close handler can call `ws.close()` for
either node-initiated close while the transport is still settling. Empty messages, close and error events,
and automatic replies do not draw from the budget. The budget covers the handoff to the home. Network and
relay buffering before the managed relay receives the message, protocol overhead, and memory in workerd
are outside this accounting. Node state reports the limit, current reservations and cumulative refusals
under `webSockets.homeFrames`.

The home process reserves its auxiliary memory before reading the message body, independently of
the node's frame budget. A message that fits the node budget can still exceed the available home
capacity described above. The
[maximum-message tests](../../tests/cluster/README.md#maximum-websocket-messages) state their
node capacity explicitly.

Parking and adoption calls each have a five-second response bound. After a lost reply the home gives the node another five seconds to confirm the transfer. A pending write can defer parking for five seconds from the first refusal it causes. If the write still blocks parking, the node closes that connection.

On a threaded Durable Object, return the peer of a `ctx.acceptWebSocket()` socket in an HTTP 101 response. A parent can forward the response from its facet. Calling `accept()` on the peer throws `NotSupportedError`, including when the parent receives it from a facet fetch. If the request ends before the parent forwards the response, the unupgraded socket closes and leaves the facet's socket list.

A facet with a retained socket opens with the class, ID and props from its last start. The callback passed to `ctx.facets.get()` is skipped for that start. The upgrade throws `NotSupportedError` if the facet's options or an ancestor's options contain a capability that cannot be recreated from a binding in the same Worker definition. The serialized options can use up to 64 KiB per facet and 1 MiB across the tree, counting each ancestor once. Exceeding either limit also throws `NotSupportedError` at upgrade.

Deleting or aborting a facet closes the connections it and its descendants accepted. Parked connections belong to their node and shard epoch. A forced root reset closes its attached managed sockets with `1011` and the reset reason. Node drain, definition changes and loss of shard ownership close affected connections with `1001` when the transport is still reachable. The client must reconnect after a node exit.

## 5. Alarms

```js
async schedule() { await this.ctx.storage.setAlarm(Date.now() + 1000); }
async alarm({ retryCount, isRetry }) {
  // Make the work safe to repeat after a failure.
  console.log("alarm", retryCount, isRetry);
}
```

`setAlarm`, `getAlarm` and `deleteAlarm` store the time in the object's database, replicated and recovered with it. The shard owner schedules due alarms and invokes `alarm(alarmInfo)` as an event. A successful handler's unchanged alarm is deleted; setting another time preserves that new alarm. A throwing handler is retried with backoff; a class without a handler has its alarm removed.

Each object runs one alarm handler at a time. A failed handler gets up to six retries on the firing owner, with delays of about 2, 4, 8, 16, 32 and 64 seconds. A Worker whose code cannot be loaded (`LOAD_FAILED` with category `evaluation` or `limit`) counts as a failed handler: if it still cannot be loaded at the final retry, the alarm is cleared, and the clearing is tried about every 64 seconds until the Worker loads. `package-unavailable`, capacity and recovery deferrals leave the retry count unchanged. When the handler opts out of retries or reaches the final failed retry, the owner clears that schedule through the same confirmation path as other storage writes. A new owner starts its own retry count, so handlers must tolerate repeated delivery across takeover. Threaded alarms share ordinary request admission without a reserved share per tenant. Many slow alarms from one tenant can occupy the node. Recovery preparation remains bounded.

After an owner node stops, the surviving nodes with durable processes find its shards that have pending alarms, and each such shard's next owner takes it without waiting for a request: at each membership change and every `durableObjects.alarmDiscoveryIntervalMs` (60 s), at most `durableObjects.alarmTakeoverConcurrency` (4) takeovers at a time on a node. An object is opened only when its alarm is due. A shard without pending alarms gets its new owner when a request reaches it. This needs the node storage permissions on `alarm-wake/by-owner/` (see the [installation guide](install.md)); without them alarms fire after the shard's next request.

Tenants take turns, and eligible alarms within a tenant run in due-time order. An unavailable durable process or a full node closes that destination's gate. One alarm probes it every 200 ms, and a cancelled probe releases the gate for another probe.


A cold alarm queues its rebuild and releases its firing slot. Completion wakes the schedule, and a failed rebuild retains the one-second platform retry delay. Cold dispatches admit at most 256 alarms preparing or waiting for rebuild. A hot dispatch can also discover that its object needs to be rebuilt. Additional cold alarms wait for preparation capacity in the scheduler. This queue rotates between tenants independently of the hot ready queue and follows due-time order within a tenant. With rebuild width `B >= 3`, background alarms have a target of two rebuild slots and foreground requests have a target of `B - 2`. Either class borrows idle capacity. At `B = 1` and `B = 2`, the two queues alternate. A user request joining an object still queued for background rebuild promotes it to the foreground queue.

Unknown namespace metadata and temporarily inactive namespaces retain their alarms. Local catalog rechecks start after 500 ms and back off to 60 seconds, with at most eight such namespaces checked per 500 ms batch. Once a namespace is enabled, its retained alarms resume in batches of 64 on successive scheduler turns, without waiting for that recheck timer or the remaining unknown namespaces. Catalog visibility and the bounded queue drain determine the enable-to-fire delay. Only a known deletion removes the schedule. Discovery resumes its saved LIST position when candidate capacity becomes available; an expired storage continuation token is retried from the directory's beginning on a later patrol. A node also checks markers left under its own live generation, at most 16 checks per minute. Retained markers use increasing retry intervals; one failed check does not interrupt publication or missing-marker repair.

Loss of a machine has an additional per-object recovery cost: each cold object's first rebuild waits up to membership TTL plus liveness grace, and holds a rebuild slot while waiting. With the defaults this is 25 seconds and four slots per surviving node. A capacity estimate for `S` cold objects and `N` survivors is `ceil(S / (N * 4)) * 25 seconds`, plus detection, discovery, storage and handler work. For two survivors, the recovery portion alone is about 325 seconds for 100 objects and 3,125 seconds for 1,000. These are capacity estimates, not measured end-to-end latency or delivery guarantees.

With `rebuildConcurrency` set to 1 and many objects left by a dead node, a user's first request can wait through the default 30-second `recoverTimeoutMs` and receive `503 DO_RECOVERING`; retry it. Promotion to the foreground queue still leaves that request behind earlier foreground requests, and the two classes alternate use of the single slot.

Measured recovery of 24 small objects whose alarms were already due, with two survivors, four rebuild slots per node, the default 15-second TTL and 10-second grace, and concurrent user traffic:

| Discovery path | Kill-to-fire median | Kill-to-fire p99 | Earlier design example |
| --- | ---: | ---: | ---: |
| Membership change | 75.19 s | 100.53 s | about 43 s |
| Next 60-second patrol | 104.90 s | 130.28 s | about 98 s |

Each node had a 1 CPU cgroup quota and 1,536 MiB memory, with one durable process. Eight clients each made ten hot-object requests per second, and two more continuously read other objects. Every measured alarm fired once and user requests had no failures. The member path took about 24.30 seconds to detect the loss; the patrol path added about 31.10 seconds between detection and its first metadata read. A rebuild occupied a slot for about 25.2 seconds, and the median object waited another 25.4 seconds in the rebuild queue. This per-object wait explains the additional time over the earlier examples. The measured drain rate was about 0.318 objects/second, close to the capacity estimate of `8 / 25 = 0.32`. Adding measured discovery overhead to the formula estimates about 350 / 379 seconds for 100 objects and 3,150 / 3,179 seconds for 1,000, for the member / patrol paths respectively. Those larger counts are projections.

Object-store hints identify which objects the next shard owner should wake, but the database decides whether an alarm is due. A stale hint can cause a harmless wake; a missing hint delays discovery until the object is opened again. Treat delivery as retryable, with no exactly-once side-effect guarantee.

An acknowledged alarm whose hint or owner marker has not published before its node stops can miss background discovery. Alarms set before the hint/marker implementation join background discovery when their shard is next opened. A large backlog, cold rebuilds, unavailable storage, or insufficient resources can delay firing further. Database fencing does not make external side effects exactly once; handlers must make those effects safe to retry.

## 6. Limits and quotas

| Limit | Default and scope |
| --- | --- |
| CPU | 30,000 ms per fetch, RPC method, alarm or delivered WebSocket message; Worker / tenant limits can override it |
| Memory | 128 MiB per version isolate copy by default, with a shared process budget. Objects and classes on a copy share its budget |
| Resident objects | 4,096 resident object trees per durable process by default. `durableObjects.residentObjects: 0` removes the configured process-wide count limit |
| Object bytes | 10 GiB (10,737,418,240 bytes), configurable with `durableObjects.objectBytes`; root and facet database sizes are measured at checkpoints / open / close, not exact pending transaction sizes |
| Tenant namespaces | 16 by default (`durableObjectNamespaces`), counting DO class namespaces, D1 databases and deleting namespaces |
| Tenant bytes | 10 GiB by default (`durableObjectBytes`), using lagging per-node summaries; deleting namespaces / databases stop counting |
| Logs | 256 KiB per event before truncation; the tenant's line rate, line size and buffer limits also apply |

A threaded durable process starts home threads as placements need them. Each home owns
one version isolate copy, which can hold up to 1,024 object trees. Available process memory,
native threads and file descriptors bound how many homes the process can run. Each home
reserves one thread, five file descriptors and 256 KiB for its native loop. The node includes
the homes that can fit in its host task-limit check. The isolate's heap, SQLite and other
allocations also count toward process memory. Each root reserves four descriptors and
16 KiB for routing. The safety ceiling `durableObjects.maxHomes` defaults to one home per MiB
of the process budget, from 512 to 16,384. The node reports any lower ceiling set by the host
task limit. The home returns its thread and reservations once its copy, calls and WAL
registrations have settled.

Placement first looks for a compatible copy. An eligible idle tree can give up its place
when a compatible copy or the process's resident-object budget is full. When an incoming
definition needs a home and the process cannot start one, it reuses the least recently used
home whose trees are all idle. This can retire several trees from another tenant at once.
Each retired tree reloads from confirmed SQLite storage on its next call. A working set
larger than the available resources can cause repeated retirement and reopening. A memory
reset of a copy also discards every in-memory tree in that copy.

A burst of first calls to many of a Worker's objects can queue while each home opens SQLite
connections for its isolate copy one at a time. A Worker's completed Durable Object fetch
returns its process and node admission credits once the node relays the complete response.
The home and node share a session across calls. Each call uses admission memory for its
own event and transport state until that state is released. New homes and objects also
need memory and descriptors. A capacity refusal can identify home capacity, descriptors,
or memory at the node, process or copy as applicable. If the home ceiling blocks a new
object or database placement, an otherwise reclaimable object home can be treated as
settling for up to one second after its response. Retrying placement uses the retirement
deadline. Pace large sets of first calls. If a refusal is marked
`dispatched: false` and `retryable: true`, back off before retrying the call. A client
timeout on its own leaves the outcome uncertain.

Retirement follows the existing facet and WebSocket hibernation rules. Queued calls, active
events, tracked pending work, unconfirmed writes and unfinished handoffs keep their tree in place. When no
eligible tree or home can make room, the call receives `OVERLOADED` with `dispatched: false` and
`retryable: true`. If the node's five-second retirement retry window runs out, it returns
the same capacity refusal. Per-copy placement, memory and descriptor limits also apply.
An ordinary class exception leaves the instance available; fetch returns `500 EXECUTION_FAILED` with its message. CPU or memory termination resets the affected object tree, which is reconstructed on its next event. A durable slot does not move a suspect tenant into quarantine.

A write past the object or tenant cap is refused at confirmation with `413 DO_OBJECT_TOO_LARGE` or `422 QUOTA_EXCEEDED`; reads and transactions that do not grow the database remain possible, including deleting rows. The size estimate can lag. A refusal immediately marks the object for repair; later requests wait for one consistent recovered history. The SQL statement may already have executed locally. A failed response alone does not prove rollback: records without a persistent exclusion remain possible writes. See [error codes](errors.md).

### Threaded object admission

Each object's mailbox has a **2 MiB (2,097,152 bytes)** budget on the shared session.
The root and its facets share the applicable bounds. Each queued event keeps its
request deadline. The home frees an entry when it begins delivery,
or when the queued event expires or is canceled. Events already delivered, including events suspended
at an `await`, are outside the waiting count.

The byte bound covers encoded invocation descriptors, the stored event and its index entry.
HTTP and node-delivered WebSocket bodies stream separately; WebSocket payloads use the
frame and native transport budgets described above. A large descriptor can fill the byte
allowance with fewer events. The child can also refuse while the mailbox
has room if it cannot reserve memory or descriptors from the shared budget, it cannot place a cold
tree, or the assigned home is resetting. Node admission limits can refuse a call before it reaches
the child.

The cluster suite exercises these mailbox limits
with separate bursts of 128 concurrent single-row reads through public HTTP SQL and a Worker D1
binding to one threaded database. The Worker runs on a peer of the database owner. Worker roots
and local binding calls share the node's root admission threshold when they run on the same node.
The hosted Linux x86-64 and ARM64 clusters each served all 128 reads on both routes at the
compiled defaults.
[Cluster test](https://github.com/coworkerd/coworkerd/blob/main/tests/cluster/README.md#threaded-sql-default-mailbox) ·
[Measurement environment](https://github.com/coworkerd/coworkerd/blob/main/docs/threaded-durable-processes.md#per-object-admission-mailbox).

### Recovery after an unconfirmed storage close

If SQLite cannot confirm that a connection closed, the threaded child fences that storage identity
for the rest of its process generation. It reports the count in `lifecycle.durableAdmission.unconfirmedCloseIdentities`.
The node queues a rotation for that generation. When rotation starts, it stops admitting new calls to
every object served by that process, across all tenants. Calls refused for the unconfirmed close or
while that generation is draining receive `503 DO_UNAVAILABLE` with `dispatched: false` and
`retryable: true`. Calls already admitted can finish and confirm their writes. New calls can succeed
once the successor is ready.
The node starts a successor only after reaping the old process. The next open uses the normal storage
recovery path, including WAL repair when needed, to recover confirmed data.

The child publishes lifecycle status about once a second, and the node checks for new publications
every 100 ms. Rotation can wait behind another rotation on the node.
`rotation.drainTimeoutMs` (30,000 ms by default) bounds draining. If a connection never sends
`CLOSED`, the node waits for that timeout, then kills and reaps the old child. After a successful drain,
`rotation.termGraceMs` (5,000 ms by default) gives the child time to exit after `SIGTERM` before `SIGKILL`.
Reaping, successor startup, and any storage rebuild add to the time before the object answers.
`durableObjects.confirmTimeoutMs` sets the deadline for pending write confirmations during drain.
`durableObjects.recoverTimeoutMs` limits how long a request waits for a storage rebuild.
The management endpoint `/__coworkerd/rotation` records the `unconfirmed-close` reason and the queue,
drain, exit, and readiness timing.

The [cluster fixture](https://github.com/coworkerd/coworkerd/blob/main/tests/cluster/README.md#threaded-unconfirmed-close-recovery) reports the time
from injecting a lifecycle report to reading the confirmed value. It uses a three-node cluster and releases
two held peer acknowledgements during drain. Its controlled report permits a normal storage close and
measures graceful rotation with `drainTimeoutMs` set to 3,000 ms and `termGraceMs` set to 1,000 ms.
One Linux ARM64 Docker run took 0.87 s from the report to readback, including the fixture's
acknowledgement hold and 25 ms polling interval.

## 7. When ownership changes

A class namespace has 1024 shards; the first eight ID bytes, interpreted big-endian, modulo the shard count select the shard. A live owner keeps it; it is not moved merely to balance load. Any eligible node may acquire the next immutable ownership epoch after release or confirmed expiry. A node with `durableObjects.processes: 0` forwards calls but owns no shards. A store without atomic create-if-absent serves no objects.

Before a write's response is released, reachable peers acknowledge its committed frames in memory; with an empty selected peer list the owner calls a local disk flush. If selected peers exist but all are unreachable, confirmation waits and can time out instead. A failed local flush is logged and returns `STORAGE_UNAVAILABLE`; it does not confirm the write. Confirmed frames enter uploaded segments and per-object manifests, with snapshots to bound replay. The new owner restores the snapshot, replays segments and asks surviving peers for the remaining tail. The request waits, with a default 30 s recovery timeout (`503 DO_RECOVERING`). The class is constructed again; volatile fields and connections on failed processes are gone.

An owner confirms a write only while its own membership lease holds, judged just before the answer by the node's own clock, so an owner whose process was stopped or whose event loop was stalled past its lease does not confirm on resuming -- even when a peer's acknowledgement is already there -- although another node may meanwhile have taken the shard over: that write returns `503 STORAGE_UNAVAILABLE` (retry it) and the node gives up its shards at once. While the store shows a previous owner's heartbeat still live -- or that heartbeat cannot be read, carries no time, or names another node or epoch -- a takeover does not cut its history short: the object stays in `503 DO_RECOVERING` until that owner answers or its heartbeat is seen old enough, with no upper bound. Both rely on every node using the same membership TTL, interval and grace ([installation guide](install.md)). An owner whose clock stood still -- its virtual machine was frozen -- is stopped by its peers instead: once the new owner has asked them for the tail, they refuse that owner's later writes, which fail with `503 STORAGE_UNAVAILABLE`; the owner then gives the shard up, and requests go to the new owner. This holds only for the peers the new owner asked, when every node runs a version that keeps that floor, and a peer forgets it when it restarts ([cluster state](https://github.com/coworkerd/coworkerd/blob/main/docs/cluster-state.md), section 12). A write that a peer refused because its buffer was full is no longer counted as replicated: it is sent again for a while and otherwise fails the same way.

Simultaneous loss of the owner and all confirming peers can lose the tail not yet uploaded. The normal segment interval is 30 s, but an upload outage can make that tail longer. Every daemon restart discards local database, WAL, SHM, facet-index and staging files; each object is rebuilt from stored history and surviving logs at its first request. While the object store is unreachable, objects of a restarted node answer `503`. A durable-process failure invalidates the objects it still had open. Raw log prefixes and durable exclusions are retained across power loss; losing the only disk before upload still loses its tail.

A failed confirmation returns `STORAGE_UNAVAILABLE`. The node synchronizes its repair/exclusion before replacing files, publishing exclusions or writing on a repaired image. Peers receive drops, including on reopened sessions; manifests carry the exclusions before the repaired object becomes LOCAL. Another node can still adopt an uncertain write before it receives that exclusion, but later history must remain consistent with that choice. A log append, short-write or flush failure freezes that epoch's append/confirmation: every later DO write
on this node is refused, even after disk space is freed. Restart the node daemon to begin a new node epoch
before retrying writes. A sidecar failure similarly freezes DO service until restart. If an open marker cannot be written, even a first read is unavailable. [Cluster state](https://github.com/coworkerd/coworkerd/blob/main/docs/cluster-state.md), sections 11–12, explains the fences and recovery gates. Use application operation IDs or inspect state before retrying uncertain increments.

The [installation guide](install.md#recovery-limits) lists the remaining WAL, recovery and resource limitations
for Durable Objects and D1. Use new data directories, a new bucket and new configuration when moving from 0.5.

## 8. Checked differences from Cloudflare

Coworkerd runs the Worker's own SQLite classes, with different ID derivation, no jurisdiction or cross-Worker classes, and no facet clone. `locationHint` is ignored. Class env has no Service Bindings. An invocation limit can reset its object tree. Fetch exceptions return the platform's HTTP error shape; method exceptions use workerd's RPC exception transport. DO-to-DO calls start independent trees bounded by eight hops. Durability, takeover and alarm discovery have the limits above, including the loss of an unuploaded tail when no surviving copy remains (section 7). The [compatibility table](https://github.com/coworkerd/coworkerd/blob/main/docs/compatibility.md), section 7, records the verified differences; [databases](databases.md) describes D1's supported subset.

Only root objects can set alarms; calling `setAlarm()` in a child facet throws `Facets currently cannot set alarms.`
