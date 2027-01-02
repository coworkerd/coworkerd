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

Isolate copies and SQLite reservations share the service limit in automatic mode.
With an explicit `processPool.threadedMemoryBytes` they share seven eighths of that process limit.
At 128 KiB per idle connection, 4,096 root objects reserve 512 MiB for SQLite. Isolate memory, additional connections and larger
live heaps also draw from this budget. Current default placement holds up to 256 ordinary
object trees per process.

After a declared secret or binding changes, or the Worker's CPU or memory limit, the object's next request selects the updated definition. This uses the same bounded drain as a code update. Other objects reopen on their own next requests. Stateless Workers keep their loaded values until their isolates are evicted.

### Storing exception details

For `ctx.storage.put()` and `ws.serializeAttachment()`, copy the fields you need into a plain
record, for example `{ name: String(err.name), message: String(err.message) }`. For a quota error,
copy the numeric `quota` and `requested` fields if present. This also lets older kernels read the
record after a rollback.

On kernels using V8's `DOMException`, writing an exception whose `stack` refers back to it can
replace a readable value with one that fails to load. The reference can be direct or nested.
With enhanced error serialization, a custom property such as `err.context = { exception: err }`
can have the same effect. The write succeeds, but `ws.deserializeAttachment()` or a storage
`get()` or `list()` that includes the value can then throw. Restarting the nodes does not repair
the value. If you know the storage key, overwrite it from a known good copy.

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

The first lists this Worker's namespaces. The second reports shard owners and approximate object and byte totals.
Deletion makes a namespace unreachable. Its name and quota slot become available after cleanup removes its entry.
Recreating the class gives it a fresh namespace.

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

Outgoing `fetch()` uses the event governing its async context, without choosing a newer request. Once that event has been answered, the object owns the operation; a different client's disconnect cannot end it. A live governing event still pays the fetch debit and can refuse it when its budget is exhausted. With no live governing event, an attached outbound policy gets a fresh source root with one debit, while direct egress has no invocation debit. See [outbound ownership and accounting](../egress-and-auth.md#10-tenant-outbound-workers).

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
`2 * P + 16 KiB`. Auxiliary memory is shared with admission metadata and other native
transfers. In automatic mode, the service limit and current pressure apply.
With an explicit `processPool.threadedMemoryBytes`, the auxiliary allowance is one eighth
of that limit. A 32 MiB payload alone then requires a process limit of at least
512 MiB plus 128 KiB. These are capacity estimates rather than delivery guarantees under memory pressure.

An eligible tree retires after about ten seconds from its last event or the end of its last blocker. An otherwise idle tree with a standard `ws.accept()` connection has a deadline between 70 and 140 seconds. An I/O or wait-until operation can protect the tree for up to 15 minutes from that operation's start. The home checks for queued and live requests before retiring a tree and closes its idle standard sockets on retirement.

When a threaded tree retires, the node parks the upgraded hibernatable WebSockets accepted by its root and facets. The home transfers them before canceling expired work or closing ordinary sockets. While parking is in progress, changes to hibernatable sockets such as `send()`, `close()`, `serializeAttachment()` and `ctx.setWebSocketAutoResponse()` throw `InvalidStateError`. The node answers WebSocket pings and matching auto-responses while the tree sleeps. An application message or a close requiring a handler opens the tree on its current shard owner and reaches the root or facet that accepted the socket. Each actor gets its sockets, tags, serialized attachments and automatic response configuration before its constructor runs.

When the same owner continues a shard with different replication partners, a live object can keep its attached facets and WebSockets. Before a returning partner reaches its stability deadline, the node can pause new events for up to 250 ms to let requests finish. The node verifies the SQLite opens before serving new events on the next term. If a write remains unconfirmed and the tree must reopen, active sockets can close. Ordinary WebSocket messages and replies wait for the verified local term. A message can resume the tree even if no HTTP request arrives. An open WebSocket by itself does not block this change. A parked socket stays parked until an event wakes it. If the owner loses the shard, clients must reconnect.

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

Each object runs one alarm handler at a time. On failure the owner retries after about 2, 4, 8, 16, 32 and 64 seconds.
If the sixth retry fails, the owner keeps the alarm. The next delays are about 128, 256, 512 and 1,024 seconds.
Retries then continue about every 17 minutes. The scheduler adds jitter to spread the load across objects.
The handler sees `alarmInfo.retryCount` stay at 6 on subsequent retries. The owner keeps counting failures.

A thrown exception, an uncaught refusal from a facet or D1, a failed write confirmation and a Worker load failure
(`LOAD_FAILED` with category `evaluation` or `limit`) can all lead to this backoff. A missing package, admission
deferral or pending rebuild leaves the count unchanged. A successful handler, a new scheduled time or a new owner
starts the count over. If a handler fails before setting its next alarm, repeated failures accumulate against
the same time. If the owner has already received a new time from the handler, a late failure of the old
attempt cannot extend the delay for that new time. A handler that explicitly opts out of retries still
requests a confirmed conditional clear.

Check `durableLog.alarms.extendedRetry` in node state for the number of alarms past six failed retries.
These alarms are omitted from the `next` list. Each further failure logs `alarm-extended-retry` with the full object ID, attempt count (`tries`), next delay
(`afterMs`) and any reason. Deploy a repaired handler or call `ctx.storage.deleteAlarm()` from a request to
the object to stop repeated failures. After a repair the next retry may still be about 17 minutes away.
To run sooner, set a different time from a request, for example `await ctx.storage.setAlarm(Date.now())`.

Threaded alarms share ordinary request admission without a reserved share per tenant. Many slow alarms from one tenant can occupy the node. Recovery preparation remains bounded.

The alarm time lives in the root database, number 0. A facet cannot set an alarm. Before opening
each term the owner publishes a locator for the shard, even if no alarm exists yet. After loss
or release the successor follows these locators without waiting for client traffic. This also
lets idle shards with no alarms change hands.

An alarm can be confirmed before its hint reaches the bucket. Uploaders publish a hint before
publishing the corresponding data. During takeover, the successor also records an immediate
wake for each root named in the partners' answers before opening its term. A second takeover
can find that work even if the first successor stopped before firing. A wake prompts the owner
to check ownership and the time in SQLite. An old hint can cause an extra open, but cannot by
itself make a cancelled alarm fire. Keep external effects idempotent across retries.

Tenants take turns, and eligible alarms within a tenant run in due-time order. An unavailable durable process or a full node closes that destination's gate. One alarm probes it every 200 ms, and a cancelled probe releases the gate for another probe.


A cold alarm queues its rebuild and releases its firing slot. Completion wakes the schedule, and a failed rebuild retains the one-second platform retry delay. Cold dispatches admit at most 256 alarms preparing or waiting for rebuild. A hot dispatch can also discover that its object needs to be rebuilt. Additional cold alarms wait for preparation capacity in the scheduler. This queue rotates between tenants independently of the hot ready queue and follows due-time order within a tenant. With rebuild width `B >= 3`, background alarms have a target of two rebuild slots and foreground requests have a target of `B - 2`. Either class borrows idle capacity. At `B = 1` and `B = 2`, the two queues alternate. A user request joining an object still queued for background rebuild promotes it to the foreground queue.

Unknown namespace metadata and temporarily inactive namespaces retain their alarms. Local catalog rechecks start after 500 ms and back off to 60 seconds, with at most eight such namespaces checked per 500 ms batch. Once a namespace is enabled, its retained alarms resume in batches of 64 on successive scheduler turns, without waiting for that recheck timer or the remaining unknown namespaces. Catalog visibility and the bounded queue drain determine the enable-to-fire delay. Only a known deletion removes the schedule. Discovery resumes its saved LIST position when candidate capacity becomes available; an expired storage continuation token is retried from the directory's beginning on a later patrol. A node also checks markers left under its own live generation, at most 16 checks per minute. Retained markers use increasing retry intervals; one failed check does not interrupt publication or missing-marker repair.

Storage outages, missing holders, a backlog and cold opens can all delay delivery. If an alarm
appears late, check whether the shard is waiting for takeover before retrying work manually.

## 6. Limits and quotas

| Limit | Default and scope |
| --- | --- |
| CPU | 30,000 ms per fetch, RPC method, alarm or delivered WebSocket message; Worker / tenant limits can override it |
| Memory | 128 MiB per version isolate copy by default, with a shared process budget. Objects and classes on a copy share its budget |
| Resident objects | 4,096 resident object trees per durable process by default. `durableObjects.residentObjects: 0` removes the configured process-wide count limit |
| Object bytes | 10 GiB (10,737,418,240 bytes), configurable with `durableObjects.objectBytes`. Includes the root, live facets (even when closed) and reserved growth |
| Tenant namespaces | 16 by default (`durableObjectNamespaces`), counting DO class namespaces, D1 databases and deleting namespaces |
| Tenant bytes | 10 GiB by default (`durableObjectBytes`). Remote usage estimates can lag. After a node settles a deleted namespace and publishes the lower total, a peer can take one of its own `usagePublishMs` intervals to read it |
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

The first growing write may wait for the sizes of all live databases of that object.
A shrink frees space for another facet only once takeover can no longer recover the larger
size. A growing transaction over the object or tenant cap is refused before commit
with `DO_OBJECT_TOO_LARGE` or `QUOTA_EXCEEDED`. A change to the tenant limit applies to
the next proposal after the owner loads that revision, including on an open connection.
The node counts local reservations and uses the last reported totals from other nodes.
The cap alone allows reads and writes that leave size unchanged or shrink it.

A refused transaction leaves earlier commits intact. If the exception escapes the Worker,
the outer HTTP request can still return `503 RESULT_UNCERTAIN`. Check the result of any
earlier work before retrying the request.
See [write outcomes](errors.md#8-durable-confirmation-is-not-a-rollback-guarantee).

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
The node stops admitting new calls to
every object served by that process, across all tenants. Calls refused for the unconfirmed close or
while that generation is draining receive `503 DO_UNAVAILABLE` with `dispatched: false` and
`retryable: true`. Calls already admitted can finish and confirm their writes. New calls can succeed
once the successor is ready.
The node starts a successor only after reaping the old process. The next open uses the normal storage
recovery path, including WAL repair when needed, to recover confirmed data.

The child publishes lifecycle status about once a second, and the node checks for new publications
every 100 ms. The node allows up to 30 seconds for the child to drain. If a connection never sends
`CLOSED`, the node kills and reaps the old child. After a successful drain, the child has five
seconds to exit after `SIGTERM` before `SIGKILL`. The supervisor waits for the WAL writer handoff
before it can reuse the slot. A failed handoff leaves the slot unavailable.
Reaping, successor startup, and any storage rebuild add to the time before the object answers.
`durableObjects.confirmTimeoutMs` sets the deadline for pending write confirmations during drain.
If another writer still holds the opening, the selected process can return `503 DO_RECOVERING`
before execution. Retry once the owner has verified the database and installed the new writer.
Inspect `processes.entries` at `/__coworkerd/state` for `lastReason` and `lastExitedGeneration`.
The node logs `exit`, `reap`, `storage-released`, `spawn` and `ready` in order.
Never replay a dispatched write on `RESULT_UNCERTAIN`. Check the stored result first.

The [cluster fixture](https://github.com/coworkerd/coworkerd/blob/main/tests/cluster/README.md#threaded-unconfirmed-close-recovery)
holds two peer acknowledgements during drain and verifies the confirmed value after recovery.

## 7. When ownership changes

A namespace has 1,024 shards. Interpret the first 16 hexadecimal digits of the object ID as an
unsigned integer and take the remainder modulo 1,024. The root and every facet belong to that
shard. A node with `durableObjects.processes: 0` only forwards calls. Adding a node can add
partners without moving ownership.

### What a successful write means

Each open term fixes the owner, its partners and the required number of confirmations. A
partner writes the record to a file and answers. The disk follows within moments. The owner needs
a live lease, the record in a file of its own and enough partner answers or verified bucket
coverage through the commit. Without partners it flushes the record to its disk before it
confirms. A new facet first needs its exact parent and name registered in the bucket, even on one
node.

**A process or a machine that fails takes no confirmed write with it.** If all machines that hold
a write lose their power at nearly the same time, the last moment of writing can be lost: a
fraction of a second, longer when the disks are busy. A request that wrote to an object and its
facets can then be there only in part, because each of them has a database of its own. The
same holds if the partners that answered lose their power right after their answers and the owner
is gone before it has uploaded the write, by default within 30 seconds, or sent it again.

| Members | Default partners | Partner answers for a write | Answers for takeover after owner loss |
| --- | ---: | ---: | ---: |
| 1 | 0 | 0 | Wait for the sole holder |
| 2 | 1 | 1 | 1 |
| 3 | 2 | 1 | 2 |
| 4 or more | 3 | 2 | 2 |

These examples assume a full default term without release or permanent retirement.
Takeover uses the counts in the last open term. A partner must close that term to new
appends and settle its work, including uploading the live records it owes, before answering.
A successor that was a partner can count its own completed answer. A release after settlement
lets the successor skip this round. Otherwise, without enough answers or the sole holder's
release, requests get `503 DO_SHARD_WAITING` before execution.

**Two nodes.** Losing the partner can stall writes until the owner opens a term without
partners. It can then confirm on its own disk. Losing that disk permanently before upload
can lose confirmed data. Keep the original data directory with its node ID. A timeout cannot
stand in for a release. Before declaring a node permanently lost, switch its machine off, make
sure that it cannot come back by itself under that ID, and wait for all its membership leases
to expire. Keep it excluded through any uncertain result. Retirement can sacrifice the only
remaining copy. A machine that only stands still can wake up and confirm writes that the new
owner does not have. One such declaration can lose a confirmed write.

**Three nodes with both partners unreachable.** Even if the object store
still answers, the owner may start confirming writes on its own disk alone. In [three-machine tests on 0.7.3](https://github.com/coworkerd/coworkerd/issues/1005#issuecomment-8040936989),
the owner opened a term without partners after about 28 seconds. When that node
stopped, the remaining nodes could not take over the shard. Requests had to wait for
the original owner to return. It resumed serving the shard 18 to 22 seconds
after restarting.

When the node stopped, two confirmed writes existed only on its disk. The
tests preserved that disk. Permanent loss of the disk before upload would
have meant losing both writes.

When membership grows, writes can continue while no eligible increase is possible. A returning
partner needs a full stable interval. As soon as an increase is possible the owner stops old
confirmations, uploads outstanding data and opens a new term. A failed upload can prolong
that pause. A partial increase can leave the shard below the default.

### Reads after a machine resumes

When a whole machine stands still for longer than about 25 seconds, another node takes its
shards over. After it resumes, the former owner can answer reads with old values until it
learns how long it stood still. This applies to objects and D1, over HTTP and over WebSockets.
It confirms no write in that time.

The node learns of the pause from the next reply of the object store. By default it sends a
heartbeat every 5 seconds, so it normally stops answering with old values after the next one.
Without a reply it goes on for what is left of its lease, which is 15 seconds by default.

In the [0.7.3 tests](https://github.com/coworkerd/coworkerd/issues/1005#issuecomment-8040936989),
9 of 16 runs saw old values over WebSockets opened before the pause, the latest 3.5 seconds
after the machine resumed. No confirmed write was missing in any run.

### When the object store is away

An owner works under a lease of 15 seconds, which its node renews in the store every 5 seconds. So
objects and databases go on for 10 to 15 seconds without the store. After that the node refuses
every request to them, reads too, with `503 DO_UNAVAILABLE`, and nothing is executed. A D1 call in a
Worker throws `execution rejected before start`. The node cannot know any more whether another one
has taken its place.

When the store is back before the leases have ended, everything goes on within seconds. After a
longer time each object and database has to be taken over again. In a test with 25 seconds without
the store, they answered 22 to 23 seconds after its return.

### How a partner checks a write

A partner checks the first write that it receives from an owner in a term against the object
store. It takes the following ones under that check, without a request to the store. When its
information gets older than 15 seconds or the tenant changes, the writes go on and the partner
repeats the check beside them. If the check is refused, the next write is checked in full. If
the store does not answer for a minute, the next write waits for it.

A partner refuses a write at once when it has not been able to read for 15 seconds whether it
was itself declared lost. The other partner can confirm that write. When all partners of a
shard have just started, the first write waits for their check. If the store does not answer
in time, the request fails and the write may or may not have been kept, as with any write that
is not confirmed.

`durableObjects.partnerGrants: false` in the node's configuration makes this node check every
write in full, and ask the store at every step of a first opening whether it still owns the
object. Each node decides for itself. Look at `durableLog.partnerGrants` in the node's
`GET /__coworkerd/state`:

| Field | How to read it |
| --- | --- |
| `enabled` | False with the setting off. The other fields are then absent. |
| `held` | Shards for which this node now takes writes without asking the store. Those not written any more can go on counting for a while. |
| `hits` | Writes taken that way since the node started. |
| `granted`, `ended` | How often such a permission was made and how often one ended. |
| `renewals`, `renewalsFailed` | Checks beside a write, which did not wait for them, and those that were refused or got no answer. |
| `retirementTooOld` | Writes refused because this node has not been able to read, since it registered, whether it was declared lost. |
| `fullVerifications.total` | Writes that waited for a check in full. |
| `fullVerifications.refused` | Those of them that were refused or could not be completed, for example a late write of a former owner or a store that did not answer. |
| `fullVerifications.reasons` | Why they were checked in full. `noGrant` counts the first write of an owner in a term and the first after a permission ended. |
| `ageMs` | Milliseconds since the last complete listing of the members began, and since the change notices were last known to be read to their end. For this node's own retirement record 0 once it was read. −1 means not yet. |

| Reason that keeps growing | What to look at |
| --- | --- |
| `membersTooOld`, `catalogTooOld`, `unknownChange`, `tenantNotLoaded`, `tenantChanged` | The store has not answered the checks beside the writes for a minute. |
| `ownerRetired` | The owner of the shard was declared lost. |
| `termEnded` | The shard has moved on. |
| `catalogStopped` | This node found another bucket or one of a later format and has stopped. |

### Inspect a shard without opening its databases

Read the [node management endpoint](install.md) `GET /__coworkerd/state` with the management
token and look at its `durableLog.data`. With the package, print that part (the node's
ingress port, 8930 by default; 18080 for compose's `node-1`):

```bash
curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8930/__coworkerd/state \
  | python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin)["durableLog"]["data"], indent=1))'
```

Every entry names its `namespaceId` and `shard`. Find yours with the full namespace ID from
`cowctl do list --json` or `cowctl d1 list --json`. In a source checkout of the repository,
`node node/data/inspect-state.mjs [--namespace ID] [--shard N] < state.json` prints one line
per entry for a saved response, with both filters optional. The package does not include it.

This reads just that node's `durableLog.data`. Check the owner for missing copies and
the successor for waits. Repeat on other nodes if ownership has changed. Empty lists mean
no matching conditions were reported in this sample. It says nothing about other nodes.

| Field | How to read it |
| --- | --- |
| `shortfalls` | Each entry covers every database on that namespace and shard, even a cold facet. `recordedPartners` 0 and `defaultPartners` 2 (`partners 0/2 default` in the source checkout's script) mean the open term recorded zero partners and current membership calls for two. `localFlushAlone` true means the term still allows confirmation without a partner, subject to the ordinary write checks. `blocker` names what holds the change. |
| `pending` | `databases` counts local databases with commits awaiting confirmation in that exact `openTerm`. A reservation alone does not count. `heldBytes`, the bytes held after shrink, are the excess still protected for recovery, separate from log upload debt. An unavailable sample appears as `null`. |
| `waiting` | Compare the candidate and last open terms (`candidateTerm`, `lastOpenTerm`), answers received and required (`receivedAnswers`, `requiredAnswers`), and missing holders (`missingPartners`). Restore contact with the holders and check their uploads. The candidate number describes a local attempt. No new term exists while the successor waits for handover. |
| `damaged` | A complete listing showed a gap, an out-of-order key or an invalid end at the tip. The node stops serving the shard and adding keys. Check the store and the listing before retrying. A later complete scan judges the chain again. |
| `exhausted` | A successor would need a term number greater than 4294967295. The node refuses the create. |

The blocker describes the partner change. Check peer reachability and the latest complete
membership read if a selection needs revalidation. A stopped term can need a fresh partner
selection even when a replacement is already eligible. A policy blocker calls
for checking the confirmation count against eligible partners. During a drain, check
pending writes and upload progress. After an upload failure, restore access to storage.
While opening the next term, wait for its verified OPEN before assuming it protects writes.

### What can be retried

A refusal before commit leaves that transaction unwritten. A confirmation timeout or lost
reply after commit leaves the caller uncertain. The owner retains the commit and keeps
trying to replicate it. A timeout alone does not trigger a rebuild. The write may survive
takeover.

For the counter above, retrying `POST` blindly can increment twice. Give each increment an
operation ID and store the ID, increment and resulting value in the same transaction.
On a retry, return that stored result.

Each database confirms independently. A root can commit an order and a facet can fail to
record the corresponding stock change. Check each outcome before retrying. Put changes
that must succeed together in one transaction in one database. Deleting and recreating
a facet under the same name gives it a new database number.

**A write that is not confirmed in time resets its whole object,** also if it was the write of one
facet. The root and all facets close at once, and their running requests and background work end.
Until the outcome of the write is known, requests to this object get `503 DO_UNAVAILABLE`, reads
too. The outcome is known when a partner answers, when another partner has taken its place, or when
the write has reached the store. The next request then opens the object again. Other objects are not
touched.

**A facet that breaks for another reason stops alone,** for example when a write was refused before
its commit or when the facet called `ctx.abort()`. The next `ctx.facets.get()` with its name starts
it again. A stub from before keeps failing. The root and the other facets go on.

Opening a cold facet can take time while the node reads its database. The first call
waits for up to three seconds or three fifths of `durableObjects.confirmTimeoutMs`,
whichever is shorter. If that time runs out, the facet call throws `STORAGE_UNAVAILABLE`.
The Worker can catch the error and finish its request. If it escapes, the HTTP caller
can see `RESULT_UNCERTAIN` because the Worker may already have written other data.

The node continues opening the facet in the background. Later requests to this object
wait outside the durable process for that open. Once per slow open, the node closes
the affected object's WebSockets, including hibernating ones, and resets the object
and its facets. Clients must reconnect. Their new connections also wait for the open.
The constructors can run again and state held only in memory is lost. The reset
preserves confirmed writes. Other objects keep their state and connections.

`await this.ctx.storage.deleteAll()` clears the current database and deletes every stored
facet below it, at any depth. On the root this includes all facets. On a facet it leaves
siblings and ancestors alone. After a confirmed clear, reusing a descendant name starts
with empty storage, even after a restart or a change of owner.

**A failed call can leave some or all descendants deleted.** The owner can complete their
deletions even if the parent write is refused and the parent keeps its data. If the reply
was lost, the parent may already be empty.

To finish the deletion, repeat `deleteAll()` on the same object or facet, even if its
database is empty. Wait for success before writing new data or recreating facets.
A retry also removes new data and facets added between attempts.

**The files stay in the bucket.** After `deleteAll()` or `ctx.facets.delete()` nothing can
read the old data through coworkerd, but up to 0.7.19 its files stay in the bucket until the
whole class is deleted ([#1141](https://github.com/coworkerd/coworkerd/issues/1141)). If the data
has to be gone from the bucket, delete the class.

### What recovery reads

The owner uploads per-database LTX logs, normally every 30 seconds. A partner that misses
upload notices can upload independently. An outage can leave more than one interval of writes
on disk. A `deleteAll()` clear is an ordinary write. It does not guarantee a snapshot.

Since 0.7.3 the owner also merges those logs and writes snapshots of the whole database
([when it does](install.md#when-the-node-uploads-merges-and-snapshots-a-database)). A cold open reads the
newest snapshot and the files after it. A database without a snapshot is replayed from its
first commit. That includes a database with less than 4 MiB of logs and at most 128 logs, small and merged together, and
it can include a very large database that is used only in short bursts
([#997](https://github.com/coworkerd/coworkerd/issues/997)).
Allow for the cost of a cold open after a restart of the node or of its durable process, and after a change of the shard's
owner or partners. After an idle time an object opens its local file again, without the object store, and so does each of
its facets. After a restart local files remain on disk without being used
([#359](https://github.com/coworkerd/coworkerd/issues/359)).

A new owner verifies the selected snapshot, if any, and the continuous log history that
follows it. A cut marker fixes where its own history begins. Late files from the previous
owner cannot extend that prefix. The class constructor runs again and volatile fields are lost.

Upload frequency, merge and snapshot thresholds, cache management and retention are policies.
The [reading rules](https://github.com/coworkerd/coworkerd/blob/main/docs/durable-data-format.md)
for choosing a history and verifying its checksums stay the same across policy changes.

## 8. Checked differences from Cloudflare

Coworkerd runs the Worker's own SQLite classes, with different ID derivation, no jurisdiction or cross-Worker classes, and no facet clone. `locationHint` is ignored. Class env has no Service Bindings. An invocation limit can reset its object tree. Fetch exceptions return the platform's HTTP error shape; method exceptions use workerd's RPC exception transport. DO-to-DO calls start independent trees bounded by eight hops. Durability, takeover and alarm discovery have the limits above, including the loss of an unuploaded tail when no surviving copy remains (section 7). The [compatibility table](https://github.com/coworkerd/coworkerd/blob/main/docs/compatibility.md), section 7, records the verified differences; [databases](databases.md) describes D1's supported subset.

Only root objects can set alarms; calling `setAlarm()` in a child facet throws `Facets currently cannot set alarms.`
