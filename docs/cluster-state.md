# Cluster state

This document is for operators and contributors who need to know how the nodes of a cluster agree: what is kept in object storage and how it is laid out, who writes which objects, how nodes join and leave, how a deployment reaches every node and why a call tree always sees one deployment state, how code reaches the nodes, how a node decides where a call executes, how a node leaves, and which node owns a Durable Object.

## 1. What is kept where

The bucket holds the cluster's desired state, code, membership, shard ownership and uploaded Durable Object history. Nodes cache verified code and recovered SQLite files, keep logs locally, and buffer recent tenant logs and usage in memory. The owner flushes each write locally. Other copies can be on partners' disks before the first upload. A term with no partners can confirm on the owner's disk alone. Preserve these disks even when every database has files in the bucket. See [section 12](#12-durable-object-durability). A control plane reads the tenant needed for each request from the bucket. Per-node policy, such as egress rules, remains in configuration.

| Information | Where | Why |
| --- | --- | --- |
| Membership | `members/<nodeId>/`: each epoch's registration, created only if absent, its heartbeat, overwritten every 5 s, and a drain marker | A registration that only one writer can create gives every process an epoch of its own, and a heartbeat that stops ages out by the store's own clock |
| Tenants, credentials, routes, active versions, secrets | Tenant registrations, hostname claims, per-tenant manifests and individual credentials in [bucket format §4](bucket-format.md#4-layout) | Each manifest revision commits one tenant’s change in a single write |
| Version definitions | `tenants/<tenant id>/definitions/<definitionHash>` | A node verifies the definition against the hash in the manifest or lock table |
| Code packages, modules, static assets | `tenants/<tenant id>/packages/<hash>` and `tenants/<tenant id>/modules/<hash>` | The tenant owns its immutable objects. Readers verify each content hash |
| Suspects | `members/<nodeId>/<epoch>.suspects`, one object per node | Written by the node that identified them, beside its heartbeat, so that the other nodes find them in the listing they make anyway |
| State summary | `members/<nodeId>/<epoch>.summary`, one bounded object per node | Written on change (applied revision, drain state, deployment counts, process set/state) and refreshed every 30 s for moving numbers, so control planes answer `/v1/status` and `/v1/nodes` without calling each node |
| Durable Object shards | `do/<namespace>/shards/<shard>/` | A term records the owner, partners and confirmation count. An end mark closes the term. See [section 11](#11-durable-object-shards) |
| Durable Object and D1 data | `do/<namespace>/objects/<object>/` and the current holders' disks | Each database has its own commit numbers, files and verified recovery position |
| Usage | `nodes/<node>/usage-rows/<tenant>/<hour>/<revision>` | Each node writes its own absolute counts. The control plane sums the latest retained rows. |
| Whether a peer can be reached now, load, which isolates are warm | Each node, in memory | Soft and fast-changing; under a partial partition a single cluster-wide answer would be wrong |

**What the store must do.** All clients need the four S3 properties below.
Durable data also needs [conditional range reads, multipart operations and complete listings](durable-data-format.md#12-what-the-store-must-do).
Check these through the endpoint and proxies the nodes actually use.

1. **Create-if-absent that holds under concurrency**: of several writers creating one key with `If-None-Match: *`, exactly one succeeds and the others are told it exists (412, or 409 for a conditional write already in flight). Epoch registrations, every revision of the desired state, the definitions and the term records and end marks of a Durable Object shard are created this way.
2. **Strong read-after-write**: a read after a write returns that write.
3. **Listing with `LastModified`, complete after a create**: a listing names each object with the time the store last wrote it, and its answer carries the store's `Date`; liveness is judged from these two, both of the store's clock. A listing started after a create returned contains that object, names the objects in byte order, and can start strictly after a given name. `coworkerd check storage` with `COWORKERD_CHECK_DATA_FORMAT` checks this as `listingAfterCreate`: 8 writers create 1,600 keys whose byte order differs from their numeric order, and listings started afterwards, 100 keys per page, must return every key in byte order, also after an existing and after an absent name, 20 times.
4. **Overwrite**: small objects are overwritten in place -- hostname hints, heartbeats, drain markers, suspects, summaries and durable usage estimates; nothing that decides who wins a write depends on an overwrite.

Conditional overwrites by ETag, appends and versioning are not used. The storage experiments found that concurrent creates of one key can all succeed on SeaweedFS 3.97, while exactly one succeeded on 4.48. On the tested 3.97 store only one writer of the desired state may run at a time (the membership reads its registrations back and does not rely on the property). The compose files pin SeaweedFS 4.48, which queues concurrent conditional writers of one key behind each other, about 1 s per waiting writer. `coworkerd check storage` measures create-if-absent under concurrency and reports it as `conditionalPutAtomic`, and every node measures it again at startup; a store where it does not hold is reported and warned of, not refused, but serves no Durable Object (section 11).

**The client.** Nodes and the control plane use signed path-style HTTP requests. Writes carry an Authorization signature and reads are presigned in the query. A request has separate connect, answer and body phase timeouts. The first eligible HTTP failure starts a recovery deadline covering backoff, read-back and replays for that request or listing page. First attempts use their phase timeouts. GET, HEAD and listing pages have one retry after an incomplete reply on a fresh connection, and conditional creates read back a lost reply before considering one transport retry. Reads and conditional creates recover from HTTP 500, 502, 503 and 504 within the existing backoff and deadline. A plain PUT can retry a 503 carrying `SlowDown` or `ServiceUnavailable` when the key is the SHA-256 of the payload in a code-object prefix. Mutable writes and bucket creation are sent once. DELETE uses one attempt because replay after a 503 or a lost reply could delete a replacement object.

A create-if-absent reads the key after an eligible HTTP failure or a lost reply. The same bytes confirm the create, different bytes mean another writer won, and only a missing key can be tried again. Revision objects and cluster markers name their writer with its process instance and a random value. An epoch registration uses its process instance and time. A definition uses the same bytes for every writer. The client's `retries` counts all additional attempts, and `retries503` counts the subset following HTTP 503. [Retry settings](guide/install.md#object-store-retries)

**Kept-alive connections.** A client keeps its connections to the store open between requests (HTTP/1.1 keep-alive) instead of one connection per request: up to 64 waiting connections per client, 2 for the membership heartbeat's own. A GET, HEAD, listing page or DELETE goes on a connection that has waited at most 2 s, an overwrite or a create only on one used within the last second, and otherwise on a new connection. Both limits are well below the stores' own idle timeouts (MinIO closes an idle connection after 30 s by default, SeaweedFS 4.48's `weed s3` after 120 s; S3 publishes none, and users report 3-5 s): a store that closes a connection while a request goes out on it fails that attempt. No HTTP client reads a waiting connection: each request makes its own on it and destroys it after the whole answer. Before a waiting connection is used, the client checks that the store has neither closed it nor sent anything on it. A connection is not kept when its answer said `Connection: close`, or when its request had a body and the answer was not 2xx (the store may not have read the whole body). A failure, timeout or cancellation in the middle of a request closes its connection. A retry after a transport failure and every additional conditional PUT use a fresh connection. The membership heartbeat's PUT goes only on connections of its own: however many requests a recovery sends, a heartbeat neither waits for a connection nor goes on one a burst left behind. Each client has its own connections: the event loop's, and each worker-thread job's (a segment download, an off-loop upload). Node state shows them. `durableLog.storeClient`, `durableLog.alarms.storeClient` (the alarm schedule's own client) and `membership.storeClient` have `connections` and `heartbeatConnections`: in use, waiting, created, reused, discarded on an error, closed by the store, by an answer, for waiting too long or over the limit, and the requests that failed on a reused connection, reads (`reusedReadFailures`) and writes (`reusedWriteFailures`). `durableLog.storeProcess` has the process's totals over every client. `membership.heartbeatPut` has the heartbeat PUTs' durations: the last, the longest, the mean, and how many took more than 10, 50, 100, 250, 500 and 1,000 ms.

**Rules of use.**

1. **Stateless calls use cached state.** Every node keeps what it reads -- the members, the deployment state, the tenants -- in memory and its code in a verified cache, and serves calls from those; code, an asset's bytes or a locked definition it does not have yet is fetched while the call waits.
2. **Static stability.** When the store cannot be reached, nodes keep serving with the last state they read: stateless calls, at the ingress and from other nodes, are served even once a node's own epoch has expired. Joining, deploying and sharing new suspects wait for the store. Object ownership must remain live: a node whose own epoch expires stops owning shards; recovery and uploading also need the store (sections 11–12).
3. **Keep idle discovery independent of tenant count.** A node writes a heartbeat and lists members every 5 s. A changed control-plane registration wakes the change reader. A separate 15 s discovery checks the pending prefix and change streams for writers missed between listings. With the recovery feature an idle walk needs no per-tenant reads.

Stateless placement tolerates an inaccurate membership view because rerouting requires proof that a call did not execute. Durable Objects need the stronger ownership fence of section 11; a placement preference cannot establish ownership.

## 2. The layout and who writes it

The [bucket layout](bucket-format.md#4-layout) defines fixed widths. Probe timestamps
under `check/`, `members/` and `alarm-wake/` use 16 lowercase hexadecimal digits of
Unix milliseconds. Process ids and round numbers use unpadded decimal digits.
An alarm locator uses a positive membership epoch in ten decimal digits, an unpadded
decimal shard number, a positive term in eight lowercase hexadecimal digits and the
term record's nonce in 32 lowercase hexadecimal digits.

<!-- bucket-keys -->

| Key | Content | Written by |
| --- | --- | --- |
| `cluster/bucket`, `cluster/features/<feature>` | Bucket identity, format and registered features ([bucket format §11](bucket-format.md#11-the-marker-the-cluster-id-features)) | The setup tool creates the marker once. Feature registration requires a compatible membership |
| `tenant-ids/<tenant>`, `tenant-ids/<tenant>.deleted`, `hostnames/<hostname>/<sequence:10 decimal>`, `hostnames/<hostname>/current`, `namespaces/<namespace>`, `namespaces/<namespace>.deleted`, `cluster/changes/<writer>/<sequence:10 decimal>`, `cluster/changes/pending/tenants/<tenant>/manifest/<revision:10 decimal>`, `cluster/changes/pending/hostnames/<hostname>/<sequence:10 decimal>`, `cluster/changes/pending/namespaces/<namespace>.deleted` | Registrations, hostname claims, namespace owners, retained notices and write intents ([bucket format §4](bucket-format.md#4-layout)) | The control plane and the operations tool |
| `credentials/<tenant>/<key>`, `credentials/<tenant>/<key>.revoked` | One credential and its independent revocation | The control plane |
| `tenants/<tenant>/manifest/<revision:10 decimal>` | The tenant's manifest -- its record (state, quotas, hostnames, default limits, deletion progress), its generation, and for each Worker the active version with its definition hash and limits, the versions, the routes, sealed secrets, class namespaces and tenant databases | The control plane, and the operations tool (its default tenant, or the tenant its `--tenant` names) |
| `tenants/<tenant>/definitions/<hash>` | A version definition, created once. An existing key must hold the same bytes | The control plane and the operations tool |
| `cluster/cleanup/<due:16>-<random:12>` | Reserved cleanup order due at a Unix millisecond | No current writer |
| `tenants/<tenant>/packages/<hash>`, `tenants/<tenant>/modules/<hash>` | Package directories, module bytes and static assets (section 6) | The control plane and the operations tool |
| `members/<node>/epochs/<epoch:10 decimal>` | An epoch's registration, created only if absent | That node |
| `members/<node>/<epoch:10 decimal>` | The epoch's heartbeat: the node's id, epoch, advertised address, start time, state (`active` or `draining`), the process's instance and the time written | That node |
| `members/<node>/<epoch:10 decimal>.draining` | Empty marker for the draining epoch | That node |
| `members/<node>/<epoch:10 decimal>.suspects` | The suspects this node identified (section 9) | That node |
| `members/<node>/<epoch:10 decimal>.summary` | Bounded node state summary (version, deployment progress, drain state, deployment counts, processes, configuration, sandbox, legacy empty `rotation` field; no per-tenant maps), written on change and refreshed every 30 s | That node |
| `nodes/<node>/probe/<run:12>-<round>` | Startup measurement of create-if-absent and node policy check (round 0), removed afterwards | That node |
| `members/control-plane-<id>` | A control plane's own addresses (`instance` and `addresses`) and how many change notices it has published (`changes`) or given up (`abandoned`), renewed every 10 s, written at once when a count changes and removed on clean shutdown; single-segment so no node's `members/<nodeId>/` write policy covers it, while nodes read it in their existing listing of `members/` | That control plane (`deploy` identity) |
| `do/<namespace>/shards/<shard>/terms/<term:8>` | Immutable owner and membership epoch, partners and confirmation count | The winner of a conditional create |
| `do/<namespace>/shards/<shard>/terms/<term:8>.end` | Immutable end of this term, its kind and writer | The owner or a node taking over under section 11 |
| `do/<namespace>/shards/<shard>/alarms/<object>/<term>-<commit>-<due>` | Immutable hint to check the root database for a due alarm | The owner, a partner uploading a log or the successor at takeover |
| `alarm-wake/<node>/<nodeEpoch:10 decimal>/<namespace>/<shard>/<term>-<nonce:32>` | Empty locator for discovery, present before the first confirmation even on a shard with no alarms | The opening owner |
| `do/<namespace>/objects/<object>/facets/<db>` | Permanent number, parent and exact name. Deletion adds a term-specific request and then a permanent `.deleted` mark | The shard owner |
| [Database files and cuts](durable-data-format.md#2-layout) | Immutable cut markers and LTX files. See [database layout](durable-data-format.md#2-layout) | The owner writes cuts and logs. Partners can publish small logs. Restore writes a new target. See [snapshot availability](#storage-operations-and-policy) |
| `nodes/<node>/durable-usage` | What that node's Durable Objects of each tenant hold, as it last published them (the `durableObjectBytes` quota, section 12) | The node itself |
| `nodes/<node>/usage-rows/<tenant>/<hour>/<revision:10 decimal>` | Absolute counts for one tenant on that node | That node under the writer fence |
| `nodes/<node>/usage-retention/<hour>` | The first retained hour ([bucket format §12](bucket-format.md#12-what-nodes-write-about-themselves)) | A writer holding the node fence |
| `check/storage-<time:16>-<pid>/create`, `check/storage-<time:16>-<pid>/concurrent-<run:12>-<round>` | Temporary conditional creates. The signed content check uses the tenant module layout in [bucket format §4](bucket-format.md#4-layout). | The storage check with the deploy identity |
| `members/<node>/probe/check-<time:16>-<pid>`, `alarm-wake/<node>/check-<time:16>-<pid>` | Temporary policy checks | The storage check with the configured node identity |

Create a tenant revision only if absent, one after the last. A reader lists the
tenant's manifest directory, reads the largest revision and checks again for
newer ones and permanent deletion. Keep the latest two revisions. Only hostname
claims have a `current` hint. It supplies a starting sequence, never ownership.

**Desired and observed state.** The control plane and operations tool publish desired state, including code under each tenant’s prefix. Nodes publish observed state under `members/` and `nodes/`. Each node has its own storage identity. The policy separates the two kinds of state.

| Identity | May | For |
| --- | --- | --- |
| `node-<nodeId>` | Read the bucket marker and registered features, change hints, tenant and namespace registrations, hostname claims, manifests and tenant code ([bucket format §4](bucket-format.md#4-layout)). List the prefixes needed for discovery. Read and list `members/`, `nodes/` and `do/`. Write and delete its own `members/<nodeId>/*` (including `probe/check-…`), `nodes/<nodeId>/probe/*`, `nodes/<nodeId>/usage-rows/*`, `nodes/<nodeId>/usage-retention/*` and `nodes/<nodeId>/durable-usage`. Write `do/*/shards/*` and `do/*/objects/*` for ownership, alarm hints, facet registrations, cuts and LTX files. Allow conditional reads, multipart upload, completion, listing and abort for database files. Across owners, list and write `alarm-wake/*` for empty alarm locators without read access. See [the durable data format](durable-data-format.md) | That node |
| `deploy` | Everything | The control plane and its operations tool |

A node therefore cannot change what is deployed, cannot read tenant credentials, and cannot write another node's membership, suspects or usage; the Durable Object shards' objects are every node's to write, since any node may take a shard over, and ownership rests on create-if-absent and data publication on epoch fencing; the policy does not protect Durable Object data against a compromised node. Every prefix in the policy ends with `/`, so that `node-1` cannot write below `node-10`. On bare metal the store's identities are configured by hand to the same effect; `coworkerd check storage` reports whether a node's identity is held to it ([installing and running](guide/install.md), section 4). [Egress and authentication](egress-and-auth.md) describes the identities and how requests are signed.

## 3. Membership

The registration, heartbeat and summary carry a numeric `epoch`. Timestamps
`startedAtUnixMs` and `writtenAtUnixMs` are integers. The drain marker has
no body. The summary's `deployment.progress.through` maps writer ids to numeric
change sequences. Suspects remain a bare map keyed by tenant id.

**Inter-node compatibility.** Object-store membership records carry the unsigned integer
`interNodeGeneration`. A record without the field is generation 0 (versions through 0.6.3);
generation 1 introduced the durable log's dedicated peer sessions. Generation 2 uses a
separate data log sink for each partner send. Generation 3 lets a partner finish a term after observing
its end, without a successor identity in the request. Incompatible protocol changes must raise
`INTER_NODE_GENERATION` in `common/inter-node-generation.h` manually.
An explicitly malformed value is not treated as an old version.

Before writing a registration, the node lists live members and compares their generations.
It publishes neither a registration nor a heartbeat while any live member has another
generation. The log event `inter-node-generation-mismatch` names the member, epoch, local
and remote generations, and whether the node is registering or already registered.
The normal store-clock TTL and liveness grace determine when the blocker expires. This
intentional wait does not consume the startup-failure timeout; unavailable storage or an
unreadable live record still prevents admission and follows the startup error rules.
Stop every node before starting a new incompatible version; old heartbeats age out without
manually deleting membership objects.

After admission, normal member refreshes expose incompatible members in
`membership.generationMismatches`, with the local value in `membership.interNodeGeneration`
and each member's value in `membership.members[].interNodeGeneration`. Unchanged
incompatible member incarnations do not emit a line on every refresh. This first-step guard
does not filter durable-log peers or forwarding targets and is not an atomic cluster-wide
version lock: an older node unaware of the guard can appear later, and concurrent initial
registrations can race. Such appearances are reported; running mixed generations is not
supported. File-backed static development membership has no object-store admission gate.

- **Registering.** At startup a node lists its own prefix `members/<nodeId>/`. When the id is in use -- one of its heartbeats, or its newest registration, is less than `membership.ttlSeconds` (15 s) old by the listing's `Date` -- it waits, listing again every 0.5 s, until it is free; if the id is written again meanwhile, or is still in use after the TTL plus `membership.livenessGraceMs` plus 2 s, another process holds it, and startup fails with `membership nodeId conflict`. Then it creates `epochs/<n>` only if absent, `n` one more than the largest epoch the id has had, waits `membership.createSettleMs` (1 s) and reads the registration back: one that holds another process's instance is lost, and the node decides again. The read-back keeps two processes from sharing an epoch even on a store whose create-if-absent does not hold under concurrency. Startup goes on once the first heartbeat is written and the node has listed the members.
- **The heartbeat.** The node overwrites `members/<nodeId>/<epoch>` on a fixed cadence of `membership.heartbeatIntervalMs` (5 s): the n-th heartbeat of an epoch goes out n intervals after its first, whether the one before has finished or not -- at startup from the first heartbeat on, while the node still removes its old epochs' objects and lists the members. Every request of the membership is bounded by that interval, its connection's 2 s included; a heartbeat that runs out of it is given up and counted as a failure, so at most two heartbeats are in flight and one that hangs never holds up the next. One given up on may still reach the store after a later one, and the object then holds the older bytes: nothing changes, since liveness reads only `LastModified` and the bytes name the same process. While the event loop of the node's durable log has stood still for longer than one interval, and one second at least, the node sends no heartbeat and registers no epoch. It could not confirm a write, so the others take its shards over as they do from a lost node. The `[membership]` lines `heartbeat-withheld` and `heartbeat-resumed` name the loop.
- **Liveness.** Every `membership.listIntervalMs` (5 s) each node lists `members/` and judges every heartbeat by the store's clock alone: one whose `LastModified` is more than the TTL plus the grace (10 s) behind the `Date` of the page that listed it is out, and a node is its newest live epoch. A new node and epoch is read once, for its address. A node that joins is seen within a listing interval -- measured, 6.6 s -- and one that crashed drops out of the others' tables 25 to 35 s after its last heartbeat.
- **The identity.** Every listing also shows the node its own heartbeat. While its ETag is that of one the node wrote itself, nothing more is read. Otherwise the node reads the heartbeat back. When it holds another process's instance, or a newer epoch of its id appears that it did not register, another process holds the id: the node writes no more membership or usage objects (the new process goes on with the hour's usage from the object it read at its start), leaves its epoch's objects to the new process, which removes them as an old epoch's, drains (section 10) and exits with 3, so that its supervisor starts it again under a new epoch.
- **Expiry.** When a node has written no heartbeat for the TTL, by its own lease clock (below) since the last heartbeat it sent that the store took, its epoch is expired: the other nodes drop it once its heartbeat is the TTL plus the grace old by the store's clock, so it always considers itself gone first. The TTL is three intervals, so after two failed heartbeats in a row the third goes out at the deadline itself; a heartbeat that went out, by the cadence, within the TTL and is still in flight when the TTL has passed is waited for -- and so is that slot's heartbeat while it has come but not gone out yet -- taken, the epoch lives on; failed, or out of its interval, the epoch expires at that moment. A node thus survives two failed heartbeats in a row, and a third expires it one interval past the TTL -- 20 s after the last heartbeat taken, still before the others drop it, at the TTL plus the grace (25 s) by the store's clock. That is the design's margin, not a fault: the TTL is what bounds how long a lost node goes unnoticed. An expired node writes nothing more under that epoch, gives up every Durable Object shard it holds (section 11), and places its own calls on itself only when no other member takes them: the home among the other members first, then the others, then itself, as a draining node does (section 7); and it keeps serving every stateless call addressed to any epoch it has held, at its ingress and from other nodes. An epoch is never renewed: once the store answers, the node registers a new one at its next heartbeat -- waiting, as at startup, until its id is no longer in use, where a heartbeat of its own that reaches the store late, its instance in the bytes, only restarts the wait -- and the new one joins the epochs it holds -- except a draining node, which registers no new epoch and so cannot write its drain marker either. A node cannot tell "the store is down" from "only I cannot reach the store"; in the second case the others drop it once its heartbeat is the TTL plus the grace old.
- **The lease at confirmation.** Expiry is judged by the lease clock -- `CLOCK_BOOTTIME`, read directly at each judgment, on Linux (it counts a suspended system's time; the event loop's clock is not used, as it may still show the time before a long stall); the monotonic clock on other platforms, which are for development only -- and not only by the 100 ms expiry check: every Durable Object record is judged as it is taken, and again just before its confirmation is answered, after any local flush, with nothing that waits in between. Held while less than the TTL has passed since the last heartbeat that renewed the lease was sent; past it, a heartbeat of the epoch still in flight whose cadence slot is within the TTL of that heartbeat's slot keeps the answer back until it settles or until its slot plus one interval (which nothing extends) -- and so does the last slot within the TTL while it has come but its heartbeat has not gone out yet, also when the node sent no heartbeat at all meanwhile because its loop was stopped: never past that slot's end, D + T + I, the same bound as before; a slot is counted on the cadence from the renewing heartbeat's slot, so the one on the TTL is exactly on it, whatever the clock readings' jitter and whatever the store's answers put the lease clock forward by since (below: the cadence is kept by the event loop's clock, which counts neither); how long a heartbeat is waited for is judged by the lease clock, and never past D + T + I, so a pause past that renews nothing -- and with none the epoch is expired at once: the record is refused (`STORAGE_UNAVAILABLE`), excluded like any unconfirmed write, and the lease is closed -- a peer's acknowledgement never overrides this. The membership, which renews the lease, and the replicator, which judges it, share it under a lock, and a closed lease is never held again. So from that moment nothing is confirmed and no request to an object is sent under the epoch (`DO_OWNER_EXPIRED`). The replicator reports the end, and the node gives up its shards in a later turn of its event loop, when that epoch is still the membership's current one (an older epoch's shards went when it expired; a newer epoch's are its own). Whatever shows the loss to other nodes comes after the closing: the registration of a new epoch, and the removal of the heartbeat when the node leaves. A success counts only when it is handled before its heartbeat's end (moved by what the store's answers put the lease clock forward by while it was in flight: time this machine did not count) and for an epoch that is still held; a later one, or an answer for an older epoch, renews nothing, so an expired epoch is never revived. A heartbeat is not sent for an epoch already past its lease. `membership.leaseClock`, `leaseFences`, `leaseFenceReason` and `lateHeartbeats`, and `durableLog.confirm.leaseRefusals`, `leaseWaits` and `leaseLosses` show it. The margin this needs from the others is why `membership.livenessGraceMs` must exceed `heartbeatIntervalMs` by more than 2,150 ms (100 ms for the expiry check, 50 ms for the ownership watcher, one whole second for the heartbeat timestamp and one for the response `Date` that advances the lease clock); every node must run with the same TTL, interval and grace, which nothing checks across nodes (a deployment condition). With the store's time in the lease clock (below) a second whole second lies between this node's judgment and the others': the heartbeat's `LastModified` as the others read it, and the `Date` of the answer that puts the lease clock forward. In the worst case a confirmation while the lease is held needs a grace of 2 s, and one during the wait for the heartbeat on the TTL the interval plus 2 s; the check does not ask for that second second yet (the defaults leave 5 s), so a configuration within a second of the smallest grace it allows lacks that margin. A hypervisor that pauses the machine stops every clock the guest can read -- measured on a KVM guest (`kvm-clock`) paused for 40 s: the host's boot-time clock advanced 40.75 s, the guest's `CLOCK_BOOTTIME`, `CLOCK_MONOTONIC` and `CLOCK_REALTIME` 0.70 s -- while the store's clock, by which the others judge the node, goes on. So the lease clock is `CLOCK_BOOTTIME` put forward by what the store's answers show it did not count: every answer of the node's object store, of any kind, carries the store's time (its `Date`), and as the answer comes back, before anything acts on it, the node compares that time minus its own reading with the highest such difference it has seen; a higher one is time its clocks did not count, and the lease clock goes forward by that much. The first answer after a pause thus ends the lease, and the node goes the way it goes when its lease runs out. A `Date` names whole seconds, so the lease clock lags the store's by at most that second; the node's first answers may put it forward once by less than a second as their differences climb to the store's second. Nothing adds up over answers: a slow answer, ordinary jitter or a store clock that steps back only lowers a difference, and a difference between the store's own clocks counts once. The highest difference sinks by 0.1 % of the local clock's progress, so a local clock that runs faster than the store's cannot hide a later pause; the lease clock may run that much faster than the store's, never slower. A store clock that steps forward by some amount ends, at once, the lease of every node that has less than that amount of it left, where the others would drop such a node only once the step passes the grace: each such node registers again, and no node becomes an owner the others did not expect; a store clock that steps back changes nothing. An answer without a usable `Date` changes nothing -- the local clock alone judges, as before -- and the first one is logged (`[lease-clock]`, `"event":"lease-clock"`); a step of a second or more is logged as `"event":"lease-clock-forward"`. `membership.leaseClockAheadMs`, `leaseClockSteps`, `leaseClockLastStepMs` and `leaseClockUndatedAnswers` show it. A partner judges its acknowledgements by its own lease clock as it stands: a partner that was paused learns of it with its own first answer of the store. What stops such an owner's write after a newer owner has cut its tail is its peers' floor (section 12).
- **Recovering.** A node that could not list the store for longer than the TTL does not take the staleness that built up meanwhile at face value -- an outage of the whole cluster stopped every heartbeat. From its first successful listing after such an outage until that listing's `Date` plus the TTL plus the grace, it keeps the members it had whose heartbeat objects are still listed, taking a member's newer epoch as it appears; a member whose heartbeat object is gone is dropped at once, as usual. The state endpoint's `membership.recoveries`, `recoveredUntilUnixMs` and `keptMembers` show it. So a store outage longer than the TTL fails no call between nodes. The control plane's `/v1/nodes` judges every listing as it comes.
- **The epoch** is a positive integer, 1 for an id's first registration, and goes into every call id (`<nodeId>.<epoch>-invocation-<n>`), so ids stay unique although the sequence restarts with the process. Once a new epoch holds the id, the node removes its older epochs' heartbeats, drain markers, state summaries and suspects objects -- reading the suspects and successfully writing them under the new epoch before removing the old object; failed reads or writes retain it, section 9 -- and keeps the newest two registrations.
- **The clock.** Liveness uses only the store's clock, and a node's own expiry only its lease clock (`CLOCK_BOOTTIME` on Linux, the monotonic clock on development platforms, put forward by the store's answers as above); but the suspects' expiry and the usage hours use the wall clock. At startup a node compares its real clock with the `Date` of the store's answer to its first listing; since a `Date` names whole seconds and is stamped between request and answer, it computes the range the difference lies in, and refuses to start, naming the difference and the store's endpoint, only when the whole range is beyond `membership.clockSkewToleranceMs` (2 s); a store whose answers carry no `Date` stops the start too, since the clock cannot be checked. While it runs, it checks again every minute and only warns.
- **Leaving.** A graceful exit removes the epoch's heartbeat, drain marker and state summary, and removes its suspects object only when no unexpired suspicions remain; otherwise it leaves that object for the next epoch to recover, and the others drop the node at their next listing; after a crash they drop it once its heartbeat is the TTL plus the grace old. A heartbeat the node gave up on shortly before it exited may still reach the store after the removal and leave the heartbeat object behind: the others then drop the node once that object is the TTL plus the grace old, as after a crash.
- **Without the store.** A node keeps its last membership table and goes on serving and placing calls with it. Its epoch may expire meanwhile; the others then stop placing calls on it until it registers again with a new epoch.
- **Node state summary.** Each node writes `members/<nodeId>/<epoch>.summary` beside its heartbeat on the shared
  object-store lane, one write at a time. It writes once before opening ingress, coalesces changes to deployment
  progress, drain state and processes, and refreshes moving counters such as `residentBytes` every 30 s.
  After a timeout or transport error the node retries and writes once more after a successful write to cover
  a late arrival. Peer nodes ignore the summary. Control planes read it from their `members/` listing and
  cache each body by ETag.

  In 0.7 bucket mode `storage.appliedTenantsRevision` is null. The node reports poll health in
  `deployment.watchConnected` and local evidence in `deployment.progress`.

  | Field | Meaning |
  | --- | --- |
  | `coverage`, `tenants` | `loaded` and the number tracked here, including first reads in progress |
  | `workers`, `digest` | Optional pair. Count of Workers in installed manifests and SHA-256 of their tenant revisions, one `id:revision` followed by LF per installed tenant in id order |
  | `through`, `writersCut` | Map from each reported writer to its processed decimal sequence string. A missing writer cannot confirm. A cut map can still confirm a writer it contains |
  | `pending`, `pendingCut` | Tenant ids awaiting a verified first read or refresh. A cut list prevents all confirmations from that node |

  The [summary builder](../node/catalog/deployment-progress.c++#L418-L455) charges every byte of the
  surrounding JSON against 256 KiB. It reserves the empty progress object, adds pending ids in order,
  then writer positions, then optional statistics. Each id costs its length plus two quotes and a comma
  after the first entry. With a three-digit tenant count the empty object reserves 99 bytes.
  The [catalog](../node/catalog/live-catalog.h) uses a resident memory budget. The number of
  pending tenants can exceed the concurrency bound on actual reads. For example, with `default`
  and 255 ids of 63 bytes each pending, the list and its envelope need 16,938 bytes.
  They fit when the rest uses at most 245,206 bytes. One more byte cuts the last id.
  For example, if the rest occupies 240 KiB and the long ids sort before `default`, 246 fit.
  Concurrent first loads also share that space. The write has succeeded even if the
  [deployment wait](control-plane-api.md#deployment-confirmation-in-07) reports the node as unconfirmed.
- **Control-plane addresses.** Each control plane writes its addresses to `members/control-plane-<id>` before serving,
  renews the object every 10 s, and at once after each change notice it has published, and removes it on graceful shutdown. At startup and one hour after each pass,
  it lists `members/control-plane-` once. The cost depends on the number of address records. The pass skips
  its own registration and keys with a nested path. For another registration older than 24 hours by the store's
  clock, it checks the key's metadata again. It skips deletion if the ETag changed or the age no longer exceeds
  24 hours, even if a renewal wrote the same bytes. It rechecks the bucket before deletion. These checks do
  not exclude a renewal after the metadata read.
  Nodes read the 16 most recently renewed valid registrations in the `members/` listing they already make (before opening tenant ingress), cache each body by ETag, keep the last set across listing or read failures, and drop an entry once it is more than 10 minutes old by the store's clock and listings have succeeded continuously for at least 30 s.

A node also measures, in the background at startup, whether the store's create-if-absent holds under concurrency -- 4 writers on one key in each of 5 rounds, below its own `nodes/<nodeId>/probe/` -- and reports it in a `[membership] {"event":"conditional-put",...}` line and the state endpoint's `storage.conditionalPutAtomic`. Membership does not rely on it; more than one control plane on a bucket does (section 8).

### Host first-touch diagnostics

The authenticated state endpoint includes `host`. This is local observed state; it is not written to membership,
sent to peers or used for admission. `hostCheck.intervalMs` defaults to 60000 and `hostCheck.sampleMiB` to 16.
An interval of 0 disables the check. Each enabled round execs an independent helper, maps fresh anonymous memory,
touches every page and releases it. There is no idle helper or retained sample memory. A refusal from the daemon's own memory budget
skips a round; a round still running at the next interval is also skipped. A helper failure or 30 s timeout does not
stop service, and a later interval tries again. The helper dies with the node, including a node killed by SIGKILL.

| `host` field | Meaning (since this node started) |
| --- | --- |
| `enabled`, `available` | Configured on; whether the last completed attempt produced a valid measurement (`false` before the first result or after failure) |
| `intervalMs`, `sampleMiB` | Effective configuration |
| `rounds`, `skippedRounds`, `errors` | Completed measurements, skipped intervals and failed attempts; a skip does not increase `touchedMiB` |
| `touchedMiB` | Total measured MiB in completed rounds |
| `chunksAtLeast20ms`, `chunksAtLeast100ms` | Counts of 1 MiB chunks at or above each wall-time threshold |
| `maxChunkWallMs`, `maxChunkSystemMs` | Largest chunk's wall time and the system CPU of that same chunk |
| `lastStallAtUnixMs` | End of the most recent chunk at least 20 ms, in real Unix milliseconds; 0 before any stall |
| `pid` | Current helper pid, or 0 between rounds |
| `lastResult`, `lastError` | Last successful measurement, or `null` before one; most recent failure, cleared by success |
| `balloon` | Startup detection: status, aggregate `freePageReporting`, and each device's complete `featureBits` and bit-5 result. Unknown reads are `null`, distinct from `false` |

A result includes requested/touched MiB, chunk/page sizes, counts at 5/20/100 ms, `stalledMsTotal` (sum of chunks
at least 5 ms), whole-round wall/user/system times, start/end/stall timestamps, and `largest` (at most eight chunks
with index, wall/user/system times and `observedAtUnixMs`). `coworkerd check host [MiB]` prints the same measurement
with current balloon detection, default 256 MiB; exit 1 means at least one chunk took 20 ms, 2 means a check error.
The [installation guide](guide/install.md#10-troubleshooting) explains interpretation and operator remedies.

`[host-check]` has `event: "startup"` for the first outcome (including skipped, unavailable or disabled), its real
`observedAtUnixMs`, and the cumulative `host` object containing that round's result. Startup warns when free page
reporting is negotiated or the first sample has a chunk at least 20 ms. Later only such slow rounds produce a line,
with `event: "result"`; successful quiet rounds and errors remain visible in state without recurring log traffic.

The helper stays in the node's cgroup. Its OOM kill must not count as a workerd's: `processes.kernelOomKills` counts
new cgroup OOM increments during a helper exposure window under `other` and `hostCheckUnattributed`, rather than
allowing a workerd SIGKILL to claim them. The window includes the last counter read after helper reaping. If helper
and workerd deaths overlap, this conservatively leaves the pid-less increment unattributed; a workerd's own V8 OOM
report and culprit are still read normally. Request limits and their accounting do not change.

`[process-memory-crash]` carries `inFlight` just like `[process-kill]`: all calls still held by the process, each with
`workerId`, `versionId`, `invocationId`, `treeId` (strings), `startedAtMonotonicMs`, `startedAtUnixMs` (numbers), and
`dispatched` (boolean); no calls gives `[]`. The same offending tenant can lead to a watchdog kill or a process's own
V8 memory crash, so both kinds of line can point to the same culprit.

## 4. Deployment state

A deployment publishes immutable objects under the target tenant’s prefix first. After the trial load succeeds, the next manifest revision selects the active versions and routes. The change record helps nodes discover that revision. A node checks the tenant’s new view before it replaces the installed one.

**A version is identified by its definition's hash.** `versionId` is a label for people; a version's identity is `definitionHash`, the SHA-256 of the definition's canonical encoding: Worker, version, compatibility date, main module and package hash, the compatibility flags and variables, the Bindings, Durable Object / database binding mappings, declared / deleted / renamed Durable Object classes, and the assets settings and declared secret names when there are any. A label cannot point to another definition while the manifest names it: publishing other bytes under it is refused. Deleting a version, or the tenant -- created again under its name --, removes it from the manifest, and a later upload may use the label again for another definition. A node forgets a label once the revision it applies no longer names it (the definitions it read stay, by hash); until then it refuses calls locked to another definition under that label (`VERSION_UNAVAILABLE`, inconsistent definition), and a trial load that meets such a label, for a revision the node has not applied yet, reads the desired state first. workerd loads a version under a key that includes its definition hash, so two definitions never share a loaded isolate.

**Validity is per Worker.** For the state at one revision, every node that could read the definitions computes the same set of valid Workers -- the active pointer names a well-formed definition with a matching hash, every secret the definition declares has a value that opens with the cluster's secrets key, every Worker it reaches through Bindings is valid and has Worker code, not only static assets, and that closure has at most 64 Workers -- and the effective routes, those whose Worker is valid. An invalid Worker is not served (`WORKER_INVALID`, not executed) and its reasons, names only, are listed in the state endpoint; the other Workers deploy and serve as usual. The result depends only on the state at that revision and the definitions the node could read: one that is missing or does not verify leaves its Worker invalid on that node until a later poll reads it, while one the store fails to give (an error, not a missing object) holds the whole revision back once the node has started: it keeps serving the revision it applied and reads again after 200 ms, doubling up to the poll interval, until it has them (`pendingDefinitions` in the state endpoint).

**Routes.** Normalize the hostname to lowercase and remove its port and trailing dot. A held hostname selects only the active tenant whose manifest agrees with the highest claim on both the sequence and the random claim number. A route miss there is final. Otherwise consider the first path segment’s tenant and the system tenant `default`. Ignore the query. The longest matching path prefix wins at a segment boundary, so `/acme` matches `/acme/a` but never `/acme-corp`. Break ties by exact host before `*`, then by the system tenant. Disabling `control.pathRouting` blocks an ordinary tenant’s submitted wildcard and default-host path routes on a route change or activation, including unchanged submissions. Existing routes still serve. See [bucket format §7.2](bucket-format.md#72-loading-on-demand).

**Applying.** A node checks the bucket marker and feature registry. It reconciles cached manifests and takes a starting position per writer before loading `default`. Other tenants load on demand. Membership counts accelerate change discovery. Independent discovery also finds short-lived writers and confirmed facts awaiting publication. The [recovery protocol](bucket-format.md#71-the-change-list) covers gaps and mixed writers. A failed recheck can leave a verified resident serving while a cold read fails. The node reports `watchConnected`, `watchLastError`, `pollFailures` and `failedRefreshes`. Deployment confirmation checks writer positions and pending refreshes. A running request retains its selected versions while a new request may see the next revision.

## 5. One call tree sees one deployment state

A Service Binding follows its target's active version: deploying B changes what its callers reach without redeploying them. On top of that, **one call tree sees only one deployment state**: requests that started before a deployment use the old versions everywhere, requests that start after it use the new ones, and no request mixes them -- when A and B change their interface together, this is a matter of correctness. Secret values are not part of it: a call gets the values its isolate loaded with on the node that executes it -- what that node's view held when the isolate loaded --, so after a secret changes, one tree can see the old value in one isolate and the new one in another.

- When a root call starts, the node takes the **version lock table** of the entry Worker's reachable closure from its current state: every Worker the tree might call, each with its version and definition hash at that moment. The closures are computed when the state is evaluated, so a root call only looks them up.
- The lock table travels with the call to every node, and **downstream always executes by the lock table, never by its own active pointers**, so a node whose view lags behind or runs ahead -- by up to a poll interval, section 4 -- still serves the tree consistently.
- If the receiving node lacks a locked definition, it reads `tenants/<tenant id>/definitions/<definitionHash>` for that Worker and verifies the hash. A missing Worker in the receiving manifest need not prevent the call. The lock supplies the definition without installing the Worker. A conflicting label or unavailable definition or code gives `VERSION_UNAVAILABLE`. Version fields that disagree with the lock table give `VERSION_PIN_MISMATCH`. The node refuses each error before dispatch. See [bucket format §7.2](bucket-format.md#72-loading-on-demand).
- A closure may hold at most 64 Workers; the control plane refuses a deployment that would exceed it, and nodes check it as well.

Resolving versions lazily, the first time each Worker is called, would not work: the lock would be recorded along one chain of calls, and a sibling branch calling the same Worker after a flip would see another version. Placement can be lazy because it needs no consistency across the tree; versions do. Each lock costs about 192 bytes on the wire, and the added latency is below what measurements resolve.

## 6. Code distribution

**Object storage** keeps each tenant’s code under `tenants/<tenant id>/`. The full keys are `tenants/<tenant id>/definitions/<definitionHash>` for definitions, `tenants/<tenant id>/packages/<hash>` for package directories and `tenants/<tenant id>/modules/<hash>` for modules and static assets. A reader uses the tenant and hash to fetch an object directly. In 0.7.0 the sweep reports old content that the latest revision no longer references and leaves it in the bucket.

**Resident tenants.** The first request for a tenant waits for the node to verify its active definitions and package directories. The resident view keeps the manifest, definitions and a mapping from package hashes to loader hashes. It does not hold the site's file lists, code modules or static files. An unchanged manifest reuses this view. Before installing an edit the node verifies the new set and prefetches the code of newly activated packages. The previous versions remain available for locked calls until the next edit. A call locked to an older version can load the matching definition and directory privately.

**Decoded directories.** Asset routing and cold Worker loads share an in-memory cache keyed by tenant and package hash. Visits to one site do not keep other sites of the same tenant in memory. The node evicts the least recently used directories within `desiredState.packageCacheMaxBytes` (32 MiB by default), counting the decoded entries and both lookup indexes. A request that already holds a directory may finish using it. Zero disables retention, and a directory larger than the budget is used for the request alone.

**Local manifests.** On buckets with `change-recovery`, a dedicated I/O thread owns `cache/manifests.sqlite`. The node stores the encoded manifest, including sealed secrets, and removes the oldest writes in batches to reuse pages. The file has a separate budget. A restart replays the retained tail before serving cached rows, without preloading tenants. The in-memory catalog, immutable package files and manifest database evict independently.

**Immutable files on disk.** Under `storage.cacheDirectory` (by default `cache/` in the stack directory) the node keeps definitions as `files/<tenant id>.d.<hash>`, package directories as `files/<tenant id>.p.<hash>` and code modules and static assets as `files/<tenant id>.<hash>`. A new package has a new hash. The old directory and unchanged files can continue to serve requests without invalidation. On a miss the node fetches that exact object from the bucket.

1. Code is read when an isolate loads the version, and only then: at the load check before a version's first call in a process. If it cannot be had, the call is refused before it executes, and the next candidate is tried. When an edit activates a package, its code is fetched before the edit is installed.
2. A static file is read when it is requested. If it cannot be fetched, that request ends with `ASSET_UNAVAILABLE`, and nothing else.
3. The cache has one bound for the whole node, `storage.cacheMaxBytes` (5 GiB), counted in blocks of 4 KiB and with the space of the directory. When a new file would pass it, the least recently used files go, down to nine tenths. Nothing expires, and the files of a deleted tenant stay until their space is needed. The node keeps no list of the files.
4. A file is fetched once however many requests wait for it. Each request waits until its own deadline, and the download goes on for later requests. At most 32 downloads run at once.
5. Every file is checked against its hash when it comes from the bucket. The node checks definitions, directories and code again on every disk read. A static file from the disk is not hashed again, only its length is checked: bytes that something else changes in this directory without a change of the length are served. A copy that is missing or fails its check is fetched again.
6. A file that cannot be kept is fetched as needed. This applies to a full or read-only disk, files larger than the budget and individual definitions or package directories over 128 MiB. The last limit bounds the memory allocated from an untrusted file length on a metadata disk hit.
7. The cache outlives the process. A bucket path always names the tenant, and one tenant's request never reads another tenant's copy.

One thread does all of this, so that no event loop waits for a disk. `bundles.files` of the node's state counts the bytes, hits, misses, downloads and evictions.

When object storage is down, the deployment state a node has and its cached versions run as usual, uncached ones are refused explicitly, and a desired-state change whose storage request cannot be sent fails with `503 STORAGE_UNAVAILABLE`. Failure after a write was sent does not prove that nothing changed: uploads, activations and route changes answer `503 DEPLOYMENT_OUTCOME_UNKNOWN` when their manifest or publication outcome cannot be confirmed.

## 7. Placement

**The home node.** Each Worker's candidates are ranked by rendezvous hashing: the score of a node is the first 8 bytes of SHA-256 over the Worker's full name, a zero byte and the node's id, and the highest score is the Worker's home. Every node computes the same ranking from the same membership table without coordination, and a node leaving or joining moves only the Workers that rank it first, about 1/N of them. The home is a locality preference -- it keeps a Worker's isolates on few machines and saves cold starts -- not an owner calls must pass through.

**The candidates** are the members of the deciding node's own membership table, except members that announced they are draining; a draining node, and one whose own epoch expired, ranks itself last -- the home among the other members, the others, then itself -- and never goes first for a version it ran recently. Reachability is not filtered in advance: a candidate that fails is avoided afterwards.

**The decision**, for an ingress request and a Binding call alike, on the node X that received it or runs the caller:

Stateless Service Binding subcalls first try the caller's node by default (`placement.subcalls: "local"`), falling back to the order below on refusal; `"home"` disables this first step. Static `placements` entries are unaffected.

1. If the version ran on X within `placement.idleMs` (30 s) and X would admit it, X goes first -- except that, when X is not the home, the home goes first anyway with probability `placement.homeProbability` (0.05), so that copies spread by load drift back once traffic falls.
2. Otherwise the order is the home, then X, then the others by rank. Executing on X after the home refused keeps the call local: the overflow stays where it arrived, at no extra hop, and the Worker is warm there for the next request.
3. Candidates that refused or could not be reached recently move behind the others for a short avoidance period, at most `placement.avoidMaxMs` (2 s), without being removed.
4. A refusal before execution, or a connection that was never established, moves on to the next candidate; a load failure of the version itself (other than a package the node could not get), a load check that could not finish (`RESULT_UNCERTAIN`), the call's own lease running out (`410 LEASE_EXPIRED`: no candidate is avoided for it) and anything that happens after the call was sent end the decision.
5. The first pass tries up to `initialPlacementHops` (3 by default). In the usual cold path that
   means the home, X, and the highest-ranked remaining candidate. When all candidates tried refuse,
   the call ends with `503 PLACEMENT_EXHAUSTED` and lists the refusals. Candidate codes such as
   `OVERLOADED`, `PROCESS_UNAVAILABLE`, `SECRET_UNAVAILABLE` and `VERSION_UNAVAILABLE` appear only
   in the `attempts` list in that response. If every attempt failed to load the code package in
   its load check, the call ends with `503 LOAD_FAILED`. A candidate that cannot fetch or verify
   the code refuses before that check with `VERSION_UNAVAILABLE`.
   The exhausted response carries proof that nothing ran only when the individual refusals establish it.

Coworkerd makes two deliberate departures from the published Workers placement design. The
third attempt gives private clusters a place to spill when their ingress and home are full, including
when they are the same node. Cloudflare can steer new connections away from overloaded machines at
its edge. The 5% chance of trying the home ahead of an eligible warm local copy helps copies
created during a burst converge back to the home as load falls.
[Workers placement](https://blog.cloudflare.com/eliminating-cold-starts-2-shard-and-conquer/) ·
[Cloudflare's edge load balancer](https://blog.cloudflare.com/unimog-cloudflares-edge-load-balancer/)

With `ingressPlacement` off (it is on by default), and for a Worker with a static entry in `placements`, ingress requests execute where they arrive. A static entry also sends the Worker's Binding calls to its one node, without other candidates; it is an operations tool.

**Stateless root saturation.** When dynamic ingress placement has more than one candidate to try,
the first pass can refuse a root before dispatch with `NODE_CPU_SATURATED`. Its threshold is
950 permille of the node's available CPU over about three seconds. On Linux, cgroup v2 `cpu.stat`
covers the daemon, runtime processes and other work in that cgroup and its descendants. The
denominator uses CPU affinity and every visible ancestor quota. A missing or stale reading
supplies no CPU signal. A single busy Worker copy is not a node-wide admission signal: its
runtime can grow more copies when CPU and resources are available.

A soft refusal reports that the call has not been dispatched and can be retried. If no candidate
serves the first pass, the ingress may revisit its explicit CPU refusals once with that preference
disabled. It rotates candidates with equal health priority, without sorting by call counts.
Nodes under avoidance go behind other candidates; a draining or expired ingress tries itself
last. Process readiness, resource admission and the original deadline still apply. An uncertain
outcome ends either pass. Soft refusals do not add node-wide avoidance. `[attempt]` records
`saturationFallback`; state counts the refusal code and successful `saturationFallback` decisions.

The authenticated node state (`GET /__coworkerd/state`) reports `httpForwarder.direct` and `httpForwarder.bridge`. They count ordinary public HTTP dispatches by the transport selected at ingress since the node started. Direct dispatch qualifies for a same-node GET or HEAD with a known-empty request body and a resolved local dispatcher. The bridge count includes remote dispatches and other requests handled by the forwarder. The counters are updated before settlement and exclude WebSocket upgrades.

**Invocation resources.** A node checks daemon RSS and charges tracked descriptors and retained bytes before submitting a new call. The execution owner reserves its initial state before acknowledging the open. A proven shortage can return `503 OVERLOADED` before dispatch. There is no whole-node memory-band gate. The same daemon and process resource checks apply to local, forwarded and nested traffic, without a warm/cold exemption. Under `processes.invocationDescriptors`, `ingress`, `binding`, `egressClient` and `egressUpstream` count sockets owned for those routes, `peerInbound` and `peerOutbound` count peer sessions, and `native` counts execution sockets. `acceptedFromReserve` counts the accepted streams covered by the 32-descriptor fixed share, and `peerFromReserve` counts the peer sessions covered by the 64-descriptor peer reserve. `remaining` accounts for all tracked sockets beyond those shares. `processes.nativeExecutionMemory` shows the budget and bytes owned by registrations, waiters, sessions, submitted opens, attempts, buffered values and the public and internal stream routes.

**Retired placement observations.** The node no longer samples or parses isolate lock hold time,
publishes a memory-band word to runtime processes, or exposes `loadBand` in placement/refusals.
Its `memory` state retains the daemon's sample, budget, headroom, refusal and sample age; the
whole-node band, thresholds and duration counters are removed. The runtime no longer publishes
`isolateBusy` in lifecycle snapshots or maintains its isolate lock observer and busy window.
Copy-thread CPU samples remain available for copy growth.

**Forwarding.** A forwarded call carries its Worker and version, the lock table, the call tree's identity and the remaining time -- a duration, so clocks need not agree -- but never secrets or request bytes. The receiver resolves the invocation's own budget, records a forwarded request as the tree's root, executes or refuses it, and never forwards it again. The request body flows only after the receiver accepted the call, so a refused call goes to the next candidate as it is. A call is addressed to the epoch the sender's table names: a process accepts every epoch it has held, expired ones included, while a process that started again holds only its new epoch and refuses calls addressed to its previous life.

**Why only certain non-execution reroutes.** A timeout or a broken connection cannot prove that a call did not run, and rerouting it could run it twice. So the sender waits at most `peerTimeoutMs` (2 s) for the receiver's answer, and once the call was sent, a timeout or a lost connection is `RESULT_UNCERTAIN`. A load failure is the version's own and would fail everywhere, so it ends the decision too -- except a package the node could not fetch, which another node may have.

## 8. The control plane's write protocol

The control plane reads the tenant when a request needs it. The operations tool follows the same [write protocol](bucket-format.md#61-one-tenant). Only that tool writes the system tenant’s manifest. The following steps apply to one change.

1. List the tenant’s manifest directory and read the highest revision. Check for newer revisions after reading the candidate, even if the next number is missing. Check the permanent deletion mark.
2. Validate the change, prepare the tenant’s code and definitions, and register new namespaces. Check the preparation age before creating the next revision.
3. Create the next manifest revision only if absent. The create commits the change. After a lost reply, reconcile that position with the original bytes. Check for two later revisions and for permanent deletion. If the revision might have been pruned and reused, report the uncertain outcome. Read the current tenant before deciding what to do next. Never replay the uncertain edit. Only a proven conflict allows recomputation.
4. Recheck referenced objects and namespace registrations, complete any hostname claims and publish a change entry before reporting success. A pending claim alone gives no ownership. A helper checks the exact sequence and random number before repairing a claim.
5. Prune revisions in ascending order and keep at least the latest two. During namespace deletion, retain the name and quota until the purge and multipart cleanup finish. See [bucket format §9](bucket-format.md#9-namespaces).

## 9. Usage and suspects

**Usage.** Each node records requests, CPU time, egress bytes, accepted console lines and isolate time for each tenant and UTC hour. Each flush writes the changed tenant’s absolute counts at the next revision. The writer confirms that revision before deleting its predecessor. Readers select the highest revision even if an earlier object reappears. A retention cutoff can make a total incomplete. A storage failure invalidates the entire query. The node’s recorded retention bound also covers departed nodes and never moves backward. A zero setting or a value above 744 hours gives 744 hours of retention. Export older data before it expires. See [bucket format §12](bucket-format.md#12-what-nodes-write-about-themselves).

**Suspects.** A node that identified a tenant as a culprit ([process isolation](process-isolation.md), section 7) applies the mark at once and writes the suspicions it identified, every tenant with its Worker, the call and its expiry, as one object beside its heartbeat, `members/<nodeId>/<epoch>.suspects`: at once when they change, again with the same bytes every 60 s while there are any -- which refreshes its `LastModified` and keeps its ETag -- and never while its epoch is expired. It removes the object when none is left; graceful exit preserves any unexpired suspicions with their original expiry times. The other nodes find the object in their membership listing and read it only when its ETag changed, so a node's suspects cost each reader one GET per change and nothing in between; each adopts every suspicion until its own expiry, which every node judges by its clock, and never lifts one because the object disappeared. A node that started again reads its previous epoch's suspects, writes the recovered unexpired entries into its new epoch's object with unchanged expiry times, and only then removes the old object. A failed read, invalid content or failed write leaves the old object in place for a later attempt. The other nodes adopt a mark within one listing interval -- measured, 6 s.

Only unexpired suspicions are stored or rewritten. By default (`suspectProbation: true`, with quarantine processes), an expired mark remains **locally** in probation until an invocation dispatched into this node's quarantine process after the deadline finishes its runtime context, including background work, without harming the process. An isolate limit termination or a tenant's 5xx counts when the process survives. Each node decides independently; no probation state or release message is shared. Reoffending during probation doubles the previous duration, capped by `suspectMaxMs`, and publishes a new active mark. A restart loses local probation; expired entries are not restored, so the tenant goes straight to ordinary processes on that node. With `suspectProbation: false` or `quarantineProcesses: 0`, expiry retains its original behavior.

`state.processes.suspects.entries` includes active and probation tenants; with probation enabled, `state` is `suspected` or `probation`. Its `configuration.probation: true` is present when probation is effective (omitted for the legacy disabled mode), and `objectSuspects` counts only synchronized, unexpired entries. The effective startup configuration also reports the configured `suspects.probation` flag. The `[suspect]` events mean:

| Event | Meaning |
| --- | --- |
| `recognized` | This node identified a new offense and set a new deadline and count |
| `synchronized` | This node wrote its active suspicion to the object store |
| `shared` | This node adopted another node's unexpired mark |
| `restored` | This node recovered its own unexpired mark from an earlier epoch |
| `probation` | The deadline passed; this node still routes the tenant to quarantine |
| `released` | A qualifying invocation completed in a surviving quarantine process; this node released the tenant. `completion` identifies its Worker, invocation, process and generation |
| `expired` | With probation disabled or no quarantine processes, the deadline passed and the local mark was removed, as before |

Expiry removes an entry from the storage object even while local probation continues; it does not mean the tenant was released. No `probation` or `released` events are emitted with the feature disabled.

## 10. Draining and rolling upgrades

A node that receives SIGTERM or SIGINT, or `POST /__coworkerd/drain`:

1. **announces the drain**. At once its readiness endpoint answers 503. New root calls and calls from other nodes get `503 SERVER_DRAINING` before execution. Incoming object dispatches can also fail the shard check with `409 DO_SHARD_EPOCH_MISMATCH`. The node creates its drain marker `members/<nodeId>/<epoch>.draining` and writes `draining` into its heartbeat, so the other nodes stop placing calls on it at their next listing. It applies no further deployments. Its WebSocket connections close with `1001` (going away) at once. A forwarding ingress passes the code on. The drain record counts these connections.
2. **drains**: it waits until its ingress requests, the calls admitted on it and its processes' work -- `waitUntil` included -- reach zero, for at most `drainTimeoutMs` (30 s); what is still running then is killed and ends as `RESULT_UNCERTAIN`.
3. **leaves**: it closes its workerd processes, writes its last usage, removes its heartbeat and drain marker, retains its suspects object while it contains unexpired suspicions, closes its listeners and exits with 0 -- or with 3 when the drain began because another process took its identity (section 3).

The node stops dispatching new alarms when the drain begins, including on shards it still holds. An invocation already running on the node can still call a Durable Object. The node serves a term it holds until it closes the local objects for release (section 11). It then looks up a remote holder, as it does for any other shard. It takes no new ownership. If no remote holder can serve in time, the call can still get a refusal before execution.

The node releases healthy shards even if another shard cannot be settled. On a later registration it can also find a fully uploaded partnered term that it never opened after restart and mark it `taken` under the usual takeover checks. A draining partner can still answer `finish` on a live session until shutdown. If stopping the log times out, the node records the failure and continues with membership removal and the responses to drain waiters. When a partner stops, the owner continues confirming writes if the remaining partners supply the recorded quorum. The usual stop applies if they cannot.

A second signal kills the processes at once and exits with 2. `drainTimeoutMs` `0` turns the drain off: the node exits at once, without the announcement and without writing its last usage. Upgrading a cluster is draining one node at a time, replacing it, and waiting until it is registered and ready; measured with one node leaving under load, no request failed. This procedure assumes compatible peer protocol revisions. Nodes using the HTTP request lease require peer protocol revision 2 and refuse a mismatched session before dispatch. During an upgrade across this change, forwarded stateless placement can try another compatible peer. An object cannot be reached across the revision boundary when its shard owner runs the other revision. Partner log exchange and takeover require compatible data protocols. Moving from the previous segment format to 0.7 requires [fresh setup](guide/install.md#fresh-setup-for-07).

## 11. Durable Object shards

Each namespace has a fixed shard count, normally 1,024. Read the first 16 hexadecimal
digits of the object ID as an unsigned number and take the remainder modulo that count.
An object, its root database and every facet share one shard. Nodes with
`durableObjects.processes` set to zero forward requests and hold no shards.

### Routing and authority

A shard has a stable order of eligible members. The first takes an unused shard. If the
owner releases it or drops out of membership, the first surviving successor in that order
starts takeover even when no request is waiting. An unreachable peer can still have a live
lease. Loss of a connection alone never authorizes another owner.

A node that does not hold the shard sends the request to its owner and names the term it
expects there. It keeps the owner that took its last request for a shard and sends the next
one there without a look at the store. The owner decides. It runs a request only while it
holds the shard and refuses it before anything ran, and then the sender looks in the store
once more. A kept owner goes when it answers that it does not hold the shard, when it cannot
be reached, when the sender's member table no longer lists it as active under the same
epoch, when the sender takes the shard itself or loses its own registration, and when the
table of 65,536 owners is full and it was used least recently. Only the first request of a
node for a shard, or the one after such an event, reads the store.

To look up an owner or take a shard, a node checks the bucket identity, live namespace, local membership lease and latest term.
For a new proposal it checks the ordered membership and epochs again when sending the
conditional create. The winning term fixes the owner, its membership epoch, the partners
and the number of confirmations required. A lost reply requires reading back that proposal.
Retries preserve its exact bytes. A membership change can affect the next proposal.

A term starts when created and ends as soon as its end key exists.
The owner checks its term and validator are still at the tip and confirms
a locator before its first send or confirmation, even without alarms.
A gap or invalid final mark blocks service and appears as damage in node
state. Exhaustion of the eight-digit hexadecimal term number also stops
new terms. The namespace view uses the term object's modification time.
A node that detects a store without atomic conditional creation refuses object requests
with `503 DO_UNSUPPORTED_STORE`.

### What can block takeover

A valid `released` or `continued` mark proves handover. On release, skip
the releaser until all other able members have been tried in shard order.
On `continued` or `taken` prefer the writer if able. A present but unable
owner of a current term blocks requests until it ends the term or can serve.
When a remote owner is draining, route lookup can wait for its release before
dispatch. It checks the chain and membership again after each delay, up to
1.875 seconds of delays plus storage time. If the owner is still present and
draining without an end mark, requests get `503 DO_SHARD_WAITING`.

If membership changes before a successor sends its create after a release,
it may select again up to twice. During a local change of partners, new
requests wait up to five seconds for the new term before dispatch. An
unfinished change returns `503 DO_SHARD_WAITING`. A change of partners under the
same node epoch keeps the databases open. A forward may name any term since they were
opened. One that names an earlier or a later term gets `409 DO_SHARD_EPOCH_MISMATCH`.
Neither wait repeats a dispatched request.

For `taken`, use the partners and confirmation count from that term. Joining or
leaving the live member list does not change that term's confirmation count.

- Each answering partner stops appends for the old term, persists that refusal, settles
  admitted writes and completes the required uploads before sending any answer page.
  The successor may count its own answer if it was a partner and completed the same work.
- With P partners, Q confirmations and R permanently retired partners, the successor needs
  `min(P − Q + 1, P − R)` distinct answers from partners without a retirement record. With two partners
  and one confirmation it needs both answers. Either partner could hold the only copy of
  the acknowledged write besides the owner. Once it has enough answers it waits for the other
  partners for up to `durableObjects.confirmTimeoutMs` more: one that lost its power right after an
  answer can lack a write that a slower one still has.
- A term with no partners has only its owner. Preserve the original directory and bring
  that holder back to settle and release the term. A timeout or a stopped process cannot
  replace a permanent retirement record. Retirement can discard the only surviving copy.

An owner can lose its lease without its process ending, for example while the object
store is unreachable for longer than the lease, and then register a new epoch in the same
process. The new epoch is installed only once every owner writer of the earlier epoch has
ended and the node has rebuilt its owner inventory and upload account from its local
journals, as a process start does. A shard whose current term belongs to the node's
earlier epoch returns cold, as after a process restart. With partners it
writes `taken` and collects answers. Without partners it must prove local
continuity and settlement before writing `continued`. This holds when every node lost its lease and also when only
this one did. A lost lease resets the node's durable processes and tells their WebSockets
to go away, so the earlier writers end without a client's help. While the node waits for
them, its `durableLog.writersEnding` shows what is still in use, and after five seconds the
node logs `writers-ending` with the same counts every 30 seconds.

Until the new term can open, `503 DO_SHARD_WAITING` means the request did not execute.
Inspect [the shard on the successor and the owner](guide/durable-objects.md#inspect-a-shard-without-opening-its-databases).
The node's `durableLog.data.waiting` identifies missing answers. `shortfalls` compares
recorded partners with the current default. A shortfall alone does not mean writes have
stopped. `pending` reports databases awaiting confirmation under an open term.

`durableLog.data.maxSmallLogs` reports the largest number of small logs selected for
replay after the latest snapshot or merge among this node's live and retained writer
streams. `count` is a number and `database` is the corresponding bucket prefix. A tie
uses the first prefix in lexical order. A zero count has a null database. The whole
field is null when the writer sample is unavailable. Reading state does no bucket I/O.

Above 512 small logs the node emits `publication-small-log-backlog` with `database`,
`smallLogs`, `decision` and `reason`. An inherited backlog produces one warning at
open. The next warnings come at 1,024, 2,048 and further powers of two until the
count falls back to 512 or below. For example, `staging-slot-denied` means that a
tenant or node staging limit deferred work. An unfinished pass reports `in-progress`.

For each open database, `publication-snapshot-deferred` gives the `database`
and a `reason` of `staging-slot-denied`, `database-closed` or `no-answer`.
A timeout reports `no-answer` as `publication-snapshot-timeout` with the
`stage` of the wait. Repeated passes suppress the same reason.

Keep each node ID with exactly one data directory. Never start a second process with
a copy of the directory, even after its registration expires. Follow the
[handover rules](durable-data-format.md#63-after-the-owner-is-lost) before retiring a
holder. With two nodes, losing the only partner can leave a new term confirming on
one local disk. Loss of that disk before upload can then lose confirmed writes.

## 12. Durable Object durability

A root, a facet and a D1 database each have their own SQLite history. Database
`00000000` is the root. Every other number has an immutable registry entry with
its parent and exact name. A new facet requires verified registration before its
first successful write, even on a single node.

### Writes and retries

The durable child negotiates its WAL protocol revision on startup. Requests and
replies identify the exact open and commit. Before commit, the node checks authority,
size and the ability to encode the whole commit in a single conditional small-log
request. A transaction refused at admission leaves no commit. After admission,
the owner tracks the contiguous prefix in its local log. Partners acknowledge a record
that is in a file, and the disk follows behind
([what a loss of power can take](durable-data-format.md#41-the-path-of-a-commit)). The owner confirms only with a live lease, its own
record and either the required partner answers or verified bucket coverage. With
zero partners it flushes the record to its disk first.

**A timeout can leave the outcome unknown.** An acknowledgement can arrive after the
caller stopped waiting. A retry can otherwise charge a customer twice. Store an operation
ID, the change and the result in one transaction. Return the saved result for that ID
on a retry. A root write can succeed even if a facet write fails. Keep changes
that require atomicity in one database. See [retry examples](guide/durable-objects.md#what-can-be-retried).

### Publication and recovery

The [reading](durable-data-format.md#3-reading-a-database) and [deletion rules](durable-data-format.md#5-deleting) apply
regardless of upload policy. A database has commit numbers starting at one. A reader
uses eligible snapshots and logs covering successive commits under the term and cut
rules. It checks file integrity, page size and the database checksum at every step.
A gap requires fresh evidence. A bad checksum stops replay. Choosing another overlapping
log to hide a checksum failure could return the wrong state.

On first access the owner establishes the history it can recover. It confirms a cut
marking the first commit of its term before serving that database. Late files from a
previous term cannot extend the selected prefix past that boundary. An object that
was closed while idle opens its local file again. Plan for a cold open after a node restart even when the database files
remain on disk ([#359](https://github.com/coworkerd/coworkerd/issues/359)).
Keep all owner and partner logs until the node settles their obligations.

Deleting a facet first requires a request for that number and term, then a fresh
authority check and confirmation of the permanent mark. The request alone cannot
free the name. Before writing its own cut a successor checks for pending deletion
and any prior evidence excluding it. Reusing a name takes a number above every
previous allocation. `deleteAll()` clears the same database with an ordinary write.
It does not require a snapshot. See [facet deletion](durable-data-format.md#21-deleting-a-facet).

### Storage operations and policy

| Operation | Default trigger | Effect |
| --- | --- | --- |
| Owner upload | Every 30 seconds for changed databases | Create one or more small LTX logs. Split only between commits. A single encoded request is limited to 68 MiB |
| Partner upload | Missing coverage notice for three partner intervals (90 seconds by default) | Publish records still owed to the bucket. The manual [`takeover-core`](../tests/cluster/faults/takeover-live.mjs) case checks partner publication during takeover |
| Merge | At least 64 selected small logs or 32 MiB of them, or five minutes idle with pending small logs. In the step about one second after an open, 16 small logs are enough. Idleness merges small logs only: merged logs are merged with each other at 64 of them (16 in that step after an open) or 32 MiB of them. A database of 4 MiB or more that has no snapshot does not merge its merged logs with each other | Since 0.7.3 ([#964](https://github.com/coworkerd/coworkerd/pull/964)) the owner combines the logs into one. A pass takes at most 512 files, 64 MiB of files and 32 MiB of pages. It goes ahead even if a due snapshot must wait |
| Snapshot | Selected log bytes reach the larger of 4 MiB and the database size, or more than 128 small logs are selected for a database up to 256 MiB (merged logs count as well while the database has no snapshot) | Check the rule again at the pinned position and publish the confirmed image |

**0.7.0 to 0.7.2** have neither multi-log merges nor live owner snapshots
([#949](https://github.com/coworkerd/coworkerd/issues/949)). Since 0.7.3 the owner checks both about one second after it
opens a database, and then every 30 seconds ([#999](https://github.com/coworkerd/coworkerd/pull/999)).
The thresholds are fixed. The
[installation guide](guide/install.md#when-the-node-uploads-merges-and-snapshots-a-database) lists the settings that
do not change them. A store outage can leave more than one interval of writes on disk. Readers check range requests
against the listed validator.

On the first compaction turn after open, a snapshot due by bytes takes
priority through **32 MiB** and one due by count through **256 MiB**.
Otherwise a due merge goes first. If the copy fails while staging the snapshot
or streaming it directly to the store, the node gives a due merge priority
once on the next open. The node remembers up to 256 such databases.
If a staging slot or reader is unavailable, the owner retries about once a
second until the turn runs, the regular interval arrives or the owner stops.

Above 256 MiB the opening turn merges the first consecutive run of at least
two eligible files of at most 4 MiB each. It skips larger files without
fetching them and ends the run at the next larger file. The ordinary pass
keeps its usual input limits.

Each scheduled merge takes at most 512 inputs. On the opening turn, after
five seconds of reads the owner publishes the verified prefix if it contains
at least two inputs. If the first file exceeds 32 MiB encoded or in decoded
pages, the owner skips it and starts the read budget at the next eligible
input. The node remembers up to 256 such file names across reopens. The
skipped files still count for replay. Closing an owner stops the merge
before the next input and discards the unfinished output.

**An owner removes the files that a merge or snapshot replaces**, in the listing it makes after publishing one
([deleting](durable-data-format.md#5-deleting)). 0.7.3 to 0.7.12 remove none
([#1022](https://github.com/coworkerd/coworkerd/pull/1022)). A later version removes what they left when it first
opens the database. Each pass that found something logs `covered-files` with the number of files listed and removed.
Two cases with lowered thresholds on three nodes check a root, a facet and D1, and keep replaced files for a day to
inspect them. [`publication-merges`](../tests/cluster/faults/publication-merges.case.mjs)
checks merges on first open, after restart and after takeover.
[`publication-snapshots`](../tests/cluster/faults/publication-snapshots.case.mjs)
checks that a successor opens the latest snapshot plus one log.
Parts of abandoned multipart uploads [stay in the bucket](durable-data-format.md#8-file-contents) too.

Default retention is seven days for D1 and zero for ordinary objects. Retention
affects which restore points are available even while the files remain in the bucket.
A [D1 restore](guide/databases.md#11-restore-to-a-published-point) reads a published point
and creates a new target. A write still awaiting upload may already be visible to the
live database. It cannot yet be selected from the bucket for restore.

### Alarms

The root database holds the alarm time. On takeover the successor records due-now hints
for the affected roots before opening. The owner checks SQLite and ownership before
dispatching. A hint can outlive an alarm and a confirmed alarm can precede its hint.
The owner removes hints that its alarm no longer needs, and the locator of the term before its own.
The locator lets a successor discover the shard without waiting for a request.
Recovery and a missing holder can delay delivery. Make the handler safe to retry.
See [alarms](guide/durable-objects.md#5-alarms).

### Local limits and observations

The threaded child's file-preparation thread scans the WAL of a cold open in buffers of at most
1 MiB. The home still opens its SQLite connection and runs idle or threshold-triggered checkpoints
on that connection. `durableLog.threadedHomeIo` reports sample counts and observed maxima for the
local SQLite open, the checkpoint time, and the WAL bytes present before the checkpoint.
The size trigger is `durableObjects.checkpointBytes` (4 MiB by default). The transaction that crosses
the threshold can add up to one transaction's frames before the first checkpoint attempt. Pending
work or a busy connection can defer the checkpoint.

- **Growth.** The object limit covers the root and its facets. The owner measures cold
  databases on demand and protects larger sizes still recoverable on takeover. A shrink
  can therefore take time to release quota. Reads and non-growing transactions remain
  possible over the limit.
- **The tenant's storage.** Before a growing transaction commits, the owner checks
  `durableObjectBytes` (10 GiB by default) from the current tenant manifest. It charges
  resident and evicted databases, outstanding local growth and the latest estimates from
  the other nodes. Reads and non-growing transactions remain possible over the limit.
  Each node publishes its local bytes to `nodes/<id>/durable-usage` and reads the other
  members' reports every `durableObjects.usagePublishMs` (one hour by default).
  Releasing a deleted namespace's charge also wakes this loop. The counter
  `durableLog.storage.releasePublishes` counts successful publications triggered by
  these wakeups. Several releases can share one publication.
  A report excludes reservations and bytes learned from other nodes. The tenant total
  can lag remote commits. Check `durableLog.storage` on the owner for its local bytes,
  estimated total, last applied quota and refusal count.
- **Resident objects.** `durableObjects.residentObjects` defaults to 4,096 trees per durable process. `0` removes
  the process count limit. At the limit, the process can admit a new ordinary object by retiring the least recently
  used eligible idle tree. It refuses before execution when no tree can make room. Retirement closes facets before
  their root and hibernates eligible WebSockets so that the next message wakes the object.
  Under `processes.entries[].lifecycle.durableAdmission`, `copies` reports each loaded home, including its copy instance ID,
  resident root count, V8 heap bytes, external bytes and reset state. `treeResets` counts roots marked for
  reset since the child started.
  `admissionWalTimeouts` counts ordinary admission retirements that returned their routing credit after
  waiting one second for WAL registrations. The home can accept fresh roots once its WAL capacity permits.

### Proposed peer tail persistence and transaction boundaries

The [archived design and proposal for earlier releases](https://github.com/coworkerd/coworkerd/blob/4b9b71385675b7e29e1a5c5a99534e4507f0363a/docs/cluster-state.md#12-durable-object-durability)
describe node segments and peer tails. Use the [0.7 data format](durable-data-format.md) for this bucket.
