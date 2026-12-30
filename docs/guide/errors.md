# Coworkerd error codes

> For release 0.7.17. The control plane's API is `/v1`, and resources have two levels: tenant -> Worker.
> Error answers are JSON as a rule: a call's answer `{"error","reason","code",...}` (an admission refusal adds `inFlight`, `limit`, `avoidMs` and `status`),
> the control plane's and the management endpoints' answers `{"code","reason"}`, some with more fields (a `LOAD_FAILED` of the control plane adds `category`, `message`, `nodeId` and the trial's `record`).
> A few answers are shaped otherwise, for example the plain-text 500 `Coworkerd execution failed` a node answers for an unexpected failure, `/__coworkerd/ready`'s plain-text 503, a static asset's empty 404 or 405, and the trial-load endpoint's 400 and 413 `{"error","reason"}`.
> Node-generated call errors and control-plane error responses use the reason cleaner: it replaces known secret values with `[redacted]` and absolute file paths with `<path>`, removes stack frames, and cuts the body at 400 bytes before appending `…`. The trial-load endpoint's 400 reasons are passed on as written. Durable Object fetch errors use the same redaction scope in the runtime: known secrets, absolute paths and stack lines are removed, and the complete reason is at most 400 UTF-8 bytes. Method exceptions keep workerd's RPC transport.
> The control plane logs each request it answers in full as a `[control] {"event":"request",...}` line with its status and code, and an unexpected failure as a `[control] {"event":"failure",...}` line with the reason, in its own log (`docker compose logs apiserver`); a node logs its own in the node's log (`docker compose logs node-1`); `cowctl logs` shows what the Worker itself printed.
> From 0.6.0, the node's diagnostic sinks also use the same secret-value cleaner: both raw and JSON-escaped known values become `[redacted]`. This covers the node's output and all workerd diagnostic streams (ordinary, quarantine and durable), including top-level and request exceptions outside `console`. A value is in the writers' shared dictionary from before the first call on the node that carries it until nothing there can still print it: a value that changed stays while an isolate that was given it may still run (a process that does not list its isolates keeps it until that process generation is gone, and the node drains and restarts that process once one tenant's earlier values pinned there pass 512 KiB), and 60 s more for output still queued; a line that waited longer than 50 s in a writer's queue (a stuck sink) is dropped instead of being cleaned late (`stale` in a workerd process's `droppedByReason`, `staleLines` in node logging). Cleaning runs in the writer processes; the pipe reader and request threads do not wait for it. The dictionary holds at most 16 MiB and 65,536 patterns; a tenant at most a quarter of it (its current and earlier values, escaped forms included), of which its earlier values at most 1 MiB: a call whose values do not fit is refused on that node before anything runs (`SECRET_UNAVAILABLE`), and no writer is silenced by the dictionary's size. A writer drops a single block of more than 8 MiB instead of writing raw bytes (`redactionSuppressedLines` in node logging, `redaction` in `droppedByReason`); the node state's `secretDictionary` shows its use, refusals and recoveries. Diagnostic queue counts use input bytes, while `rotation.sinkBytes` counts cleaned bytes written. Tenant console-log API behavior is separate from this diagnostic fix.
> From 0.3.0, `/v1` only gains fields and endpoints and never changes the meaning of an existing code; 0.4.0 retires `ETCD_UNAVAILABLE`, which 0.3 answered on every endpoint while etcd could not be reached: 0.4 answers most reads from the control plane's copy, and the writes, the usage endpoints and a read of Workers whose definitions the control plane has not fetched yet answer `STORAGE_UNAVAILABLE` while object storage cannot be reached; it also retires `SECRET_TOO_LARGE`: a secret value over 5 KiB is `422 SECRET_REFUSED` whatever its size. The project promises that the codes below keep the meanings written here until 1.0.

## 1. When calling a Worker (the ingress's answers)

"Not executed" means the Worker's code certainly did not start, so another attempt cannot execute it twice. A response with `retryable: false` means retrying the same request will not help. "Result uncertain" means part of the code may have executed.

Ordinary admission can return `503 OVERLOADED` with a reason naming node memory, node descriptors, or the corresponding child resource. A proven refusal includes `dispatched: false` and `retryable: true`. A missing receipt after the native preface starts returns `RESULT_UNCERTAIN`.

For the tenant-scoped admission checks in 0.7, see [tenant catalog admission](#1a-tenant-catalog-admission-in-07).

| HTTP | `code` | Meaning | Executed? | What to do |
| --- | --- | --- | --- | --- |
| 404 | `ROUTE_NOT_FOUND` | No route matches this host and path (`cowctl deploy` routes `/<tenant>/<Worker>` under the default host unless `--route`, or `route` in `cowctl.json`, names another: `/<prefix>` under `/<tenant>/` on the default host, or `<host>/<prefix>` on a hostname of the tenant); right after a deployment that did not wait for the nodes (`--no-wait`, or `/v1` directly), the node may not have read it yet (within 5 seconds) | Not executed | See the routes with `cowctl versions`; after such a deployment, retry a few seconds later |
| 503 | `TENANT_UNAVAILABLE` | The tenant the route belongs to is being deleted or its record is gone; none of its Workers are served any more | Not executed | Once the deletion completes the route disappears with it (404 from then on) |
| 503 | `ROUTE_INVALID` | The matching route is invalid in the deployment state (for example written badly bypassing the control plane) | Not executed | `cowctl deploy` again |
| 503 | `WORKER_INVALID` | The Worker is invalid in the deployment state: a secret the active version declares has no value, a Binding's target is invalid, and so on; `reason` says which entry (names only); on a node whose secrets key does not open a value, that secret counts as missing too (`missing secret: NAME`) | Not executed | Supply what the reason names (for example `cowctl secret put`) or switch to another version; a secret missing on one node only means that node's `secrets-key.json` is not the cluster's |
| 503 | `LOAD_FAILED` | The version cannot be loaded in the load check before dispatch, `category`: `package-unavailable` (no candidate node could fetch or verify the code package), `evaluation` (syntax, imports, throwing at the top level or a top-level `await` that never settles, a module that cannot be compiled or decoded, a missing entry point, compatibility flags), `limit` (exceeding the CPU or memory limit while loading the Worker), `secret-missing` | Not executed | `evaluation`, `limit`: fix the code and deploy again; `package-unavailable`: recovers by itself once object storage is back |
| 501 | `NOT_SUPPORTED` | The operation is unavailable for this target | Partly executed | Use a supported operation; this call is not rerouted |
| 503 | `CPU_LIMIT_EXCEEDED` | This request's CPU exceeded the limit (the Worker's own, else its tenant's default, else the node's: 30,000 ms by default for ordinary and quarantine processes, 200 ms for durable processes) and it was terminated | Partly executed | Do less computation per request; for intermittent failures of light requests, also [check host first-touch stalls](install.md#10-troubleshooting) |
| 503 | `MEMORY_LIMIT_EXCEEDED` | The isolate's memory exceeded the limit (the Worker's own, else its tenant's default, else the node's: 128 MiB by default) and it was terminated | Partly executed | Use less memory |
| 503 | `PROCESS_MEMORY_PRESSURE` | The native process exhausted its memory budget after idle Workers were reclaimed; the growing invocation was terminated | Result uncertain | Reduce concurrent memory use; the node does not reroute this call, and this is not a tenant isolate memory violation |
| 503 | `RESULT_UNCERTAIN` | Lost the result before the response started, including a missing dispatch receipt: the Worker threw, the process exited, the connection to the node running it broke, the node's drain deadline passed (or, during the load check, a process exited without being its culprit or could not be reached); once the response has started, a failure cuts it instead and the client gets an incomplete body | Result uncertain | See `cowctl logs`; idempotent requests can be retried |
| 503 | `SECRET_UNAVAILABLE` | The node running it has no usable value of a secret the version declares: it has not read the value yet (it was just set; nodes read the desired state every 5 seconds), or the value does not open with that node's secrets key; or that node cannot add the values to its log cleaning now: its dictionary is full, the tenant's secret values would take more than its share of it (a quarter; the reason says by how much: fewer or smaller secrets), or it still holds more than 1 MiB of the tenant's earlier secret values for isolates that may still use them (the reason says roughly when that ends); for a Durable Object call also when the tenant's earlier values grow too fast on the node's durable process (a recovery for them less than an hour ago, refused until the hour has passed), and when the values changed after the call was admitted and the dictionary cannot take the new ones (the same code as at admission) | Not executed | Retry a little later (placement tries another node); when it persists on one node, that node's `secrets-key.json` is not the cluster's |
| 409 | `VERSION_UNAVAILABLE`, `VERSION_PIN_MISMATCH` | The deployment changed during the call, and the node it runs on does not know the version this call is locked to yet; or the node could not fetch or verify the version's code bundle before execution: the next candidate node is tried, and when none can, the call answers `503 PLACEMENT_EXHAUSTED` with `VERSION_UNAVAILABLE` in each attempt (409 itself only for a Worker with a static placement or with ingress placement off). A static asset whose bytes cannot be fetched or verified answers `503 ASSET_UNAVAILABLE` at the node that received the call, without another node being tried | Not executed | Retry |
| 410 | `LEASE_EXPIRED` | The call or its parent has no live lease at dispatch. This can happen after a response's drain ends or an alarm attempt reaches its wall limit. | Not executed | Start a new call with a live parent. |
| 429 | `SUBREQUEST_BUDGET_EXHAUSTED` | The calling invocation spent its subrequest balance. WebSocket delivery refills the balance | Not executed | Make fewer subrequests in this invocation |
| 503 | `WEBSOCKET_NODE_CAPACITY` | The ingress node reached its configured WebSocket ceiling or its descriptor-backed ceiling. The latter reports `node descriptors`. `inFlight` counts pending handshakes and open connections across all tenants. `limit` is the effective ceiling. The response includes `dispatched: false` and `retryable: true` | Not executed | Retry after a connection closes, or connect through another node |
| 503 | `SERVER_DRAINING`, `PROCESS_UNAVAILABLE`, `QUARANTINE_UNAVAILABLE`, `PLACEMENT_EXHAUSTED`, `PEER_UNAVAILABLE`, `OVERLOADED` | This node or all candidate nodes cannot take it for now (exiting, a process not ready, a concurrency limit, memory pressure) | Not executed | Retry, or use another ingress |
| 503 | `NODE_CPU_SATURATED` | A candidate declined a new stateless root because node CPU was busy. The ingress tries other candidates and can revisit a soft refusal if no candidate can serve in the first pass. These codes can appear in the `attempts` of `PLACEMENT_EXHAUSTED`. | Not executed | Inspect the attempt list to see each candidate's admission decision |
| 508 | `PLACEMENT_HOPS_EXHAUSTED` | A Binding call relayed along static placements ran out of placement hops | Not executed | Check the nodes' `placements` entries |
| 508 | `BINDING_HOP_LIMIT` | A call to a Worker would exceed eight levels of nested calls | Not executed | Shorten the chain |
| 503 | `ASSET_UNAVAILABLE` | A static asset's bytes cannot be fetched or do not verify; while a Worker's asset index cannot be read, every request to that Worker answers it, also for paths its code would serve | Not executed | Recovers by itself once object storage is back |

Peer keepalives normally detect silence within about five seconds. Each peer uses its own event loop's clock, so peers can close sessions with a node that stalls for a few seconds. Sustained overload can delay detection beyond five seconds. After dispatch, losing the peer reply ends placement with an uncertain result.

Once the Worker accepted a WebSocket (`101`), the connection ends with a close code instead of an answer: the Worker's own codes pass as they are; `1001` (going away) when the node holding or running the connection drains, or the process it runs in is replaced -- reconnect, and another node or process takes it --; `1011` with the reason `CPU_LIMIT_EXCEEDED` or `MEMORY_LIMIT_EXCEEDED` when a message went over a limit, `RESULT_UNCERTAIN` when its process ended otherwise; no close frame, which a client reports as `1006`, when the node holding the client's connection lost the node running it.

**Durable Object calls**: what a stub's `fetch()` answers when the object's request fails -- the Worker decides what its own client gets. The refusals of the table above apply as well (`WORKER_INVALID`, `TENANT_UNAVAILABLE`, `VERSION_UNAVAILABLE`, `SECRET_UNAVAILABLE`, `OVERLOADED`, `SUBREQUEST_BUDGET_EXHAUSTED`, and `LEASE_EXPIRED`). A call to an object goes to the node that owns the object's shard ([cluster state](https://github.com/coworkerd/coworkerd/blob/main/docs/cluster-state.md), section 11); when that node refuses it, or cannot be reached, the node of the caller looks for the owner once more and sends it once more, and answers the second refusal: `PEER_UNAVAILABLE` (`503`) when the owner could not be reached, the owner's own code otherwise; once sent, a call whose answer did not come back is `RESULT_UNCERTAIN`. While a shard has no owner a node can reach, its objects' calls fail this way until another node takes the shard over.

If the threaded durable child explicitly refuses admission, cannot reserve the cold isolate copy, or runs out of
process capacity while loading,
`stub.fetch()` returns HTTP 503 with `code: "OVERLOADED"`,
`dispatched: false` and `retryable: true`. The object never ran the operation, so the caller can retry a write.
This applies to both Worker and object callers, including calls forwarded to another node.
The owner returns this refusal after routing the call, so the existing owner lookup retry has already ended.
A caller's retry is a new binding call and uses its own subrequest and, for D1, query allowance.

The durable runtime reports a Worker load failure with the `LOAD_FAILED` category and
`dispatched: false`. The operation's handler never started. A readiness refusal from the WAL
channel allows the owner to place the call once more if the Binding's parent lease is live.
Calls forwarded with the caller lease are eligible for this retry. The owner keeps the same call
and parent deadline.

| HTTP | `code` | Meaning | Executed? | What to do |
| --- | --- | --- | --- | --- |
| 500 | `EXECUTION_FAILED` | The object's class threw; `reason` has the exception's message. The object stays as it was: the same instance takes the next request | Partly executed | Fix the class; retry what is safe to retry |
| 503 | `LOAD_FAILED` | The Durable Object's Worker could not load its package (`package-unavailable`), evaluate the module or find the declared class (`evaluation`), or complete startup within its CPU or memory limit (`limit`) | Handler never started | `package-unavailable` can recover when the package is available. For `evaluation` or `limit`, fix the code and deploy again |
| 503 | `CPU_LIMIT_EXCEEDED`, `MEMORY_LIMIT_EXCEEDED` | The object's request went over a limit, which ends the version isolate in that durable process: the object -- and every other object of the version there -- is constructed again at its next request, with its stored data (`EXECUTION_FAILED` with 503 when workerd reset the object otherwise) | Partly executed | Do less per request; retry what is safe to retry |
| 503 | `SQL_LIMIT_EXCEEDED` | An HTTP SQL or D1 query or batch reached its 30-second wall deadline | The current transaction rolls back. Earlier confirmed segments remain. Concurrent `STORAGE_UNAVAILABLE` or `RESULT_UNCERTAIN` keeps its confirmation meaning | Split the work into smaller transactions |
| 508 | `DO_HOP_LIMIT` | More than 8 Durable Object calls in a row (an object calling an object calling an object, ...) | Not executed | Shorten the chain |
| 409 | `DO_NAMESPACE_UNAVAILABLE` | The Worker's active version does not declare the object's class, or the class's namespace is being deleted (`deleted_classes`); a namespace Binding that cannot be used throws an error starting with this code from `idFromName`, `newUniqueId`, `idFromString` and `get` | Not executed | Deploy a version that declares the class and binds it. A request or WebSocket that was already running gets this error too once its own Worker changes: its next version, its CPU or memory limit (the tenant's default for one of the two counts only where the Worker sets none itself), a secret it declares, one of its classes or a database it binds. Send a new request. Other changes to the tenant leave running work alone, such as a deployment of another Worker or new default subrequest and D1 query allowances, which each later object event starts with |
| 503 | `DO_UNAVAILABLE` | The durable process or WAL channel is unavailable, the Worker copy did not finish its reset within 5 seconds, no node could take the shard, or the runtime refused a routing descriptor that did not match the object | Not executed | Retry a temporary refusal. A routing descriptor mismatch carries `retryable: false` |
| 409 | `DO_SHARD_EPOCH_MISMATCH` | The call reached a node that does not hold the object's shard at the epoch the caller's node expected (that node's view of the owner was stale); answered to the stub only when the caller's node met it again after looking for the owner once more | Not executed | Retry |
| 503 | `DO_OWNER_EXPIRED` | The node that owns the object's shard -- or the node of the caller -- could not write its membership heartbeat for the TTL and gave up its shards; another node takes them over a TTL plus the grace after its last heartbeat, once the partners of the old term have finished it | Not executed | Retry (after about 30 seconds); a following `DO_SHARD_WAITING` means the successor still waits for partners |
| 503 | `DO_OWNER_DRAINING` | The node that owns the object's shard is draining: it finishes the object's requests in flight and then releases the shard, which another node takes at once | Not executed | Retry |
| 503 | `DO_SHARD_WAITING` | The successor cannot create a term until the previous term has been handed over. It waits for enough partners to finish or for the sole holder to return. With the reason `owner recovery is pending`, the shard's own owner is back under a new membership epoch and has not yet rebuilt its owner inventory, which takes seconds after its earlier writers end. Writes stay closed and no work runs. Inspect the node's state endpoint to see the missing partner node ids | Not executed | Retry once the missing partners return and finish their uploads, or declare a permanently lost node retired if it will never come back |
| 503 | `DO_UNSUPPORTED_STORE` | Durable Objects are not supported on this cluster's object store: its create-if-absent did not hold under concurrency (`conditionalPutAtomic: false`), so a shard's single owner cannot be guaranteed | Not executed | Use a store where it holds (the verified, pinned SeaweedFS 4.48) |
| 503 | `STORAGE_UNAVAILABLE` | Storage could not serve the request or confirm a write. The code alone does not identify the stage | Uncertain unless explicitly refused before execution or commit | Use an idempotency key for writes and check the shard and storage |
| 503 | `DO_RECOVERING` | The selected process cannot open the object yet. Another writer can still hold the opening. After a shard takeover or loss of local files, the owner may need to rebuild the database from verified history | Not executed | Retry |
| 413 | `DO_OBJECT_TOO_LARGE` | Growth would exceed the object limit across the root and live facets, including reserved growth | Transaction refused before commit | Reduce growth or raise `durableObjects.objectBytes`. Reads and non-growing transactions remain possible |
| 422 | `SQL_MEMORY_LIMIT_EXCEEDED` | A statement reached its threaded database's 32 MiB SQLite heap budget | The current transaction rolled back. The same open database can serve the next request | Reduce the amount of data each statement sorts or processes |
| 503 | `OVERLOADED` | A threaded SQL transaction ran out of shared durable-process memory for SQLite | The current transaction rolled back. The same open database can serve the next request | Retry an atomic request when capacity is available |
| 422 | `SQL_TRANSACTION_TOO_LARGE` | An HTTP SQL transaction on a threaded database needs more than one recoverable WAL record | Rolled back before commit. The same database connection can serve the next request | Split the work into smaller transactions |
| 507 | `SQL_SPILL_LIMIT_EXCEEDED` | A threaded database exceeded its own or its durable process's budget for uncommitted WAL and live SQLite temporary files | Rolled back. The same database connection can serve the next request | Reduce the work in one transaction or query |
| 422 | `QUOTA_EXCEEDED` | Growth would exceed the tenant's `durableObjectBytes` quota. Remote usage estimates can lag. After deletion a peer can take one `usagePublishMs` interval to read the lower total | Transaction refused before commit | Delete data or ask for a quota increase. Non-growing transactions remain possible |

A single commit must fit both the peer record limit and one encoded log upload. A refusal
at either check precedes commit. Split large writes. A full pending-confirmation or upload
budget can also refuse new writes until earlier work settles. See [section 8](#8-durable-confirmation-is-not-a-rollback-guarantee)
before repeating a request that may already have run.

For a Worker without a static placement, ingress requests with placement enabled and stateless
Binding calls try up to `initialPlacementHops` distinct nodes (three by default). Placement can
continue after a refusal that proves nothing ran or when a connection could never be established.
`RESULT_UNCERTAIN`, `LEASE_EXPIRED` and a `LOAD_FAILED` other than `package-unavailable` end placement.
If all candidates tried refuse, `503 PLACEMENT_EXHAUSTED` lists each candidate's `nodeId` and refusal
under `attempts`. Candidate codes such as `OVERLOADED`, `PROCESS_UNAVAILABLE`, `SECRET_UNAVAILABLE`
and `VERSION_UNAVAILABLE` appear only inside `attempts` in that response. If all attempts failed
with `LOAD_FAILED` and `package-unavailable`, the answer retains that code and category.

The fields in the call answers that refer to a node are called `nodeId`; `/v1`'s deployment answers name the node that ran the trial load in the trial record's `server` fields (`versions[].server`, `attempts[].server`) and as `nodeId` in its verdict, and a `LOAD_FAILED` answer also as a top-level `nodeId`.

### SQLite errors inside a threaded Durable Object

`ctx.storage.sql` throws these JavaScript errors inside the object. The fields describe the SQL
operation. Catch the error in the object to choose what the handler returns.

| `error.code` | Meaning | Outcome |
| --- | --- | --- |
| `SQL_MEMORY_LIMIT_EXCEEDED` | The connection reached its 32 MiB SQLite heap limit | The active transaction rolled back. Reduce the memory needed by the statement. |
| `OVERLOADED` | The durable process could not reserve more SQLite heap | The active transaction rolled back. The SQL error has `dispatched: false` and `retryable: true`. Retry the transaction when process headroom returns. |

A rollback that affects earlier writes or pending alarm changes fails responses waiting for
confirmation with HTTP 503. Subsequent calls reopen the last confirmed storage. A rollback
confined to the failing statement or to an isolated explicit transaction can leave the same
connection available.

## 1a. Tenant catalog admission in 0.7

Before dispatch, the node selects a route and verifies any required outbound policy. Each refusal below includes `dispatched: false`. A request already admitted keeps its selected versions. A failed ownership check cannot send a request to another route.

| HTTP | `code` | `retryable` | What to do |
| --- | --- | --- | --- |
| 503 | `STORAGE_UNAVAILABLE` | true | The node could not verify a tenant, hostname or policy. Retry when the store is reachable. |
| 404 | `ROUTE_NOT_FOUND` | false | Check the hostname and path. A verified owner with no matching route also returns 404. |
| 503 | `MISS_LIMIT` | true | Cold lookups exhausted this node’s allowance. Wait at least the number of seconds in `Retry-After` before trying again. |
| 503 | `CACHE_FULL` | true | The tenant exceeds the available memory budget or the node is handling too many lookups. Try another node or check the [tenant cache counters](install.md#8-management-endpoints-and-the-token). |
| 503 | `WORKER_INVALID` | false | The Worker, a binding or its required outbound policy is unavailable or invalid. Check the entry named in `reason`. |

By default one node admits 256 cold lookups per one-second window. After a restart, traffic for 256 distinct tenants can spend the allowance. A cache hit or a caller joining a load spends none. The resident budget defaults to 128 MiB, including the system tenant. Each tenant that owns shards stays pinned through its last release. The node independently allows 256 concurrent tenant loads and 256 pending hostname decisions and keeps up to 512 answers that nobody owns a hostname or a tenant id. Such an answer ends with the change that names it. When one older than a second is used, the node looks again beside the request. `Retry-After` uses the remaining window at reply time, rounded up to at least one second. It reserves no capacity.

## 2. The control plane (`/v1` and `cowctl`)

When `cowctl` fails it prints the reason and exits with 1 (2 for a usage mistake, 3 for `DEPLOYMENT_OUTCOME_UNKNOWN`, 130 when interrupted); for a refused credential it prints the code and where to check: `COWCTL_TOKEN`, or the token file `cowctl.json` names.

For `deploy` and `rollback`, losing the control plane's reply also exits with 3: a reset, an interrupted
response body, or an unstructured gateway 502/504 can follow a successful write. Keep the version named
in the diagnostic and repeat with the same package and options; do not run an unversioned deploy to recover.
The CLI does not automatically retry the write. A connection refused, unresolved hostname, or other known
connection-establishment failure keeps the unreachable-control-plane message and exit status 1. The unknown-outcome
diagnostic also prints the transport error code, interrupted-reply indication, or gateway status on its own cause line.

Every `/v1/` request needs `Authorization: Bearer <credential>`: the **admin credential** (the platform's own, generated by compose's `secrets` step or given in the configuration) can do everything; a **tenant credential** (in 0.7, `cwk_<tenant id>_<keyId>_<secret>`, created by the administrator for one tenant) can act only on that tenant and, like every credential, read the cluster's status (`GET /v1/status`).

**Authentication and scope**

| HTTP | `code` | Meaning | What to do |
| --- | --- | --- | --- |
| 401 | `UNAUTHORIZED` | No credential, a malformed one, an unknown one, or one that was revoked or has expired | `COWCTL_TOKEN`, or the credential file `cowctl.json` points to (default `~/.cowctl/token`); for a revoked credential, ask the administrator for a new one |
| 403 | `FORBIDDEN` | The scope is not enough: a tenant credential accessing another tenant, or the administrator's endpoints (creating, listing, updating and deleting tenants, issuing and listing credentials, `/v1/nodes`, `/v1/usage`) | Use that tenant's own credential; the administrator's operations take the admin credential |

**Tenants and credentials**

| HTTP | `code` | Meaning | What to do |
| --- | --- | --- | --- |
| 404 | `TENANT_NOT_FOUND` | No such tenant | `cowctl tenant create`, or check the id |
| 422 | `USAGE_TENANT_REQUIRED` | One node served more tenants in an hour than an all-tenant usage query can hold | Run `cowctl usage --tenant <id>` for each tenant over the same range |
| 404 | `CREDENTIAL_NOT_FOUND` | This tenant has no such credential (wrong `keyId`, or it belongs to another tenant) | `cowctl credential list --tenant T` |
| 409 | `CONFLICT` | The tenant already exists; the hostname to register already belongs to another tenant (also when another tenant took it at the same moment: the change is undone); the hostname to remove is still routed by this tenant's Workers; the tenant is being deleted (no more writes accepted), or was deleted while a credential for it was being created; or another control plane kept writing the same tenant, so the change met another writer's revision 8 times in a row, with jittered pauses (nothing was written) | Change it as the reason says; retry on a concurrency conflict |
| 503 | `DELETION_INCOMPLETE` | Deleting the tenant stopped halfway (for example object storage was temporarily unavailable, or did not remove an object); `reason` says at which step; the tenant stays `deleting` and is not served | Once recovered, `DELETE` again; it continues from where it stopped (every step can run again) |

**Quotas and hostnames**

| HTTP | `code` | Meaning | What to do |
| --- | --- | --- | --- |
| 422 | `QUOTA_EXCEEDED` | Over the tenant's quota; `reason` starts with the quota's name: `workers`, `versionsPerWorker`, `packageBytes`, `assetFiles`, `assetBytes`, `secrets`, `secretBytes`, `hostnames`, `maxWorkerCpuMs`, `maxWorkerMemoryMiB` (a Worker-level limit above what the tenant allows), `defaultLimits` (the tenant's default limits above its own maximum), `durableObjectNamespaces` (a new Durable Object class or database beyond the tenant's namespaces), or `durableObjectBytes` (what its Durable Objects may hold; enforced by the nodes, see section 1). Admission failures do not publish the requested change; a storage quota refusal stops the growing transaction before commit | Delete old versions or old Workers, or ask the administrator to adjust the quota (`cowctl tenant update T --quota name=value`) |
| 413 | `MANIFEST_TOO_LARGE` | The proposed tenant revision or its deletion successor exceeds the encoded limit (8 MiB by default) | Compare attempted bytes and limit in the reason. Remove unused versions, routes or secrets and retry |
| 403 | `HOSTNAME_NOT_OWNED` | The route's hostname is not registered to this tenant; or the route is under the cluster's default host `*` with a path that is neither `/<tenant>` nor under `/<tenant>/` (written as `/<tenant>/`; when the administrator turned path routing under the default host off, every route under `*` that a deployment or a route change lists is refused, one already written included, while the nodes keep serving those written before) | Ask the administrator to register the hostname to the tenant (`cowctl tenant update T --hostname H` with every hostname the tenant keeps: the list given replaces the tenant's), or change the route |

**Deployments, versions and secrets**

| HTTP | `code` | Meaning | What to do |
| --- | --- | --- | --- |
| 422 | `LOAD_FAILED` | The new version's **trial load** failed and nothing was switched (the active version did not change); `category` in the table below | Fix the code and deploy again |
| 503 | `TRIAL_UNAVAILABLE` | No node can do the trial load: none registered, or none could run it -- unreachable, refusing the management token, or unable to get the version, its code or a ready process in time | `cowctl status`; retry once the cluster is ready |
| 422 | `DEPLOYMENT_REFUSED` | The checks before deployment did not pass: a declared secret has no value, the route belongs to another Worker, a Binding's target does not exist (targets are looked up only within the same tenant), the closure exceeds 64 Workers, the version to delete is the active one, and so on | Change it as the reason says; for a missing secret, `cowctl secret put` first |
| 409 | `VERSION_EXISTS` | This version id already has different content (versions are immutable); `cowctl deploy` moves on to the next id by itself, but not for one given with `--version` | Use another version id |
| 409 | `CONFLICT` | Another control plane changed the same tenant at the same time, and the change still met another writer's revision after 9 attempts (8 for a Worker's limits and for deleting a version); or the effective limits of a trial-loaded Worker changed before activation could be committed, which is refused immediately with `activation limits changed during trial load`. Nothing was written | Retry |
| 404 | `WORKER_NOT_FOUND`, `VERSION_NOT_FOUND`, `SECRET_NOT_FOUND` | This tenant has no such Worker (or, to remove it or change its limits or routes, it has no active version) / the version was never uploaded / the secret is not set | Check the names |
| 422 | `SECRET_REFUSED` | The value is not UTF-8, contains NUL or is larger than 5 KiB (5,120 bytes, whatever its size), or deleting it would invalidate the active version (an invalid name -- it must be a JavaScript identifier -- answers `400 INVALID_REQUEST`); also a write that failed for a reason the value (8 bytes or more) would appear in, the reason withheld | Change it as the reason says |
| 413 | `REQUEST_TOO_LARGE` | The SQL JSON body exceeds 1,048,576 bytes, or a tenant, credential or activation body exceeds 65,536 bytes; exact limits are accepted | Send a smaller body |
| 413 | `PACKAGE_TOO_LARGE` | The uploaded bundle is larger than the control plane's own limit (`control.maxUploadBytes`, default 160 MiB: a bundle of exactly that size is accepted; when the tenant's quota is smaller, it reports `QUOTA_EXCEEDED`) | Make it smaller |

**Other**

| HTTP | `code` | Meaning | What to do |
| --- | --- | --- | --- |
| 400 | `INVALID_REQUEST` | The request is not valid (the bundle's format, the tenant's or Worker's name, JSON fields, parameters; an upload without activation whose manifest lists routes or Worker limits, which only an activation writes) | Use `cowctl`; names are lowercase letters, digits and `-`, at most 63 characters |
| 404 | `NOT_FOUND` | No such endpoint | -- |
| 405 | `METHOD_NOT_ALLOWED` | The endpoint exists but the method is wrong; `reason` lists the allowed methods | -- |
| 404 | `NODE_NOT_FOUND` | `/v1/nodes/{node}`: no such node (no live heartbeat in the object store) | `cowctl node list` |
| 503 | `STORAGE_UNAVAILABLE` | The control plane cannot reach object storage, or the store answered with an error. A deployment or activation that may have applied uses `DEPLOYMENT_OUTCOME_UNKNOWN` instead. Other desired-state changes may already have a revision whose publication a later poll completes. Reads need the store as well; nodes keep serving the tenants they already hold | Check the cluster (`docker compose ps`, `docker compose logs storage`); inspect state before retrying a change |
| 503 | `DEPLOYMENT_OUTCOME_UNKNOWN` | The deployment or activation may have been applied, but its write or completion could not be confirmed | Repeat the same package/options with `cowctl deploy --version vN …`, or repeat `cowctl rollback vN`; the same version is safe to resubmit. `cowctl versions` reads a mirror, so an absent entry does not prove failure. Exit status 3 distinguishes this outcome |
| 503 | `LOGS_UNAVAILABLE` | A node's log reader process did not answer: that node's `/__coworkerd/logs` answers it, and `/v1`'s logs answer (200) marks the node `reachable: false` with its problem, which `cowctl logs` prints as unreachable | Retry a little later |
| 500 | `INTERNAL` | An error of the control plane itself; `reason` says what | Report it with the `reason` |

**Trial-load categories** (the `category` of `LOAD_FAILED`):

| `category` | Meaning |
| --- | --- |
| `MISSING_MODULE` | Imports a module the bundle does not have |
| `SYNTAX_ERROR` | A syntax error |
| `TOP_LEVEL_THROW` | The module throws at its top level |
| `TOP_LEVEL_AWAIT` | A top-level `await` that never completes (workerd refuses it while loading) |
| `ENTRYPOINT_MISSING` | No default export (when the Worker has routes, or no named entrypoint serves `fetch`), or a default export without `fetch` |
| `COMPATIBILITY_FLAG` | Imports `node:*` with Node compatibility disabled; enable `nodejs_compat` |
| `UNSUPPORTED_NODE_MODULE` | Node compatibility is enabled (by `nodejs_compat`, `nodejs_compat_v2` or the compatibility date), but the runtime does not provide the named `node:*` module with this version's compatibility settings. See the [Node module list](compat.md#nodejs-modules) |
| `INVALID_MODULE` | A WebAssembly or data module cannot be compiled or decoded |
| `LIMIT_EXCEEDED` | Exceeds the CPU or memory budget while loading (`message` says which): the limits named by this activation, otherwise the current Worker limits, then the tenant default and node setting for unset fields. Set limits on the activating upload or `:activate` within tenant ceilings; a failed trial preserves the previous version and limits |
| `TIMEOUT` | Loading takes more than 5 seconds |
| `LOAD_FAILED` | Anything else (for example the process exiting while loading) |

Trial loads run in the node's **quarantine processes** (sharded by tenant, see `quarantineProcesses` in section 5 of [installing and running](install.md)),
so a new version that crashes a process does not take other tenants' in-flight requests in the ordinary processes with it.

**At conversion** (before anything is uploaded; reported locally by `cowctl deploy`), for example: `Unsupported Wrangler configuration: <entry>` (see the [compatibility scope](compat.md)),
`Wrangler build failed: ...` (wrangler's own build errors, for example esbuild not finding an imported file), `no Wrangler configuration here`; others name what the configuration lacks or exceeds (`main` and `compatibility_date`, the static assets' limits, at most 64 secrets, secret names that collide with `vars` or Bindings).

## 3. Management endpoints (a node's `/__coworkerd/`)

A node needs a management token (compose sets one; without one a node starts only when its configuration says `management.allowWithoutToken: true`, and its endpoints are then open). Everything except `/__coworkerd/ready` and `/__coworkerd/probe` needs `Authorization: Bearer <token>`, otherwise 401
`UNAUTHORIZED`, and the node logs a line `[management] {"event":"unauthorized",...}` (without the token). When the control plane refuses a `/v1` request it likewise logs
`[control] {"event":"unauthorized",...}` (without the credential). The management endpoints also answer `METHOD_NOT_ALLOWED` (405), `NOT_DRAINING` (409, `GET /__coworkerd/drain?wait=1` on a node that is not draining), `ROTATION_REMOVED` (410, drain and upgrade one node at a time), `SERVER_DRAINING` and `RELOAD_UNAVAILABLE` (409, `POST /__coworkerd/reload`), `INVALID_LOG_QUERY` (400) and `LOGS_UNAVAILABLE` (503, `/__coworkerd/logs`). The management token is used by the control plane, the operations tool and operators calling a node; nodes do not use it among themselves (their sessions are signed with the cluster key). It has nothing to do with the `/v1` credentials.

## 4. A database's statements (errors `env.DB` throws)

Budget refusals use HTTP 429 on the internal binding request. The calling Worker receives a D1 error and decides what to return to its own client. Direct HTTP SQL through the control plane does not consume a Worker invocation's budget.

A `d1_databases` Binding speaks D1's protocol, so its errors are D1's: statement failures throw an `Error` whose `message` starts with the D1 prefix, and `error.cause` carries the message alone. `batch()` rejects on any statement failure and rolls the whole batch back. `exec()` stops at its first failing line and keeps earlier successful lines.

| `message` | Meaning | What to do |
| --- | --- | --- |
| `D1_ERROR: <SQLite's message>` | The statement itself failed: a table that does not exist, a constraint, a type | Fix the statement |
| `D1_ERROR: D1_QUERY_BUDGET_EXHAUSTED: ...` | The invocation used its D1 allowance across its bindings. A batch counts once. The refused request does not reach the database | Make fewer database requests in this invocation |
| `D1_ERROR: SUBREQUEST_BUDGET_EXHAUSTED: ...` | The invocation has no subrequests left. The refused request does not reach the database | Make fewer subrequests in this invocation |
| `D1_ERROR: OVERLOADED: The durable process refused the call before it started. The operation did not execute and can be retried.` | The threaded child refused the database request before it ran. Native D1 carries the same text without `D1_ERROR:` in `error.cause.message`. `exec()` carries it inside `D1_EXEC_ERROR` and no line ran | Retry when capacity is available |
| `D1_ERROR: OVERLOADED: …` | A threaded SQL transaction exceeded the durable process's shared SQLite heap headroom and rolled back. A failing `exec()` line keeps the earlier confirmed lines | Retry an atomic query or batch when capacity is available |
| `D1_ERROR: SQL_LIMIT_EXCEEDED: …` | The database reached its SQL budget. A query or batch has a 30-second wall deadline | Split the work into smaller requests |
| `D1_ERROR: D1_RESULT_TOO_LARGE: query response exceeds 7340032 bytes; use LIMIT to fetch results in smaller batches` | The complete UTF-8 JSON reply exceeds 7 MiB, including columns, `meta`, all array entries and framing, and expanded BLOB number arrays | Fetch smaller batches with `LIMIT`; a single `/query` object, an array `/query` and `batch()` all roll back their writes |
| `D1_ERROR: SQL_MEMORY_LIMIT_EXCEEDED: …` | The statement reached its database's SQLite heap budget and the transaction rolled back. A failing `exec()` line carries the code inside `D1_EXEC_ERROR` | Reduce the amount of data each statement sorts or processes |
| `D1_ERROR: SQL_TRANSACTION_TOO_LARGE: …` | The transaction exceeds the recoverable WAL record capacity and rolls back. A failing `exec()` line carries this code inside its `D1_EXEC_ERROR` and earlier confirmed lines stay committed | Split the work into smaller transactions |
| `D1_ERROR: SQL_SPILL_LIMIT_EXCEEDED: …` | The database or durable process disk spill budget was exceeded and the transaction rolled back. A failing `exec()` line carries this code inside its `D1_EXEC_ERROR` and earlier confirmed lines stay committed | Reduce the work in one transaction or query |
| `D1_ERROR: DO_OBJECT_TOO_LARGE: ...` | The write would take the database past 10 GiB (section 1); the statement is not durable, and reads go on | Delete rows, or ask the administrator to raise the object limit; transactions that do not grow the database remain permitted |
| `D1_ERROR: QUOTA_EXCEEDED: ...` | The tenant's Durable Objects already hold more than `durableObjectBytes` (section 1) | Delete data, or ask for a larger quota; transactions that do not grow the database remain permitted |
| `D1_ERROR: STORAGE_UNAVAILABLE: ...` | The write could not be made durable: no peer confirmed it in time, or the object store is out of reach. A commit can survive a confirmation failure | Check state or use an application operation ID before retrying |
| `D1_EXEC_ERROR: Error in line N: <line>: ...` | One line of `exec()` failed; earlier successful lines remain applied and later lines were not run (`exec` is not a transaction) | Fix that line |
| `D1_TYPE_ERROR: Type 'x' not supported for value 'y'` | `bind()` was given a value that is not a number, a string, a boolean, `null`, an `ArrayBuffer` or a byte array | Convert it first |
| `D1_COLUMN_NOTFOUND: Column not found (c)` | `first("c")` on a row without that column | Check the statement's columns |
| `D1_ERROR: the D1 Sessions API is not supported on this platform` | `withSession()`; `dump()` and `query()` answer the same way | Not in this release |

The HTTP SQL interface (`POST /v1/tenants/{t}/databases/{d}/query`) sends the control plane's request through any node to the database's shard owner and answers the same shapes as the object does:
`{"success":true,"results":[...],"meta":{...}}`, or `{"success":false,"error":"..."}` for a statement that failed, and
the control plane's own `{"code","reason"}` when the database does not exist (`404 NOT_FOUND`) or no node serves it
(`503 STORAGE_UNAVAILABLE`). An internal object reply larger than 8 MiB returns `502 RESPONSE_TOO_LARGE`
(the object's response exceeds the node's 8,388,608-byte limit); it may have executed and is not replayed. This node
buffer also serves alarms: an overflow is reported as unavailable, never parsed as a partial alarm result. Node statuses and bodies pass through, including 200 with `success:false`, 413, 422 and 503. A dispatch refusal returns its original code and body without waiting for the rejected request body to be consumed. Another member is tried only if connection establishment failed, or a node refused with `PEER_UNAVAILABLE`, `SERVER_DRAINING`, `DO_UNAVAILABLE`, `DO_OWNER_EXPIRED`, `DO_OWNER_DRAINING` or `DO_SHARD_EPOCH_MISMATCH` before execution. A lost reply after connecting returns `503 RESULT_UNCERTAIN` without replay. The JavaScript binding preserves the platform error prefix.

An explicit capacity refusal from the threaded durable child reaches HTTP SQL as `503 OVERLOADED` with
`dispatched: false` and `retryable: true`. The control plane returns it to the caller, who can retry the whole request.

For `D1_RESULT_TOO_LARGE`, HTTP SQL returns **200** with `success:false` and the error text starting at
`D1_RESULT_TOO_LARGE:`; an array request contains one failure object. No partial result is returned. The SQL Worker
stops encoding later rows, consumes the remaining cursor and leaves the object usable without a reset. Draining has
no separate time limit, and the 7 MiB reply cap is not a process-memory limit. Single `/query` objects and
array `/query` requests both roll back. `env.DB.exec()` wraps a failure as `D1_EXEC_ERROR: Error in line N: ...` and keeps
earlier successful lines, as with its other statement errors. See [result size](databases.md#result-size).

## 4b. Method calls on a Binding (errors `env.SVC.method()` and `stub.method()` throw)

A method call on a Service Binding or on a Durable Object stub is a call of the tree like a `fetch` through the same
Binding, so the same things can refuse it -- but there is no response to read the code from: the call **throws**. The
platform's code is the start of the error's `message` and its `code` property. The runtime sets `.code` from a
platform exception marker, consistently for Binding calls, getters and calls on capabilities the target returned.
An exception the target's own code threw arrives with its message; a leading `UPPER_CASE:` in that message does
not cause the runtime to add `.code`.

| `message` | `code` | Meaning | What to do |
| --- | --- | --- | --- |
| whatever the method threw | absent unless the application supplied it | The target's code threw: the instance remains available; an uppercase message prefix alone does not add `.code` | The caller's own business |
| `SUBREQUEST_BUDGET_EXHAUSTED: ...` | `SUBREQUEST_BUDGET_EXHAUSTED` | The caller has no subrequests left. A method call draws from the same balance as a `fetch` through the Binding | Make fewer subrequests in this invocation |
| `BINDING_HOP_LIMIT: ...` | `BINDING_HOP_LIMIT` | The call would exceed the nested Worker call limit | Shorten the chain |
| `LEASE_EXPIRED: ...` | `LEASE_EXPIRED` | The call tree's deadline has passed -- for a capability the target returned, this is also what a call on it answers once the tree that made it is over | Make the call within the tree that opened it |
| `CPU_LIMIT_EXCEEDED: ...`, `MEMORY_LIMIT_EXCEEDED: ...` | the same | A limit ended the method, as it would a request (section 1) | Do less per call |
| `VERSION_UNAVAILABLE: ...`, `VERSION_PIN_MISMATCH: ...` | the same | The deployment changed during the call (section 1) | Retry |
| `DO_HOP_LIMIT: ...`, `DO_OWNER_EXPIRED: ...`, `DO_SHARD_EPOCH_MISMATCH: ...`, `DO_RECOVERING: ...` | the same | The object could not be reached or run, as for a `fetch` to it (section 1) | As in section 1 |
| `OVERLOADED: {…}` | `OVERLOADED` | When the threaded child explicitly refuses admission or cannot reserve the cold copy, the JSON in the message contains `dispatched: false` and `retryable: true`. The object never ran the method | Retry when capacity is available |
| `Network connection lost.` and the like | absent | The node that ran the target went away while the caller still held one of its capabilities | Retry; the call tree is over |

A value a method sends or returns is at most 32 MiB serialized (workerd's own limit), and a value that is not
serializable (a `Request`, a `WebSocket`, a class instance that is not an `RpcTarget`) fails the call with the message
workerd gives it.

## 5. Outgoing requests of tenant code (errors `fetch` throws)

Tenant code's `fetch()` goes out through the egress service of the node it runs on ([installing and running](install.md), section 11). When the node refuses the destination or cannot connect to it, `fetch` **throws** an `Error`
(it does not return a response) whose `message` starts with the error code followed only by the rule's name or the failure's category, without any internal details (addresses, ports, names within the cluster):

```js
try { await fetch("http://10.0.0.5/"); }
catch (error) { error.message; }     // "EGRESS_DENIED: private-network"
```

An attempted fetch that reaches the node's egress service and gets `EGRESS_DENIED` costs one subrequest.

| `message` | Meaning | What to do |
| --- | --- | --- |
| `EGRESS_DENIED: cluster` | The destination is one of the cluster's own addresses: a node, a peer, object storage, the control plane (it registers its addresses in object storage; others in `egress.clusterAddresses`), on any port. Also every private address on port 8930 or 8934, the default ports of the nodes | Cannot be allowed. A service of your own on one of these two ports has to move to another port |
| `EGRESS_DENIED: loopback`, `link-local`, `metadata`, `unspecified`, `reserved` | Loopback, link-local, the clouds' metadata addresses (169.254.169.254 and others), `0.0.0.0`, reserved and multicast addresses | Cannot be allowed |
| `EGRESS_DENIED: private-network` | An internal address (RFC 1918, 100.64/10, 198.18/15, IPv6 ULA `fc00::/7` and site-local `fec0::/10`; the clouds' metadata addresses among them, such as 100.100.100.200 and fd00:ec2::254, are `metadata`, which nothing opens) | The administrator sets `egress.privateNetwork` on the tenant record; for a forwarding policy, grant it to the controlled policy tenant |
| `EGRESS_DENIED: port` | The default policy `public` allows only ports 80 and 443 of public addresses | Use the configured public ports, or an administrator-approved policy tenant with a private-network grant |
| `EGRESS_DENIED: default-deny` | The direct default policy is `deny` and the sending tenant has no private-network grant | The administrator allows it |
| `EGRESS_DENIED: egress-off` | The node runs with `egress.mode` `off`: tenant code has no outgoing network | The administrator turns egress on |
| `EGRESS_DENIED: concurrency-limit`, `rate-limit` | This tenant reached its configured limit on outgoing requests in flight or request starts per second on this node. Both limits default to off | Retry a little later, or ask the administrator to raise the limit |
| `EGRESS_DENIED: scheme`, `url` | A destination the policy point cannot take: not `http`/`https`, or an invalid URL, such as one without a host. A scheme other than `http`/`https` usually never reaches the node -- `fetch` throws `TypeError: Fetch API cannot load` itself --, and a user name and password in the URL are dropped by `fetch`, so the request goes out without them | -- |
| `EGRESS_FAILED: dns` | The node cannot resolve this name | Check the name |
| `EGRESS_FAILED: connect`, `tls`, `timeout`, `protocol` | Cannot connect, the TLS handshake or the certificate check failed, a timeout (30 seconds by default), the other side's answer is not valid HTTP | Check the destination; certificates are verified by the node against the system's root certificates |
| `EGRESS_FAILED: outbound-unavailable` | A running Worker's `fetch()` finds an inactive or deleted policy target or a missing entrypoint. If the node cannot prepare the required outbound entry before the caller starts, the request returns HTTP 503 `WORKER_INVALID` with `dispatched: false`. Neither Worker runs in that case. | Check the [outbound policy](../egress-and-auth.md#failures-and-policy-changes), its active version, entrypoint, bindings and secrets. Neither failure allows direct egress. |
| `EGRESS_FAILED: outbound-limit` | The policy or its local admission reached a resource limit | Check policy CPU/memory/budget and the admitting node's capacity |
| `EGRESS_FAILED: outbound-error` | The policy handler failed | Check the policy Worker's logs; an ordinary HTTP 403 returned by the policy remains a response |
| `SUBREQUEST_BUDGET_EXHAUSTED: ...` | The caller has no subrequests left | Make fewer subrequests in this invocation |
| `LEASE_EXPIRED: ...` | The outgoing fetch has no live calling invocation | Make the call while the invocation is live |

**TCP connections.** `connect()` from `cloudflare:sockets`, `node:net` and `node:tls` go through the same service. A
connection that is refused or fails gives an error with the code in brackets, such as `(EGRESS_DENIED: port)`. In `node:net`
an unknown name gives `ENOTFOUND` and a target that does not listen gives `ECONNREFUSED`. A refused `connect()` costs one
subrequest too. These codes differ from `fetch()`:

| In the error | Meaning | What to do |
| --- | --- | --- |
| `EGRESS_DENIED: port` | The port is not open for this kind of address. By default no port is. Port 25 never is | The administrator adds it to `egress.tcpPublicPorts` or `egress.tcpPrivatePorts` on every node ([installing and running](install.md#outbound-tcp)) |
| `EGRESS_DENIED: private-network` | A private address, and the tenant has no private network grant | The administrator grants it. The port has to be in `egress.tcpPrivatePorts` as well |
| `EGRESS_DENIED: outbound-worker` | The tenant has an outbound Worker attached | Not possible in this version |
| `EGRESS_DENIED: cluster` | As for `fetch()`, on the ports that the nodes really use. The port between the nodes is closed at every address | Cannot be allowed |
| `EGRESS_DENIED: cluster-name-unresolved` | The node cannot resolve a name of the cluster, so the target could be the cluster itself | The administrator checks the names ([installing and running](install.md#outbound-tcp)). It works again when they resolve |
| `EGRESS_DENIED: tenant-deleted` | The tenant is deleted, and one of its calls is still running | -- |
| `EGRESS_DENIED: concurrency-limit`, `rate-limit` | The tenant has 256 connections open on this node, or opened more than 100 in a second (the defaults) | Close connections, or ask the administrator to raise the limit |
| `TLS: <reason>` | The connection was made and the TLS handshake failed | See the reasons in [outbound TCP](outbound-tcp.md#if-tls-fails) |

An open connection breaks when the node learns that the tenant is deleted, that its private network grant is withdrawn, that
an outbound Worker is attached, or that the target has become an address of the cluster. This holds for raw TCP connections
only: a call that is already running [keeps the grant for `fetch()`](outbound-tcp.md#take-the-grant-back). A deletion
is the exception from 0.7.18: it ends the call itself.

**A node that does not start** with `the entry "..." of egress.clusterAddresses or COWORKERD_EGRESS_CLUSTER_ADDRESSES is not
valid` has a wrong entry in that list. Two kinds of them worked in 0.7.3, in `egress.clusterAddresses` of the configuration
file: a host with a wrong port, such as `node2.example:89340`, `node2.example:` or `10.0.0.5:`, and a name whose last part is
a number, such as `storage.01` or `rack.7:9000`. For such a name, list its address ([installing and
running](install.md#the-clusters-own-addresses)). With the image, the entry can also come from `COWORKERD_CONTROL_ADDRESS`.

Redirects are followed by `fetch` itself, and each hop is checked again: a public address redirecting to an internal one is refused just the same. Every request the node's egress service handles (allowed, refused, failed) has a line in the node log -- with `egress.mode` `off` the runtime refuses without the node and no line is written --
`[egress] {"tenant","workerId","host","port","address","result","rule","status","requestBytes","responseBytes","durationMs",...}`,
not counted against the tenant's log quota; refusals for concurrency and rate are logged at most once per second per tenant (with the number of lines left out meanwhile), and the counts miss none.

## 8. Durable confirmation is not a rollback guarantee

A pre-commit refusal rolls back that transaction. A SQL statement may have run.
Earlier transactions, writes in another facet and external effects can already have succeeded.

If the owner cannot confirm a committed write in time, it can still appear in recovered
history. A lost reply can even hide a confirmed write. Neither a timeout nor a broken RPC
capability proves that a method did not run. Treat `RESULT_UNCERTAIN` and ambiguous
`STORAGE_UNAVAILABLE` responses as uncertain. Generate one idempotency key per operation.
Store it and the result atomically with the change, and reuse the key for retries.

Alarm handlers can run again after takeover. WebSocket clients reconnect after process or
node exit. RPC platform codes survive in the exception's message and `.code`, including
getters and returned capabilities. See [ownership changes](durable-objects.md#7-when-ownership-changes)
for takeover waits and the risk of losing the only disk before upload.
