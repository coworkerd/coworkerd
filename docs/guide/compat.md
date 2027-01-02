# Coworkerd compatibility scope: which features of a wrangler project work

> For release 0.7.20. See the release notes for changes from 0.7.19. Compiled from [compatibility with Cloudflare Workers](https://github.com/coworkerd/coworkerd/blob/main/docs/compatibility.md).
> `cowctl deploy` uses wrangler to read the configuration and build the project, then converts it into a Coworkerd code bundle; unsupported configuration keys are listed together at conversion and refused -- rule files in the asset directory after the build, compatibility dates and flags at upload --, never silently ignored.

## 1. What works

| wrangler configuration / feature | Notes |
| --- | --- |
| `name`, `main` | The Worker name (the name within the tenant, full name `tenant/name`; lowercase letters, digits and `-`, at most 63 characters) and the main module; `main` may be TypeScript, built by wrangler |
| `compatibility_date` | Carried by each version; may not be later than the bundled kernel table limit (`v1.20261203.1`, 2026-12-17), or the UTC date on the day of upload. From 2026-11-17 a Worker loads on the new module registry (section 3) |
| `compatibility_flags` | The non-experimental flags this workerd knows, including `nodejs_compat`; the platform always turns on `enable_request_signal`, and `disable_request_signal` is refused |
| `limits.cpu_ms`, `limits.subrequests` | CPU milliseconds for the Worker on activation, and subrequests per invocation in the version definition; other `limits` keys are refused |
| `vars` | Plain-text and JSON environment variables, part of the version definition; at most 64, each at most 5 KiB |
| Secrets | Names come from the project's `.dev.vars.example` (only the names are read) or `deploy --secret NAME`; values are set with `cowctl secret put`, stored in the cluster, and read in the Worker as `env.NAME`; at most 64, each at most 5 KiB of UTF-8 text without NUL. `cowctl` never reads `.dev.vars` or `.env` and never publishes them; a project with its own wrangler builds in place, where a wrangler too old for `--env-file`, or the project's own build command, can still read them; wrangler's own `secrets` key (`secrets.required`) is refused at conversion (section 2) |
| `services` (Service Binding, optionally with `entrypoint`) | Points to another Worker of **the same tenant** (`service` is the name within the tenant), and can run on another node; `fetch` and JS RPC (`env.SVC.method(args)` on a `WorkerEntrypoint` class, with Cloudflare's serializable types, streams and `RpcTarget`s); Bindings across tenants are not supported |
| `assets` | Static assets: `directory`, `not_found_handling` (`none`, `404-page`, `single-page-application`), `binding` (`env.ASSETS.fetch()`), `run_worker_first` (`true` or path rules); `html_handling` accepts only the default value |
| `d1_databases` | `binding` and `database_name` select a database created with `cowctl d1 create`; `database_id` is accepted and ignored. [Database guide](databases.md) |
| Build-related: `build` (`command`, `cwd`, `watch_dir`), `base_dir`, `rules`, `no_bundle`, `find_additional_modules`, `preserve_file_names`, `minify`, `tsconfig`, `jsx_factory`, `jsx_fragment`, `alias`, `define`, `keep_names`, `upload_source_maps`, `send_metrics`, `$schema` | Take part in the build as wrangler means them, except that `send_metrics` and `$schema` change nothing (`cowctl` runs wrangler with metrics off) and source maps are never uploaded (`upload_source_maps` has no effect: the adapter drops wrangler's `.map` output) |
| Module types | ES modules, CommonJS, text, binary data and WebAssembly (wrangler's module rules); JSON a Worker imports is bundled into its JavaScript by wrangler |
| Tenant outbound policy | Administrator-attached Worker around ordinary and Durable Object global `fetch()`, including WebSockets. Parameters are per invocation; existing Service Bindings and database channels stay separate. This does not add Cloudflare dispatch namespaces or caller-selected outbound arguments |
| Entry points | A default export of an object with `fetch`, or a class extending `WorkerEntrypoint`; a named entry point (the `entrypoint` of a Service Binding) serves `fetch` and the class's methods. A plain object entry point has `fetch` only |
| HTTP event duration | A connected HTTP client can receive a streamed response of any duration. The Worker's CPU limit still applies. A TCP write-side shutdown ends the exchange once the Worker has read the body. A client that still needs the response must keep both sides open. If an unread body hides the shutdown, a reset or TCP keepalive detects the disconnect. |
| `ctx.waitUntil` | After the response completes or ingress observes a disconnect, registered work and its Binding calls share one 30-second drain. A Worker called through a Binding has at most 30 seconds after its own response. After a client leaves, code that ignores `request.signal` can keep running for up to 30 seconds while `waitUntil` work is alive. |
| Durable Object alarms | Each alarm attempt has a 15-minute wall limit. After six failed retries the owner keeps trying with longer delays. The handler sees `retryCount` capped at 6. |
| `import { env } from "cloudflare:workers"` at the module's top level | Gets the variables and secrets |
| Inbound WebSocket | A `fetch` handler answers an upgrade with `new Response(null, { status: 101, webSocket })`: the client end of a `WebSocketPair` whose other end the Worker accepted, or a WebSocket it opened with `fetch()` (outgoing, through the node's egress); text and binary messages up to 32 MiB and close frames with their code and reason pass both ways, and the subprotocol the Worker names (`Sec-WebSocket-Protocol`) reaches the client; section 3 has the limits |
| `durable_objects`, `migrations` | `durable_objects.bindings` -- `name` and `class_name`, with a `script_name` only when it names the Worker itself (a class of another Worker is refused) -- and `migrations`, applied in order: `new_sqlite_classes` and `new_classes` (both declare a SQLite class), `renamed_classes`, `deleted_classes`, `tag`; `transferred_classes` is refused. `env.NAME` is the class's namespace: `idFromName`, `newUniqueId`, `idFromString`, `get`, `getByName`; a stub has `fetch`, WebSocket upgrades included, and the class has `ctx.storage.sql`, the key-value methods and transactions. An object runs on the node that owns its shard, wherever its call comes from, and keeps its data on that node's disk; after another node takes the shard over, the object is rebuilt from its snapshot, log segments and surviving peer tail; section 3 has the differences |

The control plane and nodes compare version dates with their own current UTC date. With clocks advancing normally,
a definition accepted today remains acceptable on later days. Keep both clocks synchronized with NTP: a node whose
clock is more than a day behind the control plane can reject a definition the control plane has accepted.

The [0.6.2 compatibility changes](../releases/0.6.2.md) describe the new WebSocket and SQL cursor APIs,
Brotli compression streams, structured-cloned timing details, and the optional WebSocket URL and fetch error flags.
The kernel's `udp_ingress` flag does not add UDP ingress to Coworkerd: the platform routes HTTP and WebSockets.

**Accepted, ignored, with a notice** (Cloudflare's own platform settings, which do not change what the code does): `observability`, `placement`, `workers_dev`, `preview_urls`,
and entries with empty values (`[]`, `{}` and the like, which build tools often write). In a configuration redirected by a build tool such as a Vite plugin, fields wrangler computes itself and fields equal to their defaults are ignored as well.

## 2. What does not work (refused at conversion, with the entries named)

| Category | Configuration entries |
| --- | --- |
| Stateful and cloud services (this release does not provide them; DO and D1 are supported as in section 1) | `kv_namespaces`, `r2_buckets`, `queues`, `hyperdrive`, `vectorize`, `ai`, `workflows`, `analytics_engine_datasets`, `browser`, `containers`, `dispatch_namespaces`, `send_email`, `mtls_certificates` and others |
| Ecosystem features not done yet | Scheduled triggers (`triggers`), Tail Workers, email handlers (`email()` is never called) |
| Cloudflare's routing and environments | `routes`, `route`, `env` (Coworkerd's routes are decided by `cowctl deploy --route`: a hostname the administrator registered to the tenant, or `/<tenant>/...` under the cluster's default host) |
| Rule files among static assets | `_redirects` and `_headers` with rules |
| Other | Any top-level key not in section 1, and nested keys the adapter does not map (a `services` entry's other than `binding`, `service` and `entrypoint`, a `limits` key other than `subrequests` and `cpu_ms`, a `build` key other than `command`, `cwd` and `watch_dir`, an `assets` key not in section 1, a `durable_objects` key other than `bindings` and a Binding's other than `name`, `class_name` and `script_name`, a migration's other than those in section 1); non-default values of `assets.html_handling` |

CPU and memory limits are Worker properties in Coworkerd. An activating deploy that names them replaces both
fields; a deploy without them and a rollback keep the current values. Wrangler `limits.cpu_ms` maps to
`workers[].limits.cpuMs`; `cowctl deploy --memory-mib N` supplies memory MiB. Unset fields inherit tenant and node
defaults. A deploy with only Wrangler `limits.cpu_ms` resets any previously set Worker memory limit to inheritance;
`--memory-mib` alone likewise resets CPU. `cowctl deploy --no-activate` refuses projects that name `limits.cpu_ms`:
to stage such a project, upload through the API with the Worker-level limits object omitted, then name the limits
on `:activate`. `cowctl rollback` names no limits and keeps the current ones.
Cloudflare documents [`limits.cpu_ms` in Wrangler configuration](https://developers.cloudflare.com/workers/wrangler/configuration/#limits)
and [128 MB per isolate](https://developers.cloudflare.com/workers/platform/limits/#memory).
These references do not establish what a Cloudflare rollback does to the CPU setting; no rollback equivalence is claimed.

## 3. Where behaviour differs from Cloudflare

| Item | This platform | Cloudflare |
| --- | --- | --- |
| Code that fails to load | Trial-loaded **at deployment**: missing modules, syntax errors, throwing at the top level, a missing entry point, compatibility flags and exceeding limits while loading are all refused at deployment, and the active version does not change | Refused at upload |
| Load failures that appear only at run time | Usually an explicit refusal before execution, 503 `LOAD_FAILED`, from the load check a node makes before a version's first call in a process (see [error codes](errors.md)); a load that fails between two checks fails inside the call (`RESULT_UNCERTAIN`, or the limit's code) | -- |
| Module registry | Selected by the date and flags, as on Cloudflare: the new registry from `compatibility_date` 2026-11-17 or with `new_module_registry` on an earlier date, the legacy registry before that date or with `legacy_module_registry` on a later one. On the new registry a module's `import.meta.url` is `file:///bundle/` followed by the module's name, module specifiers are URLs (a query string makes a separate instance of a module), a module that is not there fails with `Module not found:` and its URL, and a dynamic `import()` runs under the calling request's CPU limit. On either registry `/bundle` holds the files of the Worker's modules, read-only; each isolate of a Worker has its own registry, and there is no compile cache | The same selection and read-only `/bundle` |
| `request.cf` | Coworkerd's call metadata (`nodeId`: the node running it, `workerId`: the full name `tenant/Worker`, `versionId`, `invocationId` and others), without geographic information. `serverId`, the field's earlier name, is a deprecated alias of `nodeId` (the same value), removed in 1.0 | Geography, TLS and other information |
| `ctx.props` | The platform uses it to pass Bindings; tenants cannot pass their own props through a Binding | Available |
| Static assets | Where `html_handling` would redirect, the content is returned directly (no 307/308); no compression; no Range; the route prefix is not removed from asset paths | Redirects, compression, Range |
| Bundle size | Code modules at most 10 MiB in total (**uncompressed**); assets at most 20,000 files, 25 MiB each, 100 MiB in total; the tenant's quotas (`packageBytes`, `assetFiles`, `assetBytes`) can be smaller | Counted compressed |
| Subrequests per invocation | 10,000 by default. Set Wrangler `limits.subrequests` from 1 to 10,000,000. A tenant can have a smaller default. Service Bindings, Durable Object calls, D1 binding requests, outgoing fetch hops and `connect()` calls count. Each callee starts with its own allowance. Coworkerd bounds the depth at eight nested Worker calls. The number of invocations in the tree has no separate ceiling | Cloudflare counts Binding requests and limits a request to 32 Worker invocations |
| D1 requests per invocation | 1,000 across all D1 bindings by default. A tenant can have a smaller default. A batch counts once. | 1,000 paid, 50 free |
| CPU per request | 30,000 ms for stateless requests, configurable per Worker up to 300,000 ms; 200 ms for durable events (the node's configuration; beyond it: 503 `CPU_LIMIT_EXCEEDED`). Worker-level limits are set through `/v1` and applied by the nodes per Worker, within the tenant's quota ([installing and running](install.md), end of section 5); Wrangler `limits.cpu_ms` sets this Worker property on an activating deploy | Set per Worker in the wrangler configuration (`limits.cpu_ms`) |
| Memory per isolate | 128 MiB (the node's configuration; beyond it: 503 `MEMORY_LIMIT_EXCEEDED`); Worker-level limits as above, also set by `cowctl deploy --memory-mib N` | 128 MB |
| Logs | `cowctl logs`: lines arrive as they are written; quotas are per **tenant**, each tenant keeps the latest 1 MiB on each node, at most 100 lines per second (the administrator can adjust both per tenant), 4 KiB per line (longer lines are cut), 256 KiB per event -- a request, or a WebSocket message -- (beyond it the event's lines are cut, with one warning line); lines over the per-second rate are counted as `[dropped]` and the buffer keeps the newest lines | Workers Logs, Tail |
| WebSocket connections | One connection is one request: each message runs with the request's limits (30,000 ms of CPU by default, 128 MiB) and refills the subrequest and D1 budgets when each message is delivered, and a CPU or memory failure closes the connection with `1011` and `CPU_LIMIT_EXCEEDED` or `MEMORY_LIMIT_EXCEEDED`; compression is disabled; the threaded Durable Object idle deadlines are below; a draining node, or a process being replaced, closes its connections with `1001` (the client reconnects); all tenants share the [descriptor-based WebSocket ceiling](install.md#inbound-websocket-capacity) at the node holding the client connection (`503 WEBSOCKET_NODE_CAPACITY` at capacity); usage counts the connection as one request and its CPU as its messages run; its log lines reach `cowctl logs` as each message runs, at most 256 KiB a message | -- |
| Durable Objects | One owner per shard in the cluster: the node that owns an object's shard runs the object, in its durable process, and keeps its SQLite database on its disk; the other nodes send it the object's calls. The open term fixes which partners flush commits to disk. A term without partners can confirm on the owner's disk alone. A new owner reads verified per-database snapshots and logs on demand. Hibernatable WebSockets (`ctx.acceptWebSocket` with the `webSocket*` handlers, `getWebSockets`, `getTags`, `setWebSocketAutoResponse`) and alarms (`setAlarm`, `getAlarm`, `deleteAlarm`, `alarm(alarmInfo)`, retried with Cloudflare's backoff) are there, and a durable process targets `durableObjects.residentObjects` (4096) resident object trees, protecting active trees, evicting the least recently used while their connections stay up. A stub has the class's own public methods (`stub.method(args)`) as well as `fetch`; no `jurisdiction`; a class's `env` has the version's variables, secrets, Durable Object Bindings and databases, not its Service Bindings. An exception the class throws leaves the object as it is (the caller's `fetch()` answers `500 EXECUTION_FAILED` with the message); a request over a limit resets it -- `503` with `CPU_LIMIT_EXCEEDED` or `MEMORY_LIMIT_EXCEEDED` -- and its facets, and the next request constructs the tree again from confirmed storage. A write that would take an object past 10 GiB answers `413 DO_OBJECT_TOO_LARGE`, one past the tenant's `durableObjectBytes` `422 QUOTA_EXCEEDED`; reads go on in both cases. An object's calls to objects draw from its current invocation's budget, with at most eight object-to-object hops (`508 DO_HOP_LIMIT`). `idFromString` accepts any 64 lowercase hexadecimal digits. Log lines arrive as they are written, 256 KiB an event (a request to the object, or a message of one of its connections) | An exception thrown to the caller; a limit resets one object |
| `d1_databases` | A database is one Durable Object of the platform's own SQL Worker class: `cowctl d1 create <name>`, then `d1_databases = [{ binding = "DB", database_name = "<name>" }]`. `env.DB` is D1's API over D1's own protocol -- `prepare().bind().run()`, `all()`, `first(column?)`, `raw({columnNames})`, `batch()`, `exec()`, D1's `meta` and its error prefixes -- and `POST /v1/tenants/{t}/databases/{d}/query` is the same protocol over HTTP ([databases](databases.md)). A `database_id` is accepted and ignored: a database is named within its tenant. `cowctl d1 migrations create/list/apply` runs top-level SQL files, one file and ledger row per transaction; `migrations_dir`/`migrations_table` are supported, while migration commands reject `migrations_pattern` and subdirectory layouts. `cowctl d1 execute --file` imports UTF-8 SQL through atomic chunks, with confirmed byte offsets and no replay after an uncertain reply. BLOB parameters accept ArrayBuffer/views/byte arrays and return number arrays; malformed arrays/objects are refused with D1_TYPE_ERROR. Bound binary values stored as text by 0.5.0–0.5.6 are not automatically repaired. One database holds at most 10 GiB | In-place restore, read replicas, the Sessions API |
| Throwing after `passThroughOnException` | The request is sent on to its own URL through the node's egress (a refusal there answers `500`; with egress off the policy point refuses it, `EGRESS_DENIED: egress-off`, and the request answers `500` as well) | Falls back to the origin |

### Node.js modules

With `nodejs_compat` and `compatibility_date = "2026-11-17"`, the following imports load on both
the legacy and new module registries. The cluster test checks this list against the runtime's
own builtin inventory. Compatibility dates and flags can change which modules are available.

```text
node:_http_agent node:_http_client node:_http_common node:_http_incoming node:_http_outgoing node:_http_server
node:_stream_duplex node:_stream_passthrough node:_stream_readable node:_stream_transform node:_stream_wrap node:_stream_writable
node:_tls_common node:_tls_wrap node:assert node:assert/strict node:async_hooks node:buffer node:child_process node:cluster
node:console node:constants node:crypto node:dgram node:diagnostics_channel node:dns node:dns/promises node:domain
node:events node:fs node:fs/promises node:http node:http2 node:https node:inspector node:inspector/promises node:module
node:net node:os node:path node:path/posix node:path/win32 node:perf_hooks node:process node:punycode node:querystring
node:readline node:readline/promises node:repl node:sqlite node:stream node:stream/consumers node:stream/promises node:stream/web
node:string_decoder node:sys node:test node:timers node:timers/promises node:tls node:trace_events node:tty node:url
node:util node:util/types node:v8 node:vm node:wasi node:worker_threads node:zlib
```

An import that loads does not mean every exported operation works. For example, importing
`node:child_process` does not let a Worker start host processes: `spawn()` throws synchronously
with code `ERR_METHOD_NOT_IMPLEMENTED` and message `The child_process.spawn method is not implemented`.
The runtime's
`module.builtinModules` inventory alone does not establish that each entry imports.

**Outbound TCP is closed until the operator opens a port.** `connect()` from `cloudflare:sockets`,
`net.connect()` and `tls.connect()` open connections from Workers and Durable Objects, plain or with TLS.
Without an open port every connection fails with `EGRESS_DENIED: port`. A private address also needs the
tenant's private network grant. Port 25 is always refused, and so is every connection of a tenant with an
outbound Worker attached. One `connect()` counts as one subrequest. See [outbound TCP](outbound-tcp.md) for
an example, and the [0.7.4 release notes](../releases/0.7.4.md) for the clients that were tried.

On the legacy registry, `import.meta.url` is absent. On the new registry it is `file:///bundle/`
followed by the module's name. `createRequire()` returns a builtin's CommonJS default export,
not its ES module namespace; this is checked for `node:buffer` and `node:stream` on both registries.
Use `node:` imports in bundles, and give `createRequire()` an explicit file URL fallback when
the same code must work on either registry:

```js
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url ?? 'file:///bundle/index.js');
const { Buffer } = require('node:buffer');
```

## 4. Projects that were verified

Of the 41 official templates (`cloudflare/templates`, pinned commit `dfdf1409`), 3 convert directly with their configuration as it is, and 11 in total after running the template's own build first;
324 requests on 13 sites (6 of these templates and 7 test sites) compared with `wrangler dev` showed no difference besides the declared one: 68 answers where `wrangler dev` redirects (307) come back directly with the same content; `x402-proxy-template` takes its secret's name from `.dev.vars.example`, and with a value set by the operations tool's `secret put` it verified a JWT signed with that value on each of three nodes. The release package's `examples/`
holds two of them: `email-routing-template` and `x402-proxy-template`. The other templates fail to convert because of the entries in section 2 (stateful services most of all) or build problems of the templates themselves.

The [Durable Object guide](durable-objects.md) shows migrations, IDs, fetch, methods, WebSockets and alarms. A class's env contains variables, secrets, DO and D1 bindings, without Service Bindings. Each object-to-object call costs the calling event one subrequest when it has an active allowance. The callee has its own allowance and inherits a live HTTP or alarm lease when available. Other object-to-object calls start a bounded tree. Both paths allow up to eight hops. Permanent loss of every holder before upload can lose confirmed data. An outage can extend the usual 30-second upload interval. After takeover, shard locators and alarm hints let the owner find cold objects without client traffic. `batch` statements run in one transaction, rolled back on any statement failure; `exec` keeps earlier lines and stops at its first failure. The template counts above are the stateless baseline, not a rerun against all 0.5 features.

The shard owner serializes alarm handlers for each object. After six retries the owner keeps the alarm and [retries more slowly](durable-objects.md#5-alarms), up to about 17 minutes between attempts. A takeover starts the retry count again.

Threaded Durable Object trees eligible for retirement close after about ten seconds of idleness. A tree with a standard WebSocket has an idle deadline between 70 and 140 seconds, after which the socket closes with the tree. Pending operations can each defer retirement for up to 15 minutes from their start. A threaded node keeps hibernatable WebSockets accepted by a root or facet after retirement and answers protocol pings and configured automatic replies without opening the tree. Application messages reach the accepting actor through owner admission. Deleting a facet closes connections accepted by that facet and its descendants. A shard fence closes parked connections on the previous owner.

On the threaded host, in-flight work keeps its pinned definition. A new definition opens after the old tree and its facets close. Class rename keeps the namespace and its data, and class deletion fences subsequent opens.

D1 bindings work without a declared DO class. Migration requests may be at most 1 MiB (1,048,576 bytes) after JSON encoding; larger HTTP SQL bodies return 413 REQUEST_TOO_LARGE. SQL imports read 32 KiB at a time with a 960 KiB JSON request cap; chunks commit independently, and foreign-key deferral does not span chunks. A timeout or uncertain reply is reconciled through the migration ledger without resending the file. The CPU budget actually enforced for the internal SQL event is not verified by the migration-tool change. HTTP SQL preserves node errors and does not replay an uncertain request. See [Durable Objects](durable-objects.md) for recovery boundaries and [databases](databases.md) for the supported SQL API.

D1 numbers follow JavaScript precision: integers outside the safe range may lose precision, and REAL `1.0` reads as
`1`; select `quote()` or `printf()` text for an exact stored representation. HTTP SQL byte-array parameters share the
1 MiB (1,048,576-byte) maximum JSON request size (about 256 KiB of all-255 data in the measured short INSERT). The database guide
includes a candidate-row query for historical binary values stored as text; it is a hint, not proof or automatic repair.

HTTP SQL and `env.DB` limit each complete UTF-8 JSON reply to **7 MiB (7,340,032 bytes)**, including columns, `meta`,
array entries and framing, and BLOBs expanded to number arrays. Overflow is a statement error:
HTTP 200 with `success:false` and `D1_RESULT_TOO_LARGE: ...`, or `D1_ERROR: D1_RESULT_TOO_LARGE: ...` from `env.DB`
(`exec()` retains its `D1_EXEC_ERROR` wrapper). The remaining cursor is consumed and the object stays usable.
A single `/query` object, including `INSERT ... RETURNING`, rolls back its writes on a statement or result error;
an array `/query` or `batch()` also rolls back. `exec()` keeps earlier successful lines. Use `LIMIT` to paginate. Cursor draining has no separate
time limit, and the reply cap does not bound process memory. See [databases](databases.md#result-size).


`cowctl d1 export NAME --output FILE` writes Wrangler-compatible SQL using database-side `quote()` values, preserving
BLOBs and integers outside JavaScript's safe range. It supports `--no-schema`, `--no-data`, repeated `--table`,
`--force`, `--allow-writes` and `--json`; existing files are preserved by default. Virtual tables are refused,
internal tables are filtered, and full exports retain migration ledgers and sqlite_sequence.

Small exports retrieve schema and data in one atomic array request. Larger exports paginate by rowid/primary key,
starting at 1,000 rows and halving on `D1_RESULT_TOO_LARGE`. They compare total_changes() and schema before and after;
changes fail by default. The check is best effort because object restarts reset the counter. Stop writers and avoid
restarts for a reliable backup. `--allow-writes` marks a detected change in the SQL file and command result.
INSERTs over 100,000 UTF-8 bytes remain in the file with counts and a warning that the file importer cannot restore
them. Creation order is retained, so cross-chunk foreign-key constraints can still prevent an import.

The format follows Wrangler 4.136.1, with database quote literals (including exact large integers and literal
newlines) rather than JavaScript value formatting. `--table` also filters later schema objects by their own names,
as Wrangler does; use a full export for backups. See [exporting](databases.md#8-export-a-sql-file) for restore and
migration steps. The binding's dump() method, snapshot backups and point-in-time recovery remain unsupported.
