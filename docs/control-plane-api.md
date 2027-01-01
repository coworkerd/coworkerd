# Control plane API

This document is for platform engineers who integrate with Coworkerd and for contributors to the control plane: the resource model, the `/v1` endpoints, credentials and scopes, quotas and limits and where each is enforced, what uploading, activating, rolling back and deleting mean, routes and hostnames, how secrets are stored, how usage and logs are gathered, and what the version promise is. The error codes are listed in [error codes](guide/errors.md), section 2; the command line that uses this API is in the [quickstart](guide/quickstart.md).

## 1. Resources

One cluster serves one platform, and the platform is its only administrator. Resources have two levels, **tenant -> Worker**; versions, routes and secrets belong to a Worker, and a Worker's full name is `tenant/Worker`.

| Resource | Identifier | Holds | Changed by |
| --- | --- | --- | --- |
| Tenant | Permanent id, 1 to 63 lowercase letters, digits and interior hyphens. The system reserves `default` | State (`active`, `deleting`), quotas, hostnames, default Worker limits, outbound policy and network grant | The administrator |
| Tenant credential | `keyId`, 16 hexadecimal characters | Its scope, one tenant; an optional expiry; whether it is revoked | Created by the administrator; revoked by the administrator, or by the tenant itself |
| Worker | `<tenant>/<worker>`, a Worker name scoped to the tenant id | Versions, the active version, routes, secrets, the Worker's CPU and memory limits | The tenant and the administrator |
| Version | `<tenant>/<worker>/<version>` | The package in object storage and the definition (compatibility date and flags, variables, Bindings, declared secret names), identified by the definition's hash | Uploaded and deleted, never changed |
| Route | Its host and path prefix | The Worker it points to | The tenant and the administrator |
| Secret | `<tenant>/<worker>/<name>` | A value | The tenant and the administrator |

There is no level above the tenant: a platform that serves other platforms gives each of them tenants of its own. A Worker's Service Bindings may point only to Workers of the same tenant.

## 2. The `/v1` API

Every request carries `Authorization: Bearer <credential>`. Answers are JSON, apart from the log stream (section 10); an error is `{"code","reason"}` with a cleaned reason.

| Method and path | Scope | Purpose |
| --- | --- | --- |
| `GET /v1/status` | Any credential | The answering control plane, the caller and each node's latest summary, reduced for tenants |
| `GET /v1/nodes`, `GET /v1/nodes/{node}` | Administrator | Each node's stored state summary: processes, sandbox, restart counts and suspects. For compatibility, 0.7.17 and later report `rotation: {}` and `rotationCount: 0`. Older nodes can report historical counts |
| `GET /v1/usage` | Administrator | Hourly usage of every tenant |
| `POST /v1/tenants`, `GET /v1/tenants` | Administrator | Create, list tenants |
| `GET /v1/tenants/{t}` | The tenant or the administrator | The tenant's record, its counts and its usage of the last 24 hours |
| `GET /v1/tenants/{t}/deployment?writer={writer}&sequence={sequence}` | The tenant or the administrator | Confirm one published change against current membership |
| `PATCH /v1/tenants/{t}`, `DELETE /v1/tenants/{t}` | Administrator | Change hostnames, quotas, default limits, outbound policy and network grant; delete the tenant and purge its namespaces and credentials (section 6) |
| `POST /v1/tenants/{t}/credentials`, `GET /v1/tenants/{t}/credentials` | Administrator | Issue, list the tenant's credentials |
| `DELETE /v1/tenants/{t}/credentials/{keyId}` | The tenant or the administrator | Revoke a credential |
| `GET /v1/tenants/{t}/usage` | The tenant or the administrator | The tenant's hourly usage |
| `GET /v1/tenants/{t}/workers`, `GET .../workers/{w}` | The tenant or the administrator | The Workers: versions, active version, validity, limits, routes, secret names, Durable Object namespaces |
| `PATCH /v1/tenants/{t}/workers/{w}` | The tenant or the administrator | The Worker's CPU and memory limits, within the tenant's maxima |
| `DELETE /v1/tenants/{t}/workers/{w}` | The tenant or the administrator | Remove the Worker: its active version and routes go, its versions stay |
| `PUT .../workers/{w}/versions/{v}` | The tenant or the administrator | Upload a [package archive](#61-upload-archive); `?activate=true` trial-loads and activates it, while a non-activating upload skips trial loading |
| `POST .../workers/{w}/versions/{v}:activate` | The tenant or the administrator | Make an uploaded version active; optional body `{"limits":{"cpuMs":2000,"memoryMiB":256}}`; a rollback is the same |
| `DELETE .../workers/{w}/versions/{v}` | The tenant or the administrator | Delete an inactive version |
| `PUT .../workers/{w}/routes` | The tenant or the administrator | Replace the Worker's routes |
| `GET .../workers/{w}/secrets`, `GET`, `PUT`, `DELETE .../secrets/{name}` | The tenant or the administrator | List names and lengths; show one; set, delete a value |
| `GET .../workers/{w}/logs` | The tenant or the administrator | The Worker's recent log lines from every node, or a stream with `follow` |
| `GET .../workers/{w}/namespaces` | The tenant or the administrator | The Worker's Durable Object namespaces by class: the namespace id, the shards, the status |
| `GET .../workers/{w}/namespaces/{class}` | The tenant or the administrator | One namespace: the owner of each shard an epoch was taken for, and the objects and bytes the nodes report |
| `DELETE .../workers/{w}/namespaces/{class}` | The tenant or the administrator | Mark the namespace deleting, as a version's `deleted_classes` does: no Binding to it and no new request; the data stays |
| `POST /v1/tenants/{t}/databases/{d}`, `GET`, `DELETE` | The tenant or the administrator | Make, show and delete a database (D1's shape): a namespace of its own with one object |
| `GET /v1/tenants/{t}/databases` | The tenant or the administrator | The tenant's databases |
| `POST /v1/tenants/{t}/databases/{d}/query` | The tenant or the administrator | One or more SQL statements on the database, in D1's own request and answer |

While a tenant is being deleted, its subresources under `/v1/tenants/{t}/` accept
only reads. Writes return `409 CONFLICT` (`tenant <t> is being deleted`). The
administrator can repeat `DELETE /v1/tenants/{t}` to resume the deletion.

**The status answer** identifies the control plane by version, instance and start time.
Administrators also see `storageEndpoint` and `pathRouting`. The reply includes the caller
and object store client counters in `storage.client`. In 0.7, `storage.tenantsRevision`,
`storage.credentialsRevision` and a reporting node's `storage.appliedTenantsRevision` are
`null`. Use the [deployment endpoint](#deployment-confirmation-in-07) to check a write.

`/v1/status` and `/v1/nodes` read the membership listing and cache each epoch's
`members/<nodeId>/<epoch>.summary` by ETag. Operators can still inspect one node directly
at `GET /__coworkerd/state`. Each node reports `summaryAgeMs` by the store's clock.
A missing summary gives `null` and `reachable: false`. An unreadable or invalid heartbeat
also leaves the node in the answer as unreachable. Administrators see `backend`,
`lastHeartbeatAgeMs` and a `problem` for an unreachable node.

During an outage the ages advance on the monotonic clock. Once the heartbeat age exceeds
`membership.ttlSeconds` plus `membership.livenessGraceMs`, the node becomes unreachable.
The reply retains the last known summary and reports when the outage started.
`cowctl status` and `cowctl node list` show its age.

In an administrator's summary, [`deployment.progress`](cluster-state.md#3-membership)
covers only tenants tracked by that node. `tenants` includes pending first reads.
The optional `workers` count covers all Worker entries in installed manifests.
`cowctl status` omits this count when the summary omits it. In `/v1/nodes`, `suspects`
is a list of active entries, empty when no record exists, or `null` when the listed
`.suspects` record is unreadable and no cached copy exists. `usage` and `tenants`
remain `null` at the node level. Read usage from the [usage endpoints](#9-usage).

**Tenant reads** use the bucket on demand. The control plane checks the bucket marker
at startup. Tenant authentication looks up the specific credential and revocation mark
and checks the tenant's state. A read that cannot establish the current record can return
`503 STORAGE_UNAVAILABLE`. Nodes can continue serving installed Workers while the
control plane is down.

### Tenant outbound policy

An administrator can attach its policy Worker to a tenant with `POST /v1/tenants` or
`PATCH /v1/tenants/{t}`:

```json
{
  "outbound": {
    "worker": "platform/policy",
    "entrypoint": "Policy",
    "params": { "params_object": { "allowedHosts": ["api.example.com"] } }
  },
  "egress": { "privateNetwork": false }
}
```

`worker` is a full tenant/Worker name; its tenant may differ from the customer. `entrypoint` is
optional and otherwise selects the default export. `params` defaults to `{}` and must be a JSON
object, at most 64 KiB serialized and 64 container levels deep. The existing 64 KiB API body limit
also applies to the complete request, including the envelope and other fields. A malformed policy,
unknown policy field, reserved `COWORKERD_OUTBOUND_SOURCE` parameter or non-boolean grant returns
`400 INVALID_REQUEST`. A parameter or source metadata key colliding with a currently active target's
variable, secret or binding returns `409 CONFLICT` naming the key. Selection checks again after
activations; attaching a target with no active version is allowed and leaves outgoing calls closed.

On creation, omission means no policy and no private-network grant. On PATCH, omitted fields stay;
an `outbound` object replaces the entire attachment, and `outbound: null` removes it. An `egress`
object changes only named fields; `egress: null` is invalid. The grant does not override the node's
unconditional destination refusals. See [egress and authentication](egress-and-auth.md#10-tenant-outbound-workers)
for routing, accounting, failure and migration rules.

Administrator responses contain the full attachment. A tenant credential reading its own record
sees only `outbound: {"attached": true}` (or `false`) and the effective `egress.privateNetwork` value;
it never receives the policy's Worker, entrypoint or parameters. This projection is not a write shape.
Tenant credentials cannot create tenants or patch these fields.

`cowctl tenant create|update` accepts `--outbound-worker TENANT/WORKER`, with optional
`--outbound-entrypoint NAME` and `--outbound-params-file FILE` (a JSON object file). Supply the Worker
again when replacing parameters. `cowctl tenant update --outbound-worker X` without
`--outbound-params-file` clears the stored parameters. Use `--no-outbound` to clear the attachment. `--private-network` and
`--no-private-network` set or clear the grant. Clearing it refuses new calls within seconds, but what is already running
[keeps the grant for `fetch()`](guide/outbound-tcp.md#take-the-grant-back) until the nodes are restarted.
`cowctl tenant get T --json` shows the response allowed
by its credential. Store credentials used by the policy in that Worker's secret bindings.

### Deployment confirmation in 0.7

A published change has a `change` object with a 16-digit lowercase hexadecimal `writer` and a positive
decimal string `sequence`. The shared stream uses `0000000000000000` for
`writer`. Keep both strings intact. A tenant manifest revision identifies the tenant's
state and cannot tell whether a node processed that change.

A deployment that returns `503 DEPLOYMENT_OUTCOME_UNKNOWN` can have committed.
A confirmed manifest is visible immediately, even when the notification failed.
Cold and cached lookups can disagree until a subsequent publication. The server
leaves the visible revision in place. When the manifest
attempt is known, the response includes `tenantId` and `attemptedRevision`, a decimal string.
For example, `{"code":"DEPLOYMENT_OUTCOME_UNKNOWN","tenantId":"shop","attemptedRevision":"42"}`
identifies the revision the writer tried to create. Another writer may have won that revision.
Read the tenant's current state before deciding what to do. The response supplies no `change`
to wait for. Never replay an uncertain edit automatically.

For an uncertain tenant PATCH, inspect `GET /v1/tenants/{id}` first. If the fields
still have the intended values, an administrator can submit those fields again.
For example, repeat `{"defaultLimits":{"cpuMs":40}}` only if those limits are
still desired. An explicit same-value PATCH rechecks the current revision and
returns a fresh `change` for it without creating a new manifest. Wait on that
receipt. An empty PATCH (`{}` or `{"egress":{}}`) requests no publication.
If a concurrent edit changed the fields, reconcile it before submitting an update.

When DELETE or maintenance resumes a tenant already marked `deleting`, it
announces the existing revision before completing permanent deletion. An
interrupted deletion can therefore produce a duplicate invalidation.

The tenant or an administrator can check a change with
`GET /v1/tenants/{id}/deployment?writer={writer}&sequence={sequence}`.
For example, a tenant might receive `{"confirmed":2,"unconfirmed":1,"complete":false}`.
An administrator also receives arrays `confirmedNodes` and `unconfirmedNodes` with those nodes' ids.
Wait for `complete`. If the listing fails before any member is known, both counts are zero and
`complete` remains false. During an outage all last known members count as unconfirmed.
The control plane checks the [current member summaries](cluster-state.md#3-membership) against a complete,
nonempty membership listing. Each active node must report its own current incarnation within the membership
loss window, a position at least as high for that writer and a complete pending list without that tenant.
A cold node can confirm without loading the tenant. A draining node, missing or stale summary, missing writer
or cut pending list leaves the node unconfirmed. No index revision can substitute for any of these checks.

Unless given `--no-wait`, `cowctl` waits up to 15 seconds after a successful change. At timeout it reports
the unconfirmed count and, for administrators, the node ids. The change is made. This timeout does not
repeat the write.

### Tenant ids and pages in 0.7

Use the tenant id for `{t}` in every resource, in usage records, credentials, configuration and
the default route prefix `/<id>/`. Worker and database names remain local to that tenant.
Ordinary traffic reaches this bound when a platform appends an environment and region to a
project slug and fills the 63 characters of a DNS label.

An administrator can choose an id or let the service generate one. For example, these are two
independent request bodies for `POST /v1/tenants`.

```json
{"id":"east-2","note":"East","quotas":{"secrets":1000,"secretBytes":2097152}}
```

```json
{"note":"East"}
```

Read `tenant.id` from the response. The optional note can repeat and never selects a tenant.
For v1 compatibility, a supplied `name` means the id. Supplying both with different values is
invalid. Existing name fields in tenant replies carry the id.

Supply each quota once as a positive integer. Quotas can reach 18,446,744,073,709,551,615
unless a field has a lower limit. Use a JSON reader that preserves unsigned 64-bit integers.
A fractional or out-of-range value rejects the entire change.

Retry with the same supplied id. A live reservation with no manifest resumes at revision 1.
Only the writer that creates that revision wins. An existing manifest means “already exists”.
Deleted ids stay unavailable. **Retrying the second example without an id can create another
tenant.** Save the returned id before issuing credentials.

`GET /v1/tenants?limit=1` might return the following page (other tenant fields omitted).

```json
{"tenants":[{"id":"east-2","name":"east-2","note":"East"}],"cursor":"a +/"}
```

Pass that opaque value back as `GET /v1/tenants?limit=1&cursor=a%20%2B%2F`.
The limit is 1 through 1,000 and defaults to 1,000. An empty page may still carry a cursor.
Stop only at `"cursor":""`. A listing can span concurrent changes.

The administrator can follow the listed system id `default` to its record
(`GET /v1/tenants/default`) and its hourly usage (`GET /v1/tenants/default/usage`).
Tenant credentials cannot read either. The ordinary API cannot create this tenant,
edit its manifest, delete it or issue credentials for it.

## 3. Credentials and scopes

- **The admin credential** is the platform's own: configured for the control plane (`control.adminCredential`, or `COWORKERD_ADMIN_CREDENTIAL`), 16 to 4096 visible ASCII characters without spaces; compose's `secrets` step generates one. It is not stored in the object store and has no expiry or revocation: changing it means configuring a new one and restarting the control plane. It can do everything and is never given to tenants.
- **Tenant credentials** in 0.7 are `cwk_<tenant id>_<keyId>_<secret>`. The key id is 16 lowercase hexadecimal digits and the secret is 64. Save the token at issuance. The credential record stores the hash of the secret. If supplied, `expiresAtUnixMs` must be an integer later than the current Unix time in milliseconds and at most `9007199254740991` (the largest safe integer in JavaScript).
- Resolve the credential within the tenant named in the token. Check revocation, expiry and the tenant's active state. A note cannot change the scope of a credential.
- `401 UNAUTHORIZED` answers a missing, malformed, unknown, revoked or expired credential, always with the same reason; only the control plane's log line says which. `403 FORBIDDEN` answers a credential whose scope is not enough: another tenant, or an administrator's endpoint.
- `cowctl` reads a credential only from `COWCTL_TOKEN` or the credential file its `cowctl.json` names (default `~/.cowctl/token`), never from its command line, where other users could see it.

## 4. Writers of the desired state

The control plane and the deployment tool share the [bucket protocol](bucket-format.md).
Compose runs `tool init` for the bucket marker and the system tenant. The other commands
require an initialized bucket. The deploy identity can change tenant state. Nodes can
read deployments and write membership, usage and durable data, with no access to tenant
credentials.

A writer reads one tenant's current manifest and computes its next revision.
It checks the tenant's status and quotas against that state and creates the revision only
if absent. If another writer won, the writer must read the current state again before
recomputing. A tenant marked `deleting` refuses further ordinary changes.
Hostname claims and namespace registrations have their own keys. The tool's `apply`
makes one attempt by default. Use `--max-retries` to allow retries on a confirmed conflict.

Before acknowledging a publication, the writer verifies newly referenced objects and
registrations, completes the hostname claims and their `current` hints, and
appends to the global change stream. The response identifies the committed tenant revision
and the writer position to [confirm](#deployment-confirmation-in-07).
A write can commit even when its publication could not be confirmed. Read the
current tenant state before deciding whether to submit another edit.

## 5. Quotas and limits

| Quota of a tenant | Default | Enforced |
| --- | --- | --- |
| `workers`, `versionsPerWorker` | 100, 50 | The control plane checks all current limits on every upload, including an identical upload to repair missing content. It counts Workers and versions after the upload. A duplicate adds neither. |
| `packageBytes` | 160 MiB | By the control plane, on the size of the uploaded package, which `control.maxUploadBytes` (also 160 MiB) caps for every tenant |
| `assetFiles`, `assetBytes` | 20,000, 100 MiB | By the control plane on upload |
| `secretBytes` | 2 MiB (2,097,152 bytes) | Total sealed secret bytes across all Workers of this tenant |
| `secrets`, `hostnames` | 1,000, 100 | By the control plane when a new secret is set or the hostnames change |
| `logLinesPerSecond`, `logBufferBytes` | 100, 1 MiB | By every node, for the tenant's log lines |
| `maxWorkerCpuMs`, `maxWorkerMemoryMiB` | 30,000, 512 | By the control plane when a Worker's limits or the tenant's default limits are set |
| `durableObjectNamespaces` | 16 | By the control plane when an upload declares a Durable Object class that has no namespace yet, or a database is made: every namespace of the tenant counts, the databases and those of deleted classes included |
| `durableObjectBytes` | 10737418240 | The shard owner checks the limit at durable confirmation. A write over the limit gets `422 QUOTA_EXCEEDED` and reads continue. Nodes publish their local totals to `nodes/<id>/durable-usage` every `durableObjects.usagePublishMs`, so the estimate can lag and the tenant can overshoot. Each node also publishes after confirming a namespace deletion, settling its old writes and releasing its bytes. A peer can take one of its own intervals to read the new total. |

A tenant POST or PATCH can submit up to 4,095 hostnames, including names
already held. The change announcement has 4,096 slots and needs one for
the tenant revision. A tenant with an increased quota can reach this limit
with short names such as `h0.test` through `h4095.test` in a single 64 KiB
request. A longer list returns `422 QUOTA_EXCEEDED` before registration or
publication. Omitting the list on PATCH leaves existing names alone.

A change over a quota is refused with `422 QUOTA_EXCEEDED` and the quota's name at the start of the reason (`defaultLimits:` for default limits above the maxima), and nothing is written; a package larger than `packageBytes` or `control.maxUploadBytes` -- one of exactly that size is accepted -- is `413 PACKAGE_TOO_LARGE` instead unless the tenant's `packageBytes` is below `control.maxUploadBytes` -- so at the defaults, both 160 MiB, it is 413. The control plane checks these quotas when it admits a change; the log quotas refuse nothing: every node enforces them on the tenant's lines, dropping lines over the rate and the oldest lines over the buffer -- except that a node keeps the tenant's previous values when the buffer quota is larger than its own `logs.totalBufferBytes`. `workers` counts every Worker the tenant's manifest names, a removed one whose versions remain included, and a secret set for a Worker the tenant does not have yet makes one, so it is checked against `workers` too; lowering a maximum leaves Workers' own limits above it as they are, and is refused below the tenant's default limits.

**Tenant state in 0.7.** Count the decoded 12-byte nonce and ciphertext including the
16-byte authentication tag for each secret. A two-byte UTF-8 value costs 30 bytes.
Replacing a value charges the difference and deletion credits its full sealed size.
Ordinary traffic reaches this bound when several Workers store certificate chains and
application configuration in the same tenant. A refusal such as `422 QUOTA_EXCEEDED` with
`secretBytes: attempted 2097153, limit 2097152` calls for smaller or fewer secrets or a
higher byte quota. Raising `secrets` changes only the count.

For version and route counts, the `422 QUOTA_EXCEEDED` reason names
`versionsPerWorker` for one Worker, or `versions` or `routes` for the tenant total.
For example, lowering the per-Worker quota to one while a Worker retains two versions
returns `versionsPerWorker: attempted 2, limit 1`. Both versions remain available.

The complete encoded manifest has a separate 8 MiB limit (8,388,608 bytes by default).
Ordinary traffic reaches this bound when retained versions, routes and sealed values
together fill a revision. For `413 MANIFEST_TOO_LARGE` with
`manifest bytes: attempted 8388609, limit 8388608`, remove unused versions, routes or
secrets first. Raising a quota cannot lift this bound.

On each attempt, including a retry after a conflict, API and tool writers also size the
first deletion revision for an ordinary active tenant. It advances the revision number,
sets the status to `deleting` and releases the hostnames. Both encodings must fit.
An exact fit succeeds. If only the deletion revision would exceed the limit, the same
413 error reports its required size, for example
`deleting manifest bytes: attempted 8388609, limit 8388608`. A refusal leaves the
previous revision readable. The permanent system tenant needs no deletion reservation.

After the write limit falls, the first deletion mark can still use the
[manifest read budget](bucket-format.md#41-tenant-manifests-and-content). A mark larger than that budget
returns `413 MANIFEST_TOO_LARGE` with its size and the read budget. The record stays intact.

**Worker limits.** A Worker's CPU milliseconds per request and memory MiB per isolate are properties of the Worker,
within the tenant's `maxWorkerCpuMs` and `maxWorkerMemoryMiB`. Set them alone with
`PATCH .../workers/{w}` and `{"limits":{"cpuMs":2000,"memoryMiB":256}}`, or together with an activation:

- An upload with `?activate=true` takes `workers[].limits` in its package manifest.
- `POST .../versions/{v}:activate` takes an optional `{"limits":{...}}` body, including for a staged first version.
- An upload without activation refuses a `limits` object with `400 INVALID_REQUEST`; no limits are saved on a version.

An explicit object replaces both fields, just as PATCH does: a missing field or `null` inherits the tenant default,
then the node's setting. `{}` resets both to inheritance. Without the object, an activation or rollback keeps the
Worker's current limits. Activating the already active version applies changed limits; with no change it answers
`unchanged`. Limits are not hashed into the version definition and disappear when the Worker is removed.

The trial uses exactly the budget the activation would leave: supplied Worker limits, otherwise the Worker's current
limits, with tenant and node defaults for unset fields. The control plane checks ceilings before the trial and again
in the manifest write that sets both pointer and limits. A failed trial changes neither. If a concurrent change makes
the inherited trial budget stale, activation answers `409 CONFLICT`; retry against the new settings.

**Not limited per tenant**: isolate concurrency and total memory across the cluster, and requests per second at the ingress. Both would need coordination across nodes.

## 6. Versions and deployments

- **Upload** (`PUT .../versions/{v}`): the package is a [tar archive of a manifest and the version's files](#61-upload-archive). The control plane validates it (format, names, sizes, compatibility date and flags, quotas), stores its modules and assets in object storage by hash, writes the definition `tenants/<tenant id>/definitions/<hash>` (created only if absent; an existing one must hold the same bytes), and, when the upload activates the version, has a node **trial-load** it in a quarantine process before the tenant's manifest names it: an active version exists only if it loads (one with only static assets has nothing to load and is not tried). A failed trial load answers `422 LOAD_FAILED` with a category; when no node can try, the answer is `503 TRIAL_UNAVAILABLE`.
- **Versions are immutable.** A version id that already has a different definition is refused (`409 VERSION_EXISTS`); uploading the same content again keeps the definition; an activating upload may still change Worker limits. `cowctl deploy` names versions `v1`, `v2`, ... by itself and takes the next number on a conflict.
- **Upload and activate** (`?activate=true`) is checked before anything is published: the Worker must be valid afterwards -- every declared secret has a value, every Binding target is valid and has Worker code, the closure has at most 64 Workers -- and the activation must not invalidate any other active Worker. A violation returns `422 DEPLOYMENT_REFUSED`. A failure of the object store is `503 STORAGE_UNAVAILABLE`, told by the failure's kind rather than by the words of its reason, so a refusal whose reason mentions the store is 422 like any other. An upload without it publishes the version without a trial load and checks none of this -- its activation does both (the answer's `record.trial` is `{"enabled":false,"atActivation":true}`) -- and lists no routes: one whose manifest lists routes or Worker limits is refused with `400 INVALID_REQUEST`, since routes are written by an activating upload or `PUT .../routes`.
- **Activate** (`:activate`) moves the active pointer to a version uploaded before and keeps the Worker's routes; it is validated like an activating upload and trial-loads the version again unless it is already active with unchanged limits, or has only static assets. A rollback is activating an older version.
- **Deployment visibility.** Each node follows the shared change sequence. Until it processes a change, it may still serve the previous version or return `404 ROUTE_NOT_FOUND` for a new route. Check the [writer position](#deployment-confirmation-in-07) returned by this operation.

An upload (including `?activate=false`), activation or `PUT …/routes` can answer
`503 DEPLOYMENT_OUTCOME_UNKNOWN` if the manifest write may have applied but the writer
could not verify the result or finish publication. A missing revision immediately after
a lost reply cannot rule out a late write.

On an uncertain deployment or rollback, `cowctl` exits with status 3. Check the current
Worker with `cowctl versions` and keep the original version label and package if you decide
to submit again. Another writer may have changed the active version in the meantime.
Activating the original version again can change which version serves traffic.

- **Delete a version.** Only an inactive version can be removed. The write removes the version entry from the tenant manifest. The 0.7 sweep reports unreferenced content and leaves it in storage. The response sets `objects.deletedObjects` to zero and both `objects.keptObjects` and `objects.deferredObjects` to `null`.
- **Remove a Worker** (`DELETE .../workers/{w}`). Removing an active Worker clears its active pointer and routes. Its versions and secrets stay. An empty entry has no active version, stored version, secret or namespace entry. Deleting it succeeds and releases the name and its quota slot. Any other Worker without an active version returns `404`.
  The control plane refuses removal while another active Worker binds the target, even if that Worker is invalid. An inactive reference alone does not block removal. The tenant's outbound setting is separate.
- **Delete a tenant (0.7).** Deletion starts purging data immediately. The tenant stops serving new requests, and from 0.7.18 what is still running of it is ended within seconds: requests in progress, open WebSockets and Durable Objects at work (up to 0.7.17 that work went on until it ended by itself). Its namespaces and credentials are removed and the permanent deletion mark prevents reuse of the id. Retry an interrupted deletion to finish it. Worker names can be reused after deletion within a live tenant. Class and database names become available after namespace deletion completes, with fresh namespace ids.
- **Retention** is the platform's: there is no automatic cleanup of old versions.

### 6.1. Upload archive

Send the uncompressed tar bytes as the body of `PUT /v1/tenants/{t}/workers/{w}/versions/{v}`
with the tenant's bearer credential. `Content-Type: application/x-tar` describes this body;
it is not multipart, JSON, gzip or a tar file encoded as base64. Add `?activate=true` to
trial-load and activate in the same operation. The tenant must already exist. See the
[Python example](../examples/upload-archive/README.md) for a complete uploader using only
the standard library, including tar creation and both levels of hashes.

For a `v2` version with one module, the archive contains these three regular files:

```text
manifest.json
<worker>/<version>/package.json
<worker>/<version>/index.js
```

The tenant is supplied by the URL and is **not** part of an archive path or a manifest
`workerId`. The manifest must hold exactly the version named by the URL, and name it as
the Worker's `activeVersion` even for an upload without activation. That field identifies
the package's selected version; the query parameter controls whether it becomes active.

**Tar entries.** Use ustar headers and octal size/checksum fields. Each header is 512
bytes, followed by exactly the declared content length and padding to the next 512-byte
boundary; finish the archive with the conventional two zero blocks. The header checksum
is the sum of its unsigned bytes with the eight checksum bytes treated as spaces. A ustar
`prefix` plus `name`, or a local pax (`x`) `path` record, can carry a longer UTF-8 name.
Pax records use `<decimal byte length> path=<path>\n`; the length includes the digits,
space and newline. Use the ordinary header size for the content length.

Regular entries (`0` or NUL) carry the files. Directory entries (`5`) are optional: the
server makes directories as needed. Links and other entry types are refused. File names
must be relative, at most 4,096 bytes, with no empty, `.` or `..` segment, trailing slash,
backslash, ASCII control character or DEL. Each is either `manifest.json` or below the
URL's `<worker>/<version>/`; a file may appear only once, and at most 30,000 regular files
are accepted. Include every file named by the package. The total uploaded tar size,
including headers and padding, is subject to both upload limits in section 5.

Entry order, ownership, permissions and timestamps do not affect deployment. No
deterministic timestamp or file ordering is required. Tar bytes and manifest formatting
are not hashed as a whole. Extra files are not a way to supply runtime modules: the
package's module and asset lists determine what is loaded or stored.

**`manifest.json`.** This is a UTF-8 JSON object. Unknown fields are refused. Use one
Worker and one version; omit optional fields rather than invent values. The full field
set is below; the [schema](../common/schema/coworkerd.capnp) and
[deployment validation](../common/deployment.c++) define their types and checks.

| Field | Meaning |
| --- | --- |
| `workers` | List containing the Worker being uploaded. |
| `routes` | Optional list of `{host, pathPrefix, workerId}`. `workerId` is this Worker's unqualified name; host ownership and prefix rules are in section 7. Omit or use `[]` for a non-activating upload. An activating upload with no routes keeps the current routes. |
| `compatibilityDate` | Top-level date for the legacy `v1` format. A `v2` version supplies its own date instead. |
| `workers[].workerId` | The Worker name from the URL. |
| `workers[].activeVersion` | The version from the URL, including when `activate` is false. |
| `workers[].versions` | List containing that version's definition below. |
| `workers[].limits` | Optional `{cpuMs, memoryMiB}` Worker overrides; see section 5 for positive integer ranges and inheritance through omission or `null`. Allowed only with activation. These are separate from the version's subrequest limit. |

Fields of `workers[].versions[]`:

| Field | Meaning |
| --- | --- |
| `versionId` | Version name from the URL: at most 255 letters, digits, `_`, `-`, `.`; not empty, `.` or `..`. |
| `format` | Set to `"v2"` for a module/asset package. Omission selects legacy `"v1"`. |
| `mainModule` | Name of the entry module in `package.json`; its type must be `esm` or `cjs`. May be empty only for a package with static assets. |
| `contentHash` | Lowercase 64-digit SHA-256 of the canonical package JSON described below, for `v2`. |
| `compatibilityDate` | Required for `v2`: a real `YYYY-MM-DD` date, no later than today's UTC date or the pinned kernel's supported maximum. |
| `compatibilityFlags` | Optional list of distinct flags from the product's supported allowlist. Unknown/experimental flags and `disable_request_signal` are refused. |
| `packagePath` | Optional path to `package.json`, relative to the directory containing `manifest.json`; defaults to `<worker>/<version>/package.json`. It must remain inside the archive's extracted directory. Module and asset paths are relative to this file's directory. Use the default layout unless an integration needs another layout. |
| `bindings` | Optional service/asset Binding list, described below. |
| `variables` | Optional list of `{name, type, value}`. `type` is `"text"` (the default) or `"json"`; `value` is always a string. For `json`, the string contains JSON, which the server canonicalizes; duplicate keys in any object are refused. At most 64 variables, each value at most 5 KiB after canonicalization. |
| `secrets` | Optional list of at most 64 secret names. Values are set separately through the secrets API and do not belong in this archive. |
| `assets` | Optional `{notFoundHandling, runWorkerFirst, runWorkerFirstRules}`. Its presence must agree with a nonempty package asset list. `notFoundHandling` is `"none"` (default), `"404-page"` or `"single-page-application"`. `runWorkerFirst` defaults to false; setting it to true or supplying rules requires Worker code. Use either true or a rule list, not both. |
| `durableObjects` | Optional list of `{binding, className, database}`. An ordinary Durable Object Binding names a class in `classes.declared` and omits `database`. A database Binding names an existing tenant database in `database` and uses `className: "__coworkerdSqlDatabase"`. |
| `classes` | Optional `{declared, deleted, renamed}`: lists of SQLite Durable Object class names, deleted class names, and rename objects `{from, to}`. These describe the classes remaining after migrations, not Wrangler's tagged migration history. There are at most 64 entries across the three lists, and at most 64 Durable Object Bindings. |
| `limits` | Optional `{subrequests}`; if present, `subrequests` is an integer from 1 through 10,000,000. This is part of the immutable version. |
| `definitionHash` | Omit. The control plane computes the definition hash from the validated definition; uploaders do not supply it. |

Each `bindings` entry has `name`, `workerId`, optional `entrypoint` (empty means the
default entrypoint), and optional `assets` (false by default). A service Binding names
another Worker in the same tenant using its unqualified name. An asset Binding sets
`assets: true`, omits `workerId` and `entrypoint`, and requires both code and assets;
at most one is allowed. Binding names and entrypoints use letters, digits, `_`, `-`,
`.` and may not be empty, `.` or `..`. Variables, secrets and Durable Object Binding
names are JavaScript identifiers (`A–Z`, `a–z`, `_`, `$`, then also digits). All names
sharing `env` must be distinct. Durable class names are identifiers other than `default`
and names beginning with `__coworkerd`; declared/deleted lists must be unique and
disjoint. A rename has different `from` and `to`, and its `from` is no longer declared.
Activation also checks the resulting namespace state and Binding targets.

Asset `runWorkerFirstRules` use path patterns beginning with `/`, or `!/` for exclusion:
at most 100 rules, at most 100 UTF-16 code units each, no controls, at least one positive
rule, and no duplicates or redundant rules under another rule's trailing `*` within
the positive or negative list.

**`package.json`.** This UTF-8 JSON object has only `modules` and, when used, `assets`.
`modules` is a list; it can be empty only when assets are present. An `assets` list,
when supplied, must be nonempty.

| Entry | All four required fields |
| --- | --- |
| `modules[]` | `name`: unique relative module path; `type`: `esm`, `cjs`, `text`, `data`, `json` or `wasm`; `sha256`: lowercase SHA-256 of the file's exact bytes; `bytes`: its nonnegative integer byte length. |
| `assets[]` | `path`: unique request path starting with `/`; `contentType`: nonempty ASCII HTTP content type, at most 256 characters, with no controls or leading/trailing space; `sha256`: lowercase SHA-256 of exact asset bytes; `bytes`: nonnegative integer byte length. |

Module files live at `<package directory>/<name>`. Names have no empty, `.` or `..`
segment, leading/trailing slash, backslash, colon or controls, and do not begin with
`__coworkerd_`. The declared and actual lengths/hashes must match; all code modules
together are at most 10 MiB. A `json` module must contain valid JSON with no duplicate
keys in any object, but its hash is still over the original file bytes, not reserialized JSON.

Asset files live at `<package directory>/__coworkerd_assets/<path without its first />`.
Asset paths are at most 4,096 bytes, with no empty, `.` or `..` segment, trailing slash,
backslash or controls. Default package asset limits are 20,000 files, 25 MiB per file
and 100 MiB together; the platform can configure these, and tenant quotas apply too.

**Canonical package hash.** First validate lengths, types, paths and SHA-256 strings.
Sort modules by the UTF-8 bytes of `name`, and assets by the UTF-8 bytes of `path`.
Emit compact UTF-8 JSON with no spaces or trailing newline, with keys in this exact order:

```text
{"assets":[{"bytes":N,"contentType":"...","path":"...","sha256":"..."}],"modules":[{"bytes":N,"name":"...","sha256":"...","type":"..."}]}
```

Omit `assets` entirely when there are none, leaving `{"modules":[...]}`. Integers are
decimal without exponent notation. Names, paths and content types admit no control
characters; only `"` and `\` need JSON escaping. Leave non-ASCII UTF-8 and `/` unescaped.
Hash those exact bytes with SHA-256
and put the lowercase hexadecimal digest in the version's `contentHash`. The server
parses and canonicalizes the uploaded `package.json` itself, so its input key order,
list order and whitespace need not be canonical. Hashing the raw uploaded file works
only if that file already has the canonical bytes. Module and asset hashes always
cover the raw file bytes, including every newline; lengths count bytes, not characters.
The archive's `manifest.json` has no uploader-supplied hash. The server computes the
separate definition hash, which also covers version settings and Bindings.

The legacy `v1` format has no package manifest: it supplies the one source file at
`<worker>/<version>/<mainModule>`, and `contentHash` hashes that file directly. It uses
the top-level compatibility date and does not support the `v2` flags, variables,
secrets, assets or Durable Objects. New uploaders should use `v2`.

The parser and canonical serializer are in [the upload handler](../apiserver/main.c++)
and [code-package.c++](../common/code-package.c++). The
`upload-archive-example` cluster case runs the example itself, including identical
resubmission and serving its UTF-8 response through every node.

## 7. Routes and hostnames

A route maps a host and a path prefix to a Worker. `PUT .../routes` replaces a Worker's routes as a whole (at most 64, a limit only this endpoint checks); an activating upload whose manifest lists routes replaces them too, one that lists none keeps them, and `cowctl deploy` always lists one. A tenant may route:

- **hostnames registered to it** by the administrator; a hostname belongs to one tenant only, and the tenant's list is replaced as a whole when it is changed;
- **paths under the cluster's default host `*`** that are `/<tenant>` or start with `/<tenant>/` -- `cowctl deploy`'s default route is `*` with `/<tenant>/<worker>` -- unless the administrator turns path routing off (`control.pathRouting`): then every route under `*` that a route change or an activating upload lists is refused -- one already written included, so `cowctl deploy` with its default route gets `403 HOSTNAME_NOT_OWNED` --, while the routes already written keep serving.

A request whose hostname is registered to a tenant is matched against that tenant's routes only -- its routes on that hostname and its paths under `*`, the longest prefix covering the path first and, at the same length, the route on the hostname before the path under `*` -- and a path route under `*` serves requests whose hostname belongs to no tenant or to the route's own tenant, never another tenant's hostname ([cluster state](cluster-state.md), section 4). Prefixes match whole path segments, and the control plane writes a tenant's `/<tenant>` under `*` as `/<tenant>/`. Anything else is `403 HOSTNAME_NOT_OWNED`. A route that belongs to another Worker is refused rather than taken over, and a hostname still routed by one of the tenant's Workers cannot be removed from it. Routes are kept in the tenant's manifest with the Worker; how a request finds its route is in [cluster state](cluster-state.md), section 4.

Until a node has applied the claim of a hostname, it treats that hostname as owned by nobody, and a path route under `*` can serve its requests. So send traffic to a new hostname only after the change is reported as complete. A node that is cut off from the object store does not count for that report. It goes on by the old rule until it reads the store again.

## 8. Secrets

- **Storage.** A secret's value is stored in the Worker's entry of the tenant's manifest, sealed with AES-256-GCM under the cluster's secrets key: a random 96-bit nonce per value, the additional data `<tenant>/<worker>/<name>`, and the ciphertext with its 16-byte tag in base64. The key is a file `{"key":"<64 hexadecimal digits>"}` readable only by its owner, named by `secrets.keyFile` (or `COWORKERD_SECRETS_KEY_FILE`); the control plane seals with it and every node opens with it, and compose's `secrets` step generates it and gives the control plane and every node a copy. Neither the object store nor its identities ever see a value in the clear; state endpoints and logs name the key only by a fingerprint.
- **API.** `PUT .../secrets/{name}` sets the request body as the value; a name is a JavaScript identifier, and a value is at most 5 KiB of UTF-8 without NUL. The control plane refuses `DELETE` if the active version declares the secret, even if that version is invalid. A declaration in an inactive version alone does not block deletion. `GET .../secrets` lists names, lengths and when they were set; none of the platform's own answers, log lines or state endpoints shows a value.
- **Use.** A version declares the names it reads, at most 64; a Worker whose active version declares a secret without a value is invalid and not served, and so is one whose value does not open with the node's key -- the node's state names the secret, never its value. Values reach a Worker's `env` when its isolate loads on the executing node, which opens them from its own view of the desired state and hands them to its own workerd process with each dispatch; they never travel with a call to another node. An isolate keeps the values it loaded with until it is replaced.

## 9. Usage

### 0.7 usage replies

For each tenant and UTC hour a node writes its absolute counts to
`nodes/<node>/usage-rows/<tenant>/<hour>/<revision>`. Only the latest
revision of each share contributes to the [usage totals](bucket-format.md#usage).

`GET /v1/usage` and `GET /v1/tenants/{t}/usage` return hourly `rows` and a
range `total`. The same rules apply to the last day's `usageLast24h` total in
`GET /v1/tenants/{t}`. Check the flags before using the counters.

| Result | Fields | Meaning |
| --- | --- | --- |
| Complete | `complete: true` with counters | All contributions are accounted for. A measured zero has numeric counters. |
| Incomplete | `complete: false` with counters | The counters give the proven subtotal. Other contributions may be missing. |
| Unavailable | `complete: false`, `unavailable: true`, no counters | No contribution could be proved. |
| Empty range | `rows: []` and `total` with `complete: true` and no counters | No hours were returned. |

The counters are `requests`, `cpuMs`, `egressBytes`, `logLines` and `isolateMs`.
Read the three integer counts without rounding them to floating point.
The total sums the delivered counters once. An incomplete or unavailable
hour makes the total incomplete. If every returned hour is unavailable, the
total is unavailable too. Absent and fully expired hours contribute no rows
or marks. For example, 5 proven requests in an incomplete hour followed by
an unavailable hour give a total of 5 marked incomplete.

An all-tenant query returns `422 USAGE_TENANT_REQUIRED` if a single node
served more tenants in one hour than the inventory can hold (65,536 by
default). Query one tenant at a time. A failed store read on a usage
endpoint returns `503 STORAGE_UNAVAILABLE`. Neither error returns a total.

Each node writes its own counts per tenant and UTC hour, starting at revision 1.
If the highest listed revision has disappeared, the reader lists that node,
tenant and hour again and reads the highest revision, up to twice per request.
It never substitutes an older revision. After the final retention check, it
omits an expired contribution. If a retained contribution is still missing,
the usage endpoint returns `503 STORAGE_UNAVAILABLE` without rows or a total.

## 10. Logs

Each node keeps the latest log lines of every tenant on its local disk, within the tenant's log quota ([process isolation](process-isolation.md), section 10). `GET .../logs` asks every node for the Worker's lines at once, each within `control.serverTimeoutMs` (2 s), and merges them by time -- `since` (Unix milliseconds) and `limit` (1 to 5000, default 200: the newest lines of all nodes together) narrow them; a node that does not answer is listed as unreachable. With `follow`, the answer is a stream of server-sent events (`text/event-stream`) that the control plane fills by asking every node for new lines every 500 ms.

A node keeps its history epoch on restart with the same files. Its next sequence can skip numbers, including after a restart. A follower continues with its existing per-node cursor. A new history has a new epoch. The retained byte count includes recovered entries. Counts of kept, dropped, truncated and evicted lines start with the drainer, so recovery adds no second usage charge for a line.

## 11. The version promise

From 0.3.0 until 1.0, `/v1` adds fields and endpoints and preserves error code meanings.
A source that has gone away leaves a `null` field in status. This applies to `etcdRevision`,
the administrator's `apiserver.etcdEndpoint` and the former index revisions in section 2.
Requests that need an unavailable object store can return `503 STORAGE_UNAVAILABLE`.

## 12. Durable Object and database operations

Class namespaces are created by deploying migrations, not by a separate create endpoint. `GET /v1/tenants/{t}/workers/{w}/namespaces` lists them; `GET .../namespaces/{class}` reports the namespace, shard owners and approximate live object / byte totals from the nodes; `DELETE .../namespaces/{class}` marks it deleting. `cowctl do list` and `cowctl do inspect <class>` use these endpoints.

Each entry in `owners` is read from the shard's last term record in the bucket:
`epoch` is that term's number, and `released` is true when the term has ended
(its end mark is the shard's last key). `epochUpdatedAtUnixMs` is the time the
store created that term record, in Unix milliseconds by the store's clock, and
is for display. It is `null` when the listing gave no time. A shard whose chain
of terms is damaged is left out, and the answer carries a `problem`.

`POST /v1/tenants/{t}/databases/{d}` creates a tenant-scoped database (an already active database is returned unchanged). `GET` of that path reads its record, `GET .../databases` lists records, and `DELETE` marks it deleting. `POST .../databases/{d}/query` uses D1 request and response bodies. The default `resultsFormat` is `ARRAY_OF_OBJECTS`. Set it to `ROWS_AND_COLUMNS` for ordered columns and row arrays. Other formats return 400. There is no public `/execute` route. See the [database guide](guide/databases.md). The namespace quota includes databases and deleting namespaces. In 0.7 deletion begins the purge immediately. Wait for it to complete before reusing the database name.

Database creation and deletion return the tenant manifest `revision` as a decimal string
and a `change` for [deployment confirmation](#deployment-confirmation-in-07).
Creating an already active database keeps its namespace id and creation revision.
The reply identifies the current tenant revision and a fresh writer position.

| Failure | HTTP / code | Meaning |
| --- | --- | --- |
| Missing Worker, class namespace or database record | 404 `NOT_FOUND` | No such resource in this tenant |
| Namespace quota exceeded | 422 `QUOTA_EXCEEDED` | Includes namespaces retained as deleting |
| Object or database over its configured byte cap | 413 `DO_OBJECT_TOO_LARGE` | Refused at durability confirmation; reads remain available |
| Tenant over its estimated storage quota | 422 `QUOTA_EXCEEDED` | Writes refused at durability confirmation |
| No live owner / expired owner / recovery in progress | 503 `DO_UNAVAILABLE`, `DO_OWNER_EXPIRED`, `DO_RECOVERING` | Retry according to [error semantics](guide/errors.md) |
| Non-atomic conditional-create store | 503 `DO_UNSUPPORTED_STORE` | Durable Objects cannot be served on this store |
| Confirmation / storage failure | 503 `STORAGE_UNAVAILABLE` | A failed call can have changed local state; inspect before retrying non-idempotent operations |

The API checks the tenant credential or administrator, the active database and its registration.
It sends the confirmed namespace id to the node with each statement or batch. A delayed request
cannot be redirected to a new database under the same name. Nodes reject internal queries missing that id.

A SQL statement error can be a D1 `{success:false,error}` answer with HTTP 200.
The API preserves the node's response status and body. It tries another node only if connection
establishment failed or the node [refused before execution](guide/errors.md). Requests share one
30-second SQL deadline across those attempts. A lost response after connecting returns
`503 RESULT_UNCERTAIN`. Check the database before repeating a write.

## Database time travel

These operations use tenant authorization. A new restore requires an active source database.
The [restore rules](bucket-format.md#9-namespaces) bind each operation to one destination in the tenant manifest.
See [retained restore points](durable-data-format.md#10-deleting-namespaces-retention-restore-to-a-point-in-time)
for timestamp selection and checksum verification.

- `GET /v1/tenants/{tenant}/databases/{database}/time-travel/info[?timestamp=<Unix-ms>|bookmark=<opaque-token>]`
  returns `{database,point:{revision,writtenAtUnixMs,bookmark}}`. Both numbers are decimal strings.
  Without a selector it returns the latest eligible file end. Keep the bookmark to request the exact source image.
- `POST /v1/tenants/{tenant}/databases/{database}/time-travel/restore` takes
  `{name,operationId,bookmark}` or `{name,operationId,timestamp:"<Unix-ms>"}`.
  Choose a random, case-sensitive operation id of 16–128 ASCII letters, digits or hyphens.
  The control plane reserves the name and a fresh namespace id before the owner writes the first snapshot.
  An identical retry follows that reservation or its active receipt. Changing the request while the id is bound
  is a conflict. A restoring database counts against quota and returns `NOT_FOUND` on an exact database lookup.
- `GET /v1/tenants/{tenant}/database-restores/{operationId}` reads the current tenant manifest.
  An unbound operation returns `{"known":false}`. A reservation returns `known:true`, `phase:"started"`,
  `operationId`, `database`, `namespaceId` and `point:{revision,bookmark}`. The point identifies the original
  source commit. Keep the source time from the preview. The destination's first snapshot has its own time.
  On completion the control plane verifies the destination registration and active receipt, republishes the
  current tenant revision without editing it, and returns `phase:"completed"` with the additional fields
  `revision` and `change:{writer,sequence}`. Use that position to check deployment on the nodes.

The receipt survives restarts, later writes to the destination and removal of source history.
Marking the destination for deletion releases the operation id. When following a restore, check the
destination name, namespace id and bookmark before accepting completion. Stop if the binding disappears.
`cowctl` saves the resolved point and operation id before submitting the request. It uses the saved
source time after checking the progress response. See [restoring a database](guide/databases.md#11-restore-to-a-published-point).
