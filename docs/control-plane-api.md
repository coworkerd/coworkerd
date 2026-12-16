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
| `GET /v1/status` | Any credential | The answering control plane, the caller, the desired state's revisions, and every node, reduced for tenants |
| `GET /v1/nodes`, `GET /v1/nodes/{node}` | Administrator | Each node's stored state summary: processes, sandbox, rotation, suspects |
| `GET /v1/usage` | Administrator | Hourly usage of every tenant |
| `POST /v1/tenants`, `GET /v1/tenants` | Administrator | Create, list tenants |
| `GET /v1/tenants/{t}` | The tenant or the administrator | The tenant's record, its counts and its usage of the last 24 hours |
| `GET /v1/tenants/{t}/deployment?writer={writer}&sequence={sequence}` | The tenant or the administrator | Confirm one published change against current membership |
| `PATCH /v1/tenants/{t}`, `DELETE /v1/tenants/{t}` | Administrator | Change hostnames, quotas, default limits, outbound policy and network grant; delete the tenant record, credentials and eligible code objects; retained durable history is described in section 6 |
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

Below `/v1/tenants/{t}/`, a tenant that is being deleted accepts only reads: a write is refused with `409 CONFLICT` (`tenant <t> is being deleted`).

**The status answer** names the answering control plane (`apiserver`: its version, its instance and when it started; for the administrator also `storageEndpoint` and `pathRouting`), the caller, the desired state's revisions as this control plane's mirror holds them -- `storage.tenantsRevision` and `storage.credentialsRevision`, with `storage.client`, what its object store client met (requests, retries, timeouts, creates decided by reading back) -- and every member. Two fields of earlier versions stay, always `null`: `etcdRevision`, and the administrator view's `apiserver.etcdEndpoint`. Both `/v1/status` and `/v1/nodes` answer from the object store's `members/` listing and each live member's ETag-cached `members/<nodeId>/<epoch>.summary` object (and `members/<nodeId>/<epoch>.suspects` for `/v1/nodes`), without calling `GET /__coworkerd/state` on nodes (`GET /__coworkerd/state` stays on each node for inspecting one node directly). Every node entry carries `summaryAgeMs` (how old the summary is by the store's clock, advancing on the monotonic clock during a store outage, or `null` when no summary has been read); administrator views also carry `backend` (`objectStore`) and `lastHeartbeatAgeMs`. `reachable` is `true` when the member's heartbeat, at its current age, is within `membership.ttlSeconds + membership.livenessGraceMs` and its summary could be read; during a store outage, once the heartbeat age exceeds that limit, `reachable` becomes `false` with a `problem` naming since when the store could not be read while the last known fields and `summaryAgeMs` remain in the answer (and `cowctl status` / `cowctl node list` print them with their age). A live member without a summary object reports `reachable: false`, `summaryAgeMs: null`, and a `problem` naming the missing summary; one whose heartbeat object cannot be read or is invalid stays in the answer with `reachable: false` and a `problem` rather than disappearing. Members carry `storage.appliedTenantsRevision` whenever a summary is present -- the tenant index revision the node has applied, which `cowctl deploy`, `rollback` and `secret put` wait for (section 6). In `/v1/nodes`, `suspects` is `null` when a listed `.suspects` object cannot be read or parsed and no cached copy is available (otherwise a list of active entries, `[]` when none is present), and `usage` and `tenants` stay present as `null` (per-tenant usage is served by `GET /v1/usage` and `GET /v1/tenants/{t}/usage`, keeping per-tenant data out of `.summary`).

**The control plane keeps no state of its own; it holds a mirror.** At startup it reads the whole desired state from the object store -- the cluster's marker, the tenant index, every manifest the index names and the credentials index -- and refuses to start on a bucket without the marker. Every authentication, and every read of tenants, credentials and secrets' names, is answered from that mirror, so those reads go on while the store cannot be reached, and every write updates the mirror as it commits; a read of a tenant's Workers also needs their version definitions, which the control plane fetches from the store the first time it needs them and keeps -- until then that read answers `503 STORAGE_UNAVAILABLE` while the store cannot be reached. Every `control.pollIntervalMs` (5 s) it reads the two indexes' hints again and reads what another control plane on the same bucket changed. It can be stopped at any time: an interrupted request leaves at most immutable objects, or a committed revision whose hint or tenant index entry is still missing, which the next poll of any control plane on the bucket, or the next start of one, completes -- never a half-written change; an interrupted deletion leaves the tenant `deleting` until it is deleted again (section 6). It is not on the request path: a cluster serves calls while the control plane is down, and only changes wait. The members and their state summaries come from the store too: a listing of `members/`, each epoch's heartbeat once for the address, and ETag-cached `.summary` and `.suspects` objects; direct calls from the control plane to nodes are limited to one-off operations (trial loads, SQL statements, live logs, and per-namespace object inspection).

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
`--no-private-network` set or clear the grant. `cowctl tenant get T --json` shows the response allowed
by its credential. Store credentials used by the policy in that Worker's secret bindings.

### Deployment confirmation in 0.7

A published change has a `change` object with a 16-digit lowercase hexadecimal `writer` and a positive
decimal string `sequence`. Keep both strings intact. A tenant manifest revision identifies the tenant's
state and cannot tell whether a node processed that change.

A deployment that returns `503 DEPLOYMENT_OUTCOME_UNKNOWN` can have committed. When the manifest
attempt is known, the response includes `tenantId` and `attemptedRevision`, a decimal string.
For example, `{"code":"DEPLOYMENT_OUTCOME_UNKNOWN","tenantId":"shop","attemptedRevision":"42"}`
identifies the revision the writer tried to create. Another writer may have won that revision.
Read the tenant's current state before deciding what to do. The response supplies no `change`
to wait for. Never replay an uncertain edit automatically.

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
- **Tenant credentials** in 0.7 are `cwk_<tenant id>_<keyId>_<secret>`. The key id is 16 lowercase hexadecimal digits and the secret is 64. Save the token at issuance. The credential record stores the hash of the secret.
- Resolve the credential within the tenant named in the token. Check revocation, expiry and the tenant's active state. A note cannot change the scope of a credential.
- `401 UNAUTHORIZED` answers a missing, malformed, unknown, revoked or expired credential, always with the same reason; only the control plane's log line says which. `403 FORBIDDEN` answers a credential whose scope is not enough: another tenant, or an administrator's endpoint.
- `cowctl` reads a credential only from `COWCTL_TOKEN` or the credential file its `cowctl.json` names (default `~/.cowctl/token`), never from its command line, where other users could see it.

## 4. Writers of the desired state

The control plane writes the desired state -- the tenant index, the tenants' manifests and the credentials index under `cluster/` and `tenants/` in the bucket -- and so does the operations tool (`coworkerd-apiserver tool init`, `apply`, `upsert`, `remove`, `secret`), with the same deploy identity and the same protocol: compose's `init` step runs `tool init` for the marker and the empty indexes -- only `init` creates the marker: the tool's other commands refuse a bucket without it and name the bucket -- and a running control plane sees the tool's writes through its poll. The store's identities keep the nodes out: a node's identity reads the deployment state and the tenants but not the credentials, and writes its own membership and usage plus Durable Object ownership and data prefixes. Each change of a tenant is its manifest's next revision, computed from the mirror and created only if absent, so it commits whole or not at all; when another writer created that revision first, the change is read and computed again -- up to 9 attempts for uploads, activations, route changes, Worker removals and secrets, and 8 for the other changes, with jittered pauses -- before it gives up before creating the manifest with `409 CONFLICT` and nothing written (the operations tool's `apply` tries once unless `--max-retries` says otherwise) (a secret's write whose failure reason would contain the value -- one of 8 bytes or more -- answers `422 SECRET_REFUSED`, the reason withheld). A change is complete, and answered as done, once it is visible: its revision created, the hint naming it and the tenant index naming it; when the hint or the index cannot be written after the revision was created, uploads (including those without activation), activations and route changes answer `503 DEPLOYMENT_OUTCOME_UNKNOWN`; other writes retain their existing error. The revision stays, and the next write, the next poll or the next start of a control plane completes it (a request repeated meanwhile finds its change made and completes it too). The tenant's record is part of the manifest a change writes, so a write that began before the tenant was marked `deleting` meets the deletion's revision, reads it and is refused. In one control plane the changes of one tenant wait for each other, and changes of different tenants do not, apart from queueing for the tenant index's next revision. The checks that span tenants -- a hostname belongs to one tenant, no route of another tenant is taken over -- are made against the mirror before the write, and the hostnames once more in the tenant index's own turn, where every tenant's entry meets: a tenant's revision that would give it a hostname another tenant's entry holds is refused there with `409 CONFLICT`, and the tenant goes back to the revision the index names (a tenant just created is removed again). The quotas too are checked against one read of the mirror before the write, so concurrent requests can together take a tenant over `workers`, `versionsPerWorker` or `secrets`. The object cleanup of a version's or a tenant's deletion removes an object only when no definition the mirror holds references it and the store's clock says it is older than `control.cleanupGraceMs` (1 hour); a younger one is listed below `cluster/cleanup/` and removed by a later sweep of the control plane if it is still unreferenced. An upload that finds an object present writes it again when it is older than half that grace, and once its manifest is committed checks every object it found and writes a missing one again, so an upload and a cleanup that meet do not leave a definition without its objects. [Cluster state](cluster-state.md) describes the layout, the identities and the write protocol.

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
| `durableObjectBytes` | 10737418240 | By the node that owns an object's shard, at the moment a write would be made durable: past it the write answers `422 QUOTA_EXCEEDED` and reads go on. What the tenant holds is what the nodes publish of their own objects (`nodes/<id>/durable-usage`, every `durableObjects.usagePublishMs`), so enforcement uses a lagging estimate and can overshoot, rather than an exact distributed byte counter; the objects of a deleted namespace or database stop counting |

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

- **Upload** (`PUT .../versions/{v}`): the package is a [tar archive of a manifest and the version's files](#61-upload-archive). The control plane validates it (format, names, sizes, compatibility date and flags, quotas), stores its modules and assets in object storage by hash, writes the definition `definitions/<hash>` (created only if absent; an existing one must hold the same bytes), and, when the upload activates the version, has a node **trial-load** it in a quarantine process before the tenant's manifest names it: an active version exists only if it loads (one with only static assets has nothing to load and is not tried). A failed trial load answers `422 LOAD_FAILED` with a category; when no node can try, the answer is `503 TRIAL_UNAVAILABLE`.
- **Versions are immutable.** A version id that already has a different definition is refused (`409 VERSION_EXISTS`); uploading the same content again keeps the definition; an activating upload may still change Worker limits. `cowctl deploy` names versions `v1`, `v2`, ... by itself and takes the next number on a conflict.
- **Upload and activate** (`?activate=true`) is checked before anything is published: the Worker must be valid afterwards -- every declared secret has a value, every Binding target is valid and has Worker code, the closure has at most 64 Workers -- and the activation must not invalidate any other active Worker. A violation returns `422 DEPLOYMENT_REFUSED`. A failure of the object store is `503 STORAGE_UNAVAILABLE`, told by the failure's kind rather than by the words of its reason, so a refusal whose reason mentions the store is 422 like any other. An upload without it publishes the version without a trial load and checks none of this -- its activation does both (the answer's `record.trial` is `{"enabled":false,"atActivation":true}`) -- and lists no routes: one whose manifest lists routes or Worker limits is refused with `400 INVALID_REQUEST`, since routes are written by an activating upload or `PUT .../routes`.
- **Activate** (`:activate`) moves the active pointer to a version uploaded before and keeps the Worker's routes; it is validated like an activating upload and trial-loads the version again unless it is already active with unchanged limits, or has only static assets. A rollback is activating an older version.
- **The nodes follow** within a poll interval: each node reads the tenant index's hint every `desiredState.pollIntervalMs` (5 s) and applies what changed, so for up to that long after an answer a node may still serve the previous version, or answer `404 ROUTE_NOT_FOUND` for a new route ([cluster state](cluster-state.md), section 4). Each node reports the tenant index revision it has applied (`storage.appliedTenantsRevision` in `/v1/nodes` and the status answer), and `cowctl deploy`, `rollback` and `secret put` wait until every node that is not draining reports at least the answer's `revision` -- at most 15 s, after which they name the nodes still behind and succeed all the same; `--no-wait` returns at once.

An upload (including `?activate=false`), activation or `PUT …/routes` can answer `503 DEPLOYMENT_OUTCOME_UNKNOWN` if the manifest write may have applied but its read-back, hint, index, or post-commit object repair cannot be confirmed. This includes exhausting the index's attempts after the manifest committed. A hostname refusal whose revert completed remains `409 CONFLICT`. A lost create reply whose read-back matches the submitted bytes still succeeds. A 404 after a gateway failure does not rule out an earlier PUT finishing later.

From 0.6.3 this code takes over the uncertain deployment outcomes previously reported as `STORAGE_UNAVAILABLE` through 0.6.2. A failure known to precede the manifest write keeps its existing code. It is safe to repeat the same package and options with `cowctl deploy --version vN …`, or the same `cowctl rollback vN`. The CLI prints this command and exits with 3. `cowctl versions` reads the control plane's mirror; absence there does not prove the store lacks the version. Same-version resubmission completes unfinished publication without creating a second version. With one writer it adds no manifest revision when the change is already current; after another writer changed the active pointer, repeating the activation can create a new revision restoring the requested version.

- **Delete a version**: only an inactive one. First the objects in object storage that no other definition of any tenant references go -- modules, then packages and bundles, then the definition, so that a cleanup stopped half way finds the rest again; then the version leaves the manifest. An object younger than `control.cleanupGraceMs` (1 hour, by the store's clock), and every candidate while a remaining definition cannot be read, is not removed but listed for the control plane's sweep (`cluster/cleanup/`), which removes it later if nothing references it then; modules stay, with the packages that list them, when more than 1,000 packages remain or a remaining package's manifest cannot be read, and are listed the same way. When the store cannot be reached or refuses a removal, the answer is `503 STORAGE_UNAVAILABLE` and the version stays in the manifest: deleting it again goes on. Nothing is cleaned when the deleted version's own definition cannot be read. The answer's `objects` counts what was deleted, kept (still referenced) and deferred (`deferredObjects`).
- **Remove a Worker** (`DELETE .../workers/{w}`). Removing an active Worker clears its active pointer and routes. Its versions and secrets stay. An empty entry has no active version, stored version, secret or namespace entry. Deleting it succeeds and releases the name and its quota slot. Any other Worker without an active version returns `404`.
  The control plane refuses removal while another active Worker binds the target, even if that Worker is invalid. An inactive reference alone does not block removal. The tenant's outbound setting is separate.
- **Delete a tenant (0.7).** Deletion starts purging data immediately. The tenant stops serving, its namespaces and credentials are removed and the permanent deletion mark prevents reuse of the id. Retry an interrupted deletion to finish it. Worker names can be reused after deletion within a live tenant. Class and database names become available after namespace deletion completes, with fresh namespace ids.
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

## 8. Secrets

- **Storage.** A secret's value is stored in the Worker's entry of the tenant's manifest, sealed with AES-256-GCM under the cluster's secrets key: a random 96-bit nonce per value, the additional data `<tenant>/<worker>/<name>`, and the ciphertext with its 16-byte tag in base64. The key is a file `{"key":"<64 hexadecimal digits>"}` readable only by its owner, named by `secrets.keyFile` (or `COWORKERD_SECRETS_KEY_FILE`); the control plane seals with it and every node opens with it, and compose's `secrets` step generates it and gives the control plane and every node a copy. Neither the object store nor its identities ever see a value in the clear; state endpoints and logs name the key only by a fingerprint.
- **API.** `PUT .../secrets/{name}` sets the request body as the value; a name is a JavaScript identifier, and a value is at most 5 KiB of UTF-8 without NUL. The control plane refuses `DELETE` if the active version declares the secret, even if that version is invalid. A declaration in an inactive version alone does not block deletion. `GET .../secrets` lists names, lengths and when they were set; none of the platform's own answers, log lines or state endpoints shows a value.
- **Use.** A version declares the names it reads, at most 64; a Worker whose active version declares a secret without a value is invalid and not served, and so is one whose value does not open with the node's key -- the node's state names the secret, never its value. Values reach a Worker's `env` when its isolate loads on the executing node, which opens them from its own view of the desired state and hands them to its own workerd process with each dispatch; they never travel with a call to another node. An isolate keeps the values it loaded with until it is replaced.

## 9. Usage

### 0.7 usage replies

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

### Before the 0.7 cutover

Every node counts, per tenant and UTC hour: requests (each execution of one of the tenant's Workers, Binding calls included), CPU milliseconds, egress bytes, log lines kept and isolate time (resident isolates sampled every second). Every `usage.flushIntervalMs` (one minute) it writes each hour whose counts changed as one object below its own prefix, `nodes/<nodeId>/usage/<hour>`, holding every tenant of that hour, so while the store takes the writes a node that stops loses at most that much (counts whose writes failed stay in memory until a later write takes them; one that cannot read its hour's object at startup defers writing that hour, retries the read before later flushes and adds its new counts to the recovered values); a draining node writes its last counts before it leaves. Each node removes its own objects older than `usage.retentionHours` (31 days), and the control plane removes every node's at its start and once a day, those of departed nodes included. The usage endpoints list `nodes/` and `members/`, read the objects of the hours in range -- each again only when its ETag changed -- and sum them over whole UTC hours of a range of at most a year -- `?from=&to=` in Unix milliseconds, `to` exclusive, the last 24 hours by default, and `by=hour`, the only grouping; the answer's `nodes` are the nodes named in either listing. So the history does not depend on the control plane. When the store cannot be read, the usage endpoints answer `503 STORAGE_UNAVAILABLE`, and a tenant's `usageLast24h` is `null`.

## 10. Logs

Each node keeps the latest log lines of every tenant on its local disk, within the tenant's log quota ([process isolation](process-isolation.md), section 10). `GET .../logs` asks every node for the Worker's lines at once, each within `control.serverTimeoutMs` (2 s), and merges them by time -- `since` (Unix milliseconds) and `limit` (1 to 5000, default 200: the newest lines of all nodes together) narrow them; a node that does not answer is listed as unreachable. With `follow`, the answer is a stream of server-sent events (`text/event-stream`) that the control plane fills by asking every node for new lines every 500 ms.

A node keeps its history epoch on restart with the same files. Its next sequence can skip numbers, including after a restart. A follower continues with its existing per-node cursor. A new history has a new epoch. The retained byte count includes recovered entries. Counts of kept, dropped, truncated and evicted lines start with the drainer, so recovery adds no second usage charge for a line.

## 11. The version promise

From 0.3.0, `/v1` changes only by adding fields and endpoints until 1.0, and error codes keep their meanings; removing something or changing its meaning goes into a new prefix. A field whose source went away stays, `null`: `etcdRevision` and `apiserver.etcdEndpoint` of the status answer. `ETCD_UNAVAILABLE`, which 0.3 answered on every endpoint while etcd could not be reached, is no longer answered: 0.4 answers most reads from the control plane's mirror, and the writes, the usage endpoints and a read of Workers whose definitions this control plane has not fetched yet (section 2) answer `503 STORAGE_UNAVAILABLE` while the object store cannot be reached.

## 12. Durable Object and database operations

Class namespaces are created by deploying migrations, not by a separate create endpoint. `GET /v1/tenants/{t}/workers/{w}/namespaces` lists them; `GET .../namespaces/{class}` reports the namespace, shard owners and approximate live object / byte totals from the nodes; `DELETE .../namespaces/{class}` marks it deleting. `cowctl do list` and `cowctl do inspect <class>` use these endpoints.

`POST /v1/tenants/{t}/databases/{d}` creates a tenant-scoped database (an already active database is returned unchanged). `GET` of that path reads its record, `GET .../databases` lists records, and `DELETE` marks it deleting. `POST .../databases/{d}/query` routes SQL to its object; bodies and answers use the D1 SQL protocol with row objects. `/execute` is not a public route, and `resultsFormat` is ignored. See the [database guide](guide/databases.md). The namespace quota includes databases and deleting namespaces. In 0.7 deletion begins the purge immediately. Wait for it to complete before reusing the database name.

Create and delete return `tenantIndexRevision`, the decimal string compared to each node's `storage.appliedTenantsRevision` in `/v1/status`. The existing numeric `revision` is the tenant manifest revision and is omitted when create returns an already active database.

| Failure | HTTP / code | Meaning |
| --- | --- | --- |
| Missing Worker, class namespace or database record | 404 `NOT_FOUND` | No such resource in this tenant |
| Namespace quota exceeded | 422 `QUOTA_EXCEEDED` | Includes namespaces retained as deleting |
| Object or database over its configured byte cap | 413 `DO_OBJECT_TOO_LARGE` | Refused at durability confirmation; reads remain available |
| Tenant over its estimated storage quota | 422 `QUOTA_EXCEEDED` | Writes refused at durability confirmation |
| No live owner / expired owner / recovery in progress | 503 `DO_UNAVAILABLE`, `DO_OWNER_EXPIRED`, `DO_RECOVERING` | Retry according to [error semantics](guide/errors.md) |
| Non-atomic conditional-create store | 503 `DO_UNSUPPORTED_STORE` | Durable Objects cannot be served on this store |
| Confirmation / storage failure | 503 `STORAGE_UNAVAILABLE` | A failed call can have changed local state; inspect before retrying non-idempotent operations |

A SQL statement error is a D1 `{success:false,error}` answer, not necessarily an HTTP error. The public SQL route only forwards status-200 node answers; after a non-200 answer or transport error it tries other members, then answers `503 STORAGE_UNAVAILABLE` if none succeeds. This collapses platform codes and can repeat a non-idempotent statement after an uncertain result. HTTP SQL uses the caller's admin or tenant credential and cannot cross the tenant boundary. `/v1` retains its existing fields and adds these endpoints / fields for 0.5.


## Database time travel

All operations use the existing tenant authorization. The source must be an active database of the path's tenant.

- `GET /v1/tenants/{tenant}/databases/{database}/time-travel/info[?timestamp=<Unix-ms>|bookmark=<opaque-token>]`
  returns `{database,point:{revision,writtenAtUnixMs,bookmark}}`; numbers in `point` are decimal strings.
  Without a selector, `point` is the latest published revision. Timestamp resolution uses exact revision GETs, no listing.
  Each lookup has at most 128 history GETs (256 HTTP attempts including one retry per GET), including latest lookup.
  Exceeding this returns 422 `HISTORY_READ_LIMIT`; retry the same request to continue from cached owner intervals.
  A revision is fetched at most once per request. The control plane retains up to 64 library caches, each with 256
  immutable revision records, 128 owner boundaries and 16 unfinished timestamp searches. Deletion/recreation invalidates
  the cache; restart or eviction starts afresh. Eviction first selects the requesting tenant's own oldest cache.
  Continuation checkpoints are saved only after an owner interval has been excluded. A bookmark needs at most one GET.
- `POST /v1/tenants/{tenant}/databases/{database}/time-travel/restore` takes
  `{name,operationId,bookmark}` or `{name,operationId,timestamp:"<Unix-ms>"}`.
  It prechecks name/quota and starts the target owner. An existing manifest 1 with no manifest 2 goes directly to
  full content verification and registration without restarting node materialization. It returns `{known:true,operationId,phase:"started",point}`
  or the completed answer below. Concurrent starts for an operation already verifying its target return `phase:"registering"`.
  `operationId` is a client-generated random 16–128-character alphanumeric/hyphen id.
  Additional caller-supplied namespace ids are never used.
- `GET /v1/tenants/{tenant}/database-restores/{operationId}` returns `{known:false}` after memory state is lost,
  or `{known:true,operationId,phase,point,node}` while working. A node failure has `phase:"failed"`, with
  `node.errorCode`, `node.error`, `node.resource`, `node.required` and `node.limit`. Completion is
  `{known:true,phase:"completed",operationId,database,namespaceId,point}` after exact manifest verification and conditional
  registration. Verification checks manifest identity/digest, the complete snapshot index and HEAD lengths for every
  part after the node reports completion. When a repeated start discovers manifest 1 itself, it also downloads and hashes
  all parts before registration. A competing name/quota change can still refuse registration. Retry the start with the same bookmark/id.

Target N is HMAC-SHA256 of the canonical tuple tenant, source N, revision, raw-manifest SHA-256 and operation id.
Each UTF-8 field is encoded as decimal byte-length, `:`, and bytes; revision is canonical decimal. The subkey is
HMAC-SHA256 of the existing secrets master key with domain `coworkerd/d1-time-travel/namespace/v1`; it never leaves
control-plane computation. Registration recomputes N and checks the tenant-scoped namespace inside the tenant conditional update; the index does not scan unrelated tenants.
The old arbitrary-N `tool database-register` has been removed. No persistent job table or directory state is added.

Restore intents are bounded to 16 pending requests per tenant and 1024 overall. Unfinished idle entries expire
after 60 seconds, terminal receipts after 10 minutes (or earlier eviction); progress polling and the start before its first await refresh activity. Active starts pin their shared entry;
concurrent unaccepted callers cannot remove one another's entry, and a retry clears the cached failure.
A request accepted by no node is not cached. Per-tenant saturation returns 429 RESTORE_BUSY; a full global cache
returns 503 RESTORE_BUSY. Malformed restore JSON or non-string/missing required fields return 400 INVALID_REQUEST;
unsupported methods on info/restore return 405. Repeating a registered operation still requires an active source.
