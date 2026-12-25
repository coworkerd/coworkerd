# Egress and authentication

This document is for operators and security reviewers. It describes how tenant code reaches the network -- through one policy point per node, with built-in refusals, pinned resolution, tenant outbound Workers, limits and metering -- and how the components authenticate each other: the signed peer connection, an object storage identity for every node and one for the control plane, the secrets key, the management token and the `/v1` credentials. Section 10 describes tenant outbound Workers and migration. The configuration keys and their defaults are in the [installation guide](guide/install.md), section 5, and its sections 11 and 12 describe egress and the cluster key; the errors tenant code sees are in [error codes](guide/errors.md), section 5.

## 1. What has to hold

- Tenant code must never reach the cluster's own services -- object storage, the peer and management ports, the control plane -- whatever address or name it uses.
- Tenant code reaches the rest of the network only through a point that can apply the platform's policy and meter it per tenant.
- Every channel between components has a credential of its own, so being on the cluster's network is not enough to use it -- though the object store may serve more than its S3 interface (section 5). The cluster key is optional, with a startup warning when absent. The management token is required unless `management.allowWithoutToken: true` explicitly opens those endpoints. Compose sets all of this up. The admin credential, the object storage credentials and the secrets key are required: without them the component does not start.

Egress and authentication depend on each other: opening the network to tenants without authenticated back ends would let tenant code talk to them directly.

## 2. The policy point

The threaded kernel binds an isolate's global outbound to the Worker's full name and version when the isolate loads. For `fetch()`, the kernel forwards the request to the node's egress service on the Unix socket `<stack>/run/egress.sock`, adding a header with its process's egress token; the node opens the connection itself, TLS included, and relays the answer.

- **Attribution.** Every workerd generation has its own random egress token. The node accepts a request only with a live process's token and a valid Worker name, and the tenant is the first part of that name; anything else is refused as `unknown-source`.
- **No identity leaves the node.** The node adds no header of its own and drops its egress headers and the hop-by-hop ones in both directions; a platform service that needs to recognise a tenant uses the tenant's own credentials.
- **No other way out.** With the sandbox active a workerd process has no usable network: its own network namespace has no route and only a loopback device, which is down (a kernel with tunnel drivers loaded adds their inert devices); without it, the only route out for tenant code is still this entry point, because that is how workerd is configured, not because the process could not reach the network.
- `egress.mode` `off` keeps the policy point but refuses every request (`EGRESS_DENIED: egress-off`): an isolate always has an outbound, so a throw after `passThroughOnException` fails that request alone instead of ending the shared workerd process.

## 3. Policy, limits and metering

### Destinations

**Refused whatever a rule says**: the cluster's own addresses on any port; the cloud metadata addresses on the node's list (`169.254.169.254`, `169.254.170.2`, `169.254.169.253`, `100.100.100.200`, `168.63.129.16`, and in IPv6 Amazon's `fd00:ec2::254`, `fd00:ec2::253`, `fd00:ec2::123` and `fd00:ec2::23`, Compute Engine's `fd20:ce::254`, Akamai's `fd00:a9fe:a9fe::1` and Oracle Cloud's `fd00:c1::a9fe:a9fe`); unspecified, loopback and link-local addresses; the reserved ranges on its list -- documentation ranges, multicast and the rest of IPv6 outside the global unicast space among them. An IPv6 metadata address in the unique-local range that is not on the list counts as a private network. An IPv6 form that carries an IPv4 address -- IPv4-mapped, NAT64's well-known prefix `64:ff9b::/96`, 6to4, and the local-use NAT64 prefix `64:ff9b:1::/48` at every place RFC 6052 allows in it -- is judged as that IPv4 address, by every reading when it has several, and each must pass.

**The cluster's own addresses** are every interface address of the node, its listen, peer and advertised addresses, every member's advertised address, the object storage endpoint, the addresses every control plane registers in object storage (`members/control-plane-<id>`, written before startup completes, renewed every 10 s, removed on clean shutdown, pruned after 24 hours; nodes read the 16 most recently renewed registrations with their existing `members/` listing before opening tenant ingress, cache each body by ETag, keep the last set across listing or read failures, and drop an entry once it is more than 10 minutes old by the store's clock and listings have succeeded continuously for at least 30 s), and `egress.clusterAddresses` -- addresses, CIDRs or names, for the control plane, load balancers and networks a node cannot see by itself. The node refreshes this set every 5 seconds and when membership changes. It resolves names in parallel, allowing up to 2 s per name. A `fetch()` request uses the current set without waiting for a refresh. For raw TCP the node checks the destination again after connecting, refreshing the set if membership changed.

On private addresses, ports 8930 and 8934 are reserved for both `fetch()`
and raw TCP. Raw TCP also refuses configured ingress ports on private
addresses. It refuses 8934 and configured peer ports on all addresses.
Follow the [cluster address checklist](guide/outbound-tcp.md#cluster-addresses)
on every node, including additional addresses, DNS aliases and NAT64 prefixes.
Once the prefix of a translator is listed, tenants reach nothing through it,
public addresses included.

**Private networks for `fetch()`** (RFC 1918, 100.64.0.0/10, 198.18.0.0/15, IPv6 ULA and site-local)
require the administrator-set tenant record `egress.privateNetwork: true`. A grant also permits public
addresses on other ports regardless of the direct default policy. It never opens the unconditional
refusals above, including IPv4 addresses carried inside IPv6. Without a grant, `defaultPolicy: public`
allows only `publicPorts` of public addresses; `deny` allows no physical destination.

**Tenant policies** are outbound Workers attached through the administrator API. The policy can answer,
refuse, transform or forward a request. Its own network fetch uses the policy tenant's grant and the
node's built-in checks. Customer rate/concurrency and byte accounting stay attributed to the customer.
There are no node-configured tenant allow/deny lists or per-tenant rate overrides. See section 10 and
[the runnable example](../examples/outbound-allowlist/README.md).

**Resolution and pinning.** The node resolves names itself and checks **every** address of the answer; it connects only to checked addresses, never resolving the name again for the connection. A resolution is reused for at most `egress.dnsCacheMs` (10 s) -- a fixed bound, since the system resolver reports no TTL -- so a name later pointed at an ungranted private address is refused at the next resolution. A tenant has at most 8 resolutions running at once, and all tenants together 32; more wait, within their request's deadline. The names of the cluster have 16 places of their own, at most 4 for one name. A resolution whose request's deadline passed holds its place until the resolver answers. In the node state, `egress.dns` has `resolverThreads`, `resolverTenants` and `resolverWaits`. The node follows no redirect: tenant code's `fetch` follows each hop as a new request through the policy point, checked again.

**Protocols.** The node uses a separate connection for each HTTP or HTTPS request,
relays WebSocket messages and supports [outbound TCP](#outbound-tcp) with `connect()`
when enabled. The node verifies HTTPS destinations against the system's root certificates (unless `egress.systemTrustStore` is false) and the PEM file `egress.caFile`.

### Outbound TCP

In the 0.7.4 image, `connect()` uses the same egress service as `fetch()`.
The node opens a TCP connection and relays bytes. For direct TLS and for
upgrades with `startTls()`, the kernel verifies the server certificate using
the trust roots the node supplies at startup.

Both TCP port lists start empty. Public addresses require `defaultPolicy: public`
and a port in `egress.tcpPublicPorts`. Private addresses require the tenant's
`egress.privateNetwork` grant and a port in `egress.tcpPrivatePorts`. The grant
alone opens no TCP ports. The unconditional refusals above still apply.
Upgrade every node before opening ports. Use the same lists on every node.
See the [PostgreSQL walkthrough](guide/outbound-tcp.md) and the
[per-tenant and node limits](guide/outbound-tcp.md#connection-limits).

**Open connections.** The node rechecks raw TCP connections and normally
resets them if the tenant is deleted, a required private network grant is revoked,
the tenant gets an outbound Worker or the destination becomes a cluster
address. See the [connection log rules](guide/outbound-tcp.md#when-an-open-connection-ends)
and the tenant deletion limitation on nodes serving more than 256 tenants.
This does not hold for `fetch()`: a call that is already running
[keeps the grant until it ends](guide/outbound-tcp.md#take-the-grant-back).

**Unresolved cluster endpoints.** For `EGRESS_DENIED: cluster`, check the
cluster exclusions. For `EGRESS_DENIED: cluster-name-unresolved` (403),
check `egress.cluster.unresolvedNames` in the node state. A cluster name
without a port blocks all new raw TCP connections on that node until it
first resolves. The node lists these names and their sources in
`egress.cluster.tcpClosedBy` and logs `"tcpPortsRefused":"all"`.
While a name with a port fails to resolve, the node refuses new raw TCP
connections on every cluster endpoint port for all tenants and destinations.
If the object store uses port 443, this includes unrelated servers on 443. These DNS
restrictions do not change `fetch()`. The node logs the affected name.
For a name with a port, look for an entry like this.

```text
[egress] {"event":"cluster-name","name":"apiserver","resolved":false,"tcpPortsRefused":"443,8930,8934,8940"}
```

The example shows the relevant fields. The node logs `"resolved":true` when
the name resolves again.

**Closing a raw socket in 0.7.4.** Use `await writer.write(data)` for each
write, then `await writer.close()`, then `await socket.close()`. If you
close the socket too early, the target may receive only part of the data
or zero bytes. The target can still see a normal end of stream, and
`socket.close()` can still resolve. See the [example](guide/outbound-tcp.md#closing-a-raw-socket).

**Closing without a reply.** Once the sender closes the socket, the node has at
most `egress.timeoutMs` (30 s by default) to deliver any remaining bytes. Further
progress does not extend the deadline. A slow receiver may get only a prefix
followed by a reset. The receiving application can still report a normal end
of stream. Check the message length or end marker at the receiver. When the
protocol provides a final response, read it before closing.

On a cut, the [TCP contract](https://github.com/coworkerd/coworkerd/issues/950#issuecomment-8037388188)
specifies a 50 ms pause after the target acknowledges the data and before the
node sends the reset. The pause counts against the existing deadline and
helps the receiver distinguish a reset from a normal end. It provides no
delivery guarantee. A normal close has no such pause.

### Limits and metering for HTTP and WebSocket

- `egress.concurrency` limits requests in flight per tenant and node. A request counts as in flight until its body or WebSocket session ends.
  `egress.requestsPerSecond` limits request starts per tenant and node with a token bucket. Both are off at their default of `0`.
  A positive value enables that limit independently and exceeding it returns `EGRESS_DENIED: concurrency-limit` or `EGRESS_DENIED: rate-limit`.
  The node settings apply independently to every tenant; there are no per-tenant configuration overrides.
- `egress.timeoutMs` (30 s) bounds resolution, connecting, TLS and the response headers together, and then each read of either body; WebSocket messages have no timeout.
- The bytes of request and response bodies, and of WebSocket messages, count into the tenant's usage as egress bytes.
- Every request has an `[egress]` line in the node's log -- tenant, Worker, host, port, address, result, rule, status, bytes, duration -- outside the tenant's log; refusals for concurrency and rate are logged at most once per second per tenant, while the counters miss none.
- A refusal is an exception thrown by `fetch`, whose message is the code and the rule or class only (`EGRESS_DENIED: private-network`, `EGRESS_FAILED: dns`), never an address or a name inside the cluster.

## 4. Peer connections: the cluster key

A node calls another over one Cap'n Proto session per peer, opened by an HTTP CONNECT to the peer listener; the node signs that CONNECT with the first key of the cluster key file (`peerAuth.keyFile`): HMAC-SHA256 over the method, the path, the target node's id, a timestamp, a nonce and the body's hash. The calls inside the session are not signed one by one. The listener accepts the session only with a known key, its own id as the target, a timestamp within `peerAuth.windowMs` (30 s) of its clock, a valid signature and a nonce it has not seen; anything else gets 401 and a `[peer-auth]` line with the reason (`unknown-key`, `wrong-target`, `expired`, `replayed` and others). A CONNECT that names another host than `coworkerd-peer` fails before the check.

- **Rotation without interruption.** The file holds one or two keys: the first signs, both are accepted. Adding a key second, making it the first and removing the other -- each step on every node before the next -- changes the key without failing a call, except a call still running, one window after the removal, on a session opened with the old key; compose's `secrets` service has a command for each step.
- **Reloading.** The node checks the file every second and rereads it when it changes; when the new file cannot be read, it keeps the keys it has. A new signing key makes the node open new connections; sessions established with a key that left the file are closed one window later.
- **The file must be private**: a key file with any group or other permission stops the node at its start.
- Clocks of all nodes have to agree within the window (NTP).
- Without a key file, peer connections are not authenticated and the node warns at startup.

The peer listener also accepts HTTP requests from the control plane for activation
trials, database operations, logs and state. The [management token](#7-the-management-token-and-v1-credentials)
authenticates these requests. Keep the listener on the private network. The peer session
signature does not cover these HTTP calls.

Signing keeps the peer session closed to anything that can reach the port but does not hold the key, tenant code included. It is not mTLS: every node holds the same key, so a node that has it can act as any node.

### 4.1. Activation trials

Both the peer and ingress listeners accept the same management token for
`POST /__coworkerd/trial-load`. File deployments take a JSON object up to
8,192 bytes naming the Worker, version and definition. A node using bucket
storage takes `application/x-ndjson`. Only the first record ends in LF.

| Record | Required fields | Maximum size |
| --- | --- | --- |
| Request | `workerId` (full tenant/Worker name), `contentHash` (stored package SHA-256), `revision` (base tenant revision), `timeoutMs` (1 through 60,000). Both numbers are exact integers. | 8,192 bytes including LF |
| Proposal | The exact [tenant manifest encoding](bucket-format.md) for revision `revision + 1` with the base computation id and sealed secrets | One manifest read budget, 8 MiB by default |

The node verifies the base and package. It resolves every pointer, route,
limit and binding from the private proposal, including bindings to other
unpublished Workers. It checks the base again after waiting for a policy
provider. It never publishes the proposal. A malformed request, wrong base
identity or package mismatch gets 400. Exceeding either size gets 413.

One deployment sends a request at a time. Two simultaneous deployments
can occupy the node's two trial slots across both listeners. A third
request gets 503 before the node reads its body and can try another node.
Body reads have a 60-second deadline. Completion or cancellation releases
the slot. Long version histories can bring each proposal close to the
manifest budget. At the default, the two encoded requests together can
reach 16 MiB plus 16 KiB. Decoded views, verified code and runtime memory
are additional.

### 4.2. Database requests in 0.7

The control plane authenticates the caller and checks the tenant before it contacts a node.
It sends the management token to the node and keeps the caller's credential out of the request.
Each internal POST starts with
`/__coworkerd/databases/{tenant}/{database}/{namespaceId}/`. The registered namespace id
distinguishes a database from a later database with the same name.

| Suffix | Binding and result |
| --- | --- |
| `query` | Send one statement to the selected database. A lost answer after dispatch yields `RESULT_UNCERTAIN`. Do not automatically replay the statement. |
| `restore-point` | Select a retained file end for the source. The bookmark and source time come from the same verified image. An incomplete read cannot establish absence. |
| `restore/{operationId}` | Name the reserved destination. Only its owner may copy the fixed point under a live grant. An explicit `RESTORE_NOT_OWNER` refusal permits trying another member. |

The tenant writer activates the copy only after verifying the response for the same
destination and operation. The destination's first file sets its own time. After an
uncertain response, check the [live receipt](bucket-format.md#9-namespaces) before
reporting completion. See [database time travel](control-plane-api.md#database-time-travel)
for the public requests.

## 5. Object storage: an identity for every node

The object store holds desired state, code and uploaded durable history. Nodes can still
hold the most recent confirmed writes. Requests use AWS Signature Version 4 over HTTP.
Keep the control plane's storage identity private. Anyone with that identity can change
what the cluster runs.

- **`deploy`** belongs to the control plane and its operations tool. Compose gives it the
  store's `Admin`, `Read`, `Write` and `List` actions to create the bucket and manage its contents.
- **`node-<nodeId>`** belongs to one node. In 0.7 the node reads `cluster/bucket`,
  checks both legacy markers, follows features and writer changes, and reads registrations,
  claims and the selected tenants' manifests and code. It has no access to `credentials/`,
  including revocations. Follow the [prefix grants](guide/install.md#tenant-storage-permissions-in-07)
  for read and list access.

Nodes read and list `members/` and `nodes/` across the cluster. Writes there stay under
`members/<nodeId>/` and `nodes/<nodeId>/`. Keep the final slash so `node-1` cannot write for
`node-10`. Nodes also need shared write access to shard and object history under `do/`
and list and write access to `alarm-wake/` for alarm locators. They need no read
permission for locator bodies. The [ownership and publication rules](durable-data-format.md)
restrict which node may write. A compromised node identity can alter shared object history.

Compose's `secrets` step generates `deploy` and every node's identity, writes the store's identity file `s3.json`, and gives each service only its own: the control plane and `tool` hold `deploy`, every node its own. `secrets add-node <id>` adds a node's identity while the store runs: the store's container applies it within seconds through `weed shell`'s `s3.configure`, without a restart ([installing and running](guide/install.md), section 2). On bare metal the identities and their policies are the operator's to configure.

Run `coworkerd check storage` on a disposable target with the intended grants.
Set `COWORKERD_READ_NODE_ID` to check the node identity. Inspect the individual results
even if the command succeeds. Writes under another node's prefixes or under `cluster/`
and reads of a credential or revocation must return `AccessDenied`. Check that the node
can write and remove its own probe objects, read the bucket marker, check the legacy
markers and list members. The [installation guide](guide/install.md#tenant-storage-permissions-in-07)
lists additional checks for the tenant prefixes.

Nodes verify the hashes of the selected tenant's definitions, packages, modules and
assets before use. Keep write access to the manifests that name these hashes restricted
to the deploy identity.

Reads are presigned in the query, valid for 60 seconds, signing only the host with an unsigned payload; such a URL names the access key's identifier, though never the secret. In compose only SeaweedFS's S3 gateway listens on the store container's network; its master, volume and filer servers listen on the container's loopback, and the gateway's own gRPC interface trusts a dedicated client certificate authority whose key is discarded and which signs no client certificate. A separate temporary authority signs the gateway's server certificate; its private key remains under `storage/` in the secrets volume, and both authority keys are discarded. The filer serves an identity service of its own without authentication -- on that loopback, so closed: do not publish the filer's ports. `weed shell`'s `s3.configure` prints every identity with its secret, and SeaweedFS writes a full unknown access key into its warnings, so `docker logs` of the store is to be treated as a credential.

## 6. The secrets key

Secrets' values are sealed before they are stored: AES-256-GCM under the cluster's secrets key, a JSON file `{"key":"<64 lowercase hexadecimal digits>"}` readable only by its owner (`secrets.keyFile`, or `COWORKERD_SECRETS_KEY_FILE`). The control plane and its operations tool (`tool secret put`) seal and every node opens; nobody else needs it, and the object store and its identities never see a value in the clear. Each value has a random 96-bit nonce and is bound to `<tenant>/<worker>/<name>`, so a sealed value moved to another secret does not open. A node whose key does not open a value treats the secret as missing: the Worker that declares it is not valid. Compose's `secrets` step generates the key and gives the control plane and every node a copy; state endpoints and logs show only its fingerprint, the first 12 hexadecimal digits of a SHA-256 over the text `coworkerd-secrets-key` followed by the key's 32 bytes. [Control plane API](control-plane-api.md), section 8, describes how values are stored and used.

## 7. The management token and `/v1` credentials

- **The management token** protects the node's `/__coworkerd/` endpoints on both listeners,
  except `ready` and `probe`. The control plane sends it for state, logs, trials and database
  requests. The operations tool uses it for trials, drains and rotations. Nodes sign their
  peer sessions separately. A request missing the required token gets 401 and a
  `[management]` log entry that omits the token. By default the node refuses to start without
  a configured token. Setting `management.allowWithoutToken: true` explicitly opens these
  endpoints and prints a warning.
- **`/v1` credentials** authorize the administrator or a single tenant.
  The control plane shows each tenant credential once. It stores the hash and metadata in
  a tenant-scoped record and checks the corresponding revocation and expiry at authentication.
  A refused request gets 401 or 403 and a `[control]` log entry that omits the credential.
  See [control plane API](control-plane-api.md), section 3.
- **Ingress traffic is not authenticated**: tenants' users reach Workers through the platform's own gateway in front of the nodes.

## 8. Not done yet

- **mTLS between nodes and a procedure for a node to join**: today a node is a member when it holds the cluster key and an object storage identity of its own.
- **Secrets per node**: every node holds the secrets key and opens every tenant's secrets, whatever Workers it runs.
- **TLS to object storage**, between the control plane and the nodes, and for `/v1` itself, which is plain HTTP unless something in front of the control plane terminates TLS.

## 9. RPC trust boundary

Service Binding and Durable Object method calls use workerd's `jsRpcSession()`. The runtime creates the bound target and the trusted envelope (tenant / Worker / version, hashes, tree identity, parent and call sequence, and deadline). The node resolves the tree's pinned versions and allocates the subrequest budget from its own state. Because a JS RPC session carries no `cf`, the shim encodes that envelope in its one method name. The node validates it and routes the session like the corresponding Binding fetch, returning a proxy of the target capability across the peer session when needed.

Application arguments and return values are serialized by the calling isolate and decoded by the target isolate; nodes do not deserialize them as application data. Returned capabilities are held only for the tree's lease. The peer HMAC authenticates the session, not each argument, and all nodes share that key: this boundary trusts the nodes. A tenant controls neither the bound target nor the envelope used to attribute its call. See [compatibility](compatibility.md), section 7, for limits and failure shapes.

## 10. Tenant outbound Workers

This section describes tenant outbound Workers ([#415](https://github.com/coworkerd/coworkerd/issues/415)).
An administrator-selected Worker replaces node-local tenant lists, while retaining the node's
unconditional destination refusals, resolution pinning and resource accounting.

### Tenant record and publication

The administrator attaches a deployed Worker by its full name:

```json
{
  "outbound": {
    "worker": "platform/outbound",
    "entrypoint": "Policy",
    "params": { "params_object": { "customer_name": "customer-a", "allowedHosts": ["api.example.com"] } }
  },
  "egress": { "privateNetwork": false }
}
```

`worker` is required and names `<tenant>/<worker>`, including another tenant's Worker.
Omitting `entrypoint` selects the default export; a supplied entrypoint is a nonempty export name.
`params` defaults to `{}` and contains JSON values, not capabilities. Its serialized UTF-8 form
is limited to 64 KiB and nesting to 64 levels. Unknown fields and invalid names are rejected
with `400 INVALID_REQUEST`. These bounds also apply when reading a stored record.

For `POST /v1/tenants`, omission means no attachment and `privateNetwork: false`.
For `PATCH /v1/tenants/{t}`, omission preserves the current value; `outbound: null` removes the
attachment; an object replaces the whole attachment, including its parameters. An `egress`
object changes only the fields it names; `privateNetwork` must be boolean. `egress: null` is
invalid. Tenant credentials cannot write either field: the existing administrator check on
create/PATCH remains before mutation. Administrator GET/list responses include the full effective
values. A tenant credential reading its own record sees `outbound: { "attached": true }` (or
`{ "attached": false }`) and `egress: { "privateNetwork": false }`, with the effective grant value.
It never receives `worker`, `entrypoint` or `params`. This is an authorization-specific response
projection, not the stored record or an accepted write shape. Credentials still belong in the
outbound Worker's own secret bindings, rather than its administrator-readable parameters.

The attachment and network grant are fields of the calling tenant's manifest. One
conditional create publishes the new revision. The node loads the caller and its
policy provider together and keeps the selected revisions for the request. A missing
or malformed required policy blocks dispatch. File deployments have no tenant records
and use the node's default policy.

The API validates the reference's shape but does not require an active version at write time.
If an active version exists, it also checks parameter names against that version's variables,
secrets and bindings; a collision rejects the write with `409 CONFLICT` naming the key, before
changing the record. A platform can attach a policy before deploying it; calls remain closed
until it is available. Selection repeats the collision check because a later activation can
change the target's bindings.
Deleting or deactivating the target leaves the attachment in place and makes calls fail closed.
Tenant deletion follows the existing rule that deleting tenants start no work.

### Request path and authority

The node's authenticated egress entry remains the decision point for every ordinary Worker and
Durable Object outgoing HTTP request. The kernel overwrites its private source header from the
loaded Worker and current execution context. The node validates the process generation and
execution lifetime before choosing a policy; an HTTP header supplied by application code is
never an attachment, source identity, or instruction to skip a policy.

After that validation:

1. `egress.mode: off` refuses the request without invoking a policy.
2. For a normal invocation with an attachment, the node uses the policy Worker
   selected for the caller. It dispatches the policy locally before resolving or
   connecting to the requested destination. The policy may return its own response.
3. For an invocation admitted specifically as an outbound Worker, its own global `fetch()` goes
   directly to the node's destination checker. The exemption belongs to that invocation, not
   to the Worker's name or tenant. Calling the same Worker through an ordinary route does not
   grant the exemption. A Service Binding callee does not inherit it.
4. With no attachment, the node applies the tenant's administrator-controlled network grant
   and the node's default policy directly.

The new dispatch operation is an internal node interface, not a public HTTP endpoint. Its
outbound marker, caller identity, selected policy revision and parameters are node-owned
admission data, carried with the existing trusted execution descriptor to the local child.
No caller-supplied `cf`, `ctx.props`, request header or request body supplies these fields.
The kernel carries that marker only for the admitted outbound invocation and its retained I/O.

An outbound dispatch uses a new routing subtree with the selected policy version and its normal
Service Binding dependency closure. Its initial depth is the caller's depth plus one and its
lifetime is bounded by the caller and the egress deadline. This permits selection of the current
policy without mutating the caller's existing version-pin table. All subsequent dispatches in
that subtree follow the ordinary pin checks. Cancellation withdraws pending dispatch or begins
the existing bounded drain for an admitted policy; completion releases its routing, body and
admission credits. Descendants cannot extend the original cancellation deadline.
The policy itself has no second placement candidate: insufficient local capacity returns
`EGRESS_FAILED: outbound-limit`. Its Service Bindings retain normal placement. The cost is one
loaded copy of the policy on each node that runs a tenant to which it is attached.

Durable Object outgoing ownership and budget accounting are separate:

1. The kernel names the event governing the work in its async context, if that incoming request
   still exists. It marks the operation `actorOwned` when that event has been answered, or when
   there is no governing event. It never selects a newer, unrelated event. An HTTP/RPC result,
   alarm result, or socket handler returning its promise answers the event for this purpose.
2. Without the mark, the operation belongs to the named event, with its depth, budget and deadline.
   An expired or closed lease refuses the operation when a policy is attached.
3. With the mark, the object owns the operation, including constructor work, intervals and later
   socket callbacks. An attached operation gets a new source root at depth zero and an independent
   admission deadline, so its policy starts at depth one. If the named event's lease is still live,
   that event pays the fetch debit and its exhausted budget refuses the operation. Otherwise the
   fresh root's normal source-Worker budget pays one debit. The node records this choice once at
   debit; an event ending before allocation cannot switch the payer or cancel the operation.
   Without an attachment, a live named lease pays in the same way; with no live lease, direct
   egress proceeds without an invocation debit, as before.
4. A missing or expired lease without the native mark never authorizes a new root.

The node validates the private source header's process token, generation and durable-process
identity. The event ID and actor-owned mark may appear together. Application request fields cannot
select the kind. This ownership choice does not change the runtime's CPU attribution. An unrelated
request polling the same object cannot give the background call its deadline or cancel it when
that request's client disconnects.

Each attached actor-owned operation charges the ordinary source invocation/admission metadata,
source-tenant egress slot and request-start token. Preparation and dispatch are bounded by
`now + min(leaseConfig.ttlMs, egress.timeoutMs)` (30 seconds at the defaults). Response headers
have the full `egress.timeoutMs` counted from the operation's start, for both event-owned and
actor-owned work. A fixed event's own deadline still bounds its work. Neither retries nor
descendants renew these deadlines. An ordinary Worker's open WebSocket retains its active
budget between messages; a new outbound operation receives a fresh preparation deadline even
after the previous message's deadline. The policy still gets its own normal invocation budget
and a fresh version-pinned routing subtree.

The authenticated operation connection owns the root; there is no separate actor-registration
protocol. After headers, that operation's body or WebSocket retains its lease and charged
resources. Body reads retain the existing egress timeout, and an open WebSocket has no message
timeout. Completion or cancellation releases the source root and reservation; policy cleanup
has at most the existing 30-second drain, without renewal. Actor reset/shutdown and owner
replacement cancel its retained I/O and close these connections. Process death or connection
loss likewise ends the operation at the node, before headers, during a body or during a
WebSocket. The node accounts for retained descriptors and bytes, and no actor receives an
indefinitely reusable root or unbounded operation queue.

### Parameters and the Worker environment

Each key in `params` becomes `env.<key>`, matching the parameter delivery used by Cloudflare.
The node also supplies `env.COWORKERD_OUTBOUND_SOURCE`:

```json
{ "tenant": "customer-a", "worker": "customer-a/api", "version": "v7" }
```

The source describes the immediate calling Worker, including a Durable Object's owning Worker.
The reserved key cannot appear in `params`. Parameter names must not collide with the target's
configured variables, secrets or bindings. The API checks a currently active target on write
(`409 CONFLICT` with the key), and selection checks again before the handler starts. A later
target deployment is checked again.

These values must be an invocation-owned environment overlay. The kernel constructs a fresh JSON
copy for the handler's `env` argument, or the named `WorkerEntrypoint` instance's `this.env`, while
retaining the target's ordinary bindings. It never modifies the isolate's shared environment or
cached exported handler. `Worker::Lock::getExportedHandler()` already constructs class instances
and normally clones object handlers per event; the outbound path must also avoid its shared-handler
branch when applying this overlay. Ordinary calls retain their current behavior.

The overlay survives the request's asynchronous work and is released with that work. Mutation by
one policy invocation cannot alter another invocation, the stored parameters or the trusted source
record. Parameters are supplied to the fetch entrypoint, not made into new module-global bindings;
code that imports the module-global `env` must use the entrypoint environment to read these values.
The public compatibility notes must name this scope explicitly.

### Destination rules and accounting

Every actual connection made by the outbound Worker still uses section 3's unconditional refusals:
cluster addresses on any port, loopback, link-local, metadata and reserved addresses, including their
recognized IPv4-carrying IPv6 forms. The node resolves and checks every address and pins the connection
to the checked result. Neither the attachment nor the private-network grant can remove these checks.

`egress.privateNetwork: true` is an explicit administrator grant for that tenant's Workers to reach
any otherwise permitted address and port, including private destinations. It does not turn on a
node whose egress mode is off. With the grant false, direct egress follows `defaultPolicy` and
`publicPorts`. A platform normally sets the grant only on the tenant holding its policy Workers;
attaching one does not copy the grant to the customer. The outbound Worker's own tenant determines
its actual connections' network permissions.

The customer pays one subrequest for each global fetch, as today; dispatching the policy does not
charge that customer a second subrequest. The policy runs as one invocation under its own Worker's
CPU, memory and subrequest limits, and its CPU/request usage belongs to its own tenant. Its own
fetches consume its own subrequest budget. Each policy dispatch adds one nesting level, including
when the policy uses no network.

Node-configured `egress.concurrency` and `egress.requestsPerSecond` remain per-tenant/node limits.
A connection made in the outbound role is counted on the **source tenant**, not the policy tenant,
for both limits and for `egressBytes`. The customer's original request holds one slot through its
returned body or WebSocket and consumes one request-start token. Its first policy connection uses
that existing reservation; it does not charge either limit twice. Every additional connection
started by that policy operation needs another source-tenant request-start token and a further
source-tenant slot until that connection ends. A policy that returns without connecting still
made one customer request, but generates no network bytes.

The admitting node runs the policy and owns its source-tenant slots, request-start tokens and byte
counters as ordinary local state. A node-owned operation record makes the first reservation's use
single-use and accounts for further connections; there is no cross-node credit protocol. A tenant
name in a header cannot select that record. The same node charges its physical descriptor/byte
budgets and applies the policy Worker's network permissions. It meters actual body/WebSocket bytes
once to the source tenant; the internal customer-to-policy transfer is not counted again. The
authenticated source and operation record remain attached to retained policy I/O, but are not
inherited by an ordinary Service Binding callee. Losing the node ends the operation as usual.
Parameters, routing state, credits and streaming buffers also count against node/child budgets.
Limits never turn into an unbounded queue. Thus customers do not collapse into the policy tenant's
egress limit, while the policy's CPU, invocation count and own subrequest budget remain its own.

The policy receives the original request URL, method, headers and streaming body, after removal of
private transport headers. Its delivered Request has `redirect: "manual"`, as an incoming fetch event
does today: forwarding it with `fetch(request)` returns a redirect to the customer, whose own
follow/manual/error mode still decides what happens next. Its response streams back without collecting either body in full. A
returned HTTP refusal such as 403 is a normal response. WebSocket upgrades and their subsequent
messages retain the existing relay, backpressure and lifetime rules. Each redirect followed by the
customer's fetch is a new policy invocation; redirects followed by the policy's own fetch visit the
node checker directly. Service Bindings, Durable Object calls and D1 keep their own channels.
An attached outbound Worker handles requests. The node refuses `connect()` from
that tenant's Workers and Durable Objects with `EGRESS_DENIED: outbound-worker`.
For a connection opened by the outbound Worker itself, the TCP rules in
section 3 apply to the outbound Worker's own tenant.

### Failures and policy changes

A configured policy never falls back to a direct connection. The result depends on when the failure occurs.

| Condition | Caller result |
| --- | --- |
| The node cannot prepare the required outbound entry before starting the caller, for example because a policy binding conflicts with an attachment parameter | The request returns HTTP 503 `WORKER_INVALID` with `dispatched: false`. Neither the caller nor the policy runs. |
| A running caller's `fetch()` finds no active target, a deleted target or a missing entrypoint | `fetch()` rejects with `EGRESS_FAILED: outbound-unavailable` |
| Handler throws or cannot produce a response | `fetch()` rejects with `EGRESS_FAILED: outbound-error` |
| Policy response headers do not arrive before the egress deadline | `fetch()` rejects with `EGRESS_FAILED: timeout` |
| Local node has no capacity for the policy, or policy execution is refused or ends at a CPU/memory/resource limit | `fetch()` rejects with `EGRESS_FAILED: outbound-limit`; no second placement candidate |
| Caller lease, nesting or subrequest budget exhausted | Existing lease/depth/budget refusal, with no policy execution |
| Policy returns an ordinary HTTP error response | That response reaches the caller |
| Body/session fails after response headers | The body/session fails; no replay or alternate destination |

Detailed target diagnostics stay in the platform/operator logs, not the customer's error message.
The customer-facing failure names neither private addresses nor policy credentials. An `[egress]`
record links the calling source, attachment revision, selected policy version and result without
logging parameter contents. It distinguishes a policy response from a dispatch failure.
The attachment revision identifies the calling tenant's manifest. A separate policy
tenant can activate a new version without changing that revision.

Requests already admitted keep their selected revisions through body completion,
including WebSockets. When the provider changes, nodes refresh affected resident
callers. If a required provider is withdrawn, a new request must wait for a verified
replacement or fail. To check propagation, keep the writer and sequence from each
edit and [check the deployment](guide/install.md#checking-a-tenant-deployment-in-07)
on the tenant that changed.

### Cloudflare compatibility and migration

The comparison uses the [Cloudflare outbound Worker contract](https://developers.cloudflare.com/cloudflare-for-platforms/workers-for-platforms/configuration/outbound-workers/),
checked on 2026-12-10. Fetch entrypoints and named `env` parameters use the same programming shape;
the example can read `env.params_object` and return `fetch(request)`. Differences are explicit:

- Cloudflare attaches an outbound Worker through a dispatch namespace and supplies values from
  `dispatcher.get()`. Coworkerd attaches it to a tenant and supplies administrator-stored JSON;
  dispatch namespaces and caller-selected outbound arguments are not added here.
- Cloudflare's exclusion list says: "From Durable Objects." This quotes that list without
  inferring additional rules about its channels. Coworkerd's explicit rule is that a Durable
  Object's global `fetch()` goes through its tenant's policy; calls to a Durable Object do not.
- The source metadata key and private-network grant are Coworkerd interfaces. Cloudflare does
  not promise this metadata object. Parameter availability is the entrypoint scope described above.
- Only bindings Coworkerd already supports keep their own channels. This change does not add
  Cloudflare VPC, Hyperdrive or mTLS bindings.

The implementation release removes `egress.tenants[]`, its allow/deny/internal rules and its two
per-tenant rate overrides. Merely finding that key, including an empty list, stops a node with a
message directing the operator to outbound Workers and `egress.privateNetwork`. The cluster defaults
`egress.mode`, `defaultPolicy`, `publicPorts`, `clusterAddresses` and both rate limits remain.

Migration deploys the policy Worker and its secrets, translates each tenant's allow/deny decisions
into its code/parameters, grants private access to the policy tenant where required, and attaches it
to customer tenants. A host-name allowlist in policy code is not a
replacement for DNS-pinned address classification at the node. The old per-tenant rate overrides
have no direct replacement in this change; retain the cluster limits or implement application policy.

For the 0.7 transition, keep the old bucket separate. Start with a fresh bucket and
new node directories as described in [the release instructions](releases/0.7.0.md#before-switching-clusters).
Remove `egress.tenants` from the node configuration, including an empty list. Deploy the
policies, apply grants and attachments and verify their deployment before returning
customer traffic. Never point an older writer or serving node at the new bucket.

### Integration and acceptance

The tenant API, node routing and pinned kernel form one runtime feature. Enabling the attachment
API requires the matching runtime; an older kernel does not support the trusted outbound role or
actor-owned operation descriptors. The legacy-list removal depends on that integration and needs
no further kernel archive. There is no legacy per-tenant list fallback in this source tree.

The [example](../examples/outbound-allowlist/README.md) and
[installation guide](guide/install.md#11-egress-tenant-code-reaching-the-network) show the public
commands and the coordinated fleet migration. Historical implementation ordering remains in #415;
it is not an alternative upgrade procedure.

Tests use local fixture services and cover:

- Record create/read/update/clear/omit behavior, malformed data, administrator-only writes, tenant
  response projection and parameter collisions at write and selection. Codec and authorization
  mutations must make their corresponding tests fail. An old writer's destructive re-encoding is
  covered by the upgrade procedure's precondition.
- One policy shared by two tenants and overlapping calls with different source identities/parameters,
  including named and default entrypoints, both module registries and retained asynchronous work.
- The example allows a private fixture for its attached customer while an unattached customer is
  refused. A new policy version refuses it on every node without a restart. The network grant never
  permits a cluster address; redirects and WebSocket upgrades follow the same decision path.
- Missing/throwing/limited policies produce the documented failures and leave the fixture's received
  request counter unchanged. A policy returning 403 is distinguished from a dispatch failure.
- Outbound role is limited to the admitted invocation; ordinary routes and Service Binding callees
  use their normal policies. Caller fields supplied as application data cannot replace trusted source
  fields. Mutations removing the closed-failure and source-selection checks fail the relevant tests.
- Source-tenant byte/concurrency/rate accounting with two customers sharing a policy and with policy
  fan-out; the first connection uses the caller's credit once, extra connections consume extra credits,
  and the policy retains its own CPU/request/subrequest accounting. Assert that policy dispatch stays
  on the admitting node, local capacity refusal never tries a peer, and the policy's Service Bindings
  retain their normal placement. Include request/depth accounting and bounded streaming/cancellation.
- Durable Object background work, owner replacement and activation during an already admitted stream.
  An unanswered event whose lease expired is refused. Answered-event work has actor ownership,
  retains the live governing event's debit, and ignores newer unrelated requests. A missing lease
  alone never authorizes a root.
- Startup rejects the removed node configuration, and the example and migration instructions are
  exercised with the public API and `cowctl` commands.
- Report outgoing-request latency and CPU with no attachment versus an attached policy that only
  forwards, using the same fixture, source pair and limits. This is a reading in the implementation
  PR, with workload and sampling conditions stated; there is no performance acceptance threshold.
