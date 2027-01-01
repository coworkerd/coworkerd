# Connect a Worker to private PostgreSQL

For a fresh test cluster, use the **0.7.19 image and its matching Compose
package** with the default local ports. For an existing cluster, follow
[the upgrade steps below](#upgrading-an-existing-cluster).
The nodes take their settings from the environment. The only project
files below belong to the Worker.
**0.7.3 refuses all outbound TCP connections.**

Use a test PostgreSQL server on a separate private host reachable from every node.
Its DNS name must resolve to that host and match a TLS certificate trusted by the
image. Have a read-only role `reader` on a database named `demo`. The query reads
only the encryption status of its own connection and a constant.

## Upgrading an existing cluster

For the upgrade procedure, see
[From 0.7.3 to 0.7.4](install.md#from-073-to-074) in the installation guide.

Review the [cluster addresses](#cluster-addresses) on each node.

- **Your own configuration file.** Run `coworkerd check --config FILE`
  with the 0.7.4 binary, the path to that file and the node's environment.
  Correct any invalid entries before starting the node.
- **Compose with the generated configuration.** The image writes the file
  at startup using `COWORKERD_CONTROL_ADDRESS`. The node adds any entries
  from `COWORKERD_EGRESS_CLUSTER_ADDRESSES`. The first step of
  [Nodes with Compose](install.md#nodes-with-compose) checks both with the
  new image while the nodes keep running.

Stay in your existing Compose directory and keep your own
`docker-compose.yml`. Set `COWORKERD_VERSION=0.7.19` in `.env`. Add these
three lines to the existing `x-node-environment` mapping, matching the
indentation of the neighboring entries. Check that each node inherits
that mapping.

```yaml
  COWORKERD_EGRESS_TCP_PUBLIC_PORTS: ${COWORKERD_EGRESS_TCP_PUBLIC_PORTS:-}
  COWORKERD_EGRESS_TCP_PRIVATE_PORTS: ${COWORKERD_EGRESS_TCP_PRIVATE_PORTS:-}
  COWORKERD_EGRESS_CLUSTER_ADDRESSES: ${COWORKERD_EGRESS_CLUSTER_ADDRESSES:-}
```

Changing the version alone selects the new image. If you set the TCP
variables only in `.env` and omit the mappings above, Compose silently
leaves them out of the nodes' environment. The ports stay closed by default.

Keep both TCP port lists empty until **every node** runs 0.7.4 or later with its
matching kernel. Then enable the same ports on every node and
[check the startup logs](#check-the-effective-ports).

### Rolling back to 0.7.3

Stop using outbound TCP before rolling back.

- **Environment variables.** You can leave both port lists in `.env` and
  keep the Compose mappings. Version 0.7.3 ignores the TCP variables.
- **Configuration files.** Remove `tcpPublicPorts` and `tcpPrivatePorts`
  from `egress` before starting 0.7.3. These fields prevent both the nodes
  and the control plane from starting. If you set `tcpConcurrency`,
  `tcpConnectsPerSecond` or `tcpIdleMs` in the file, remove those fields
  too. The 0.7.3 schema does not recognize them.

**Preserve the address exclusions before starting 0.7.3.** That version
ignores `COWORKERD_EGRESS_CLUSTER_ADDRESSES`. Move entries that rely on
this variable into `egress.clusterAddresses` in each node's configuration
file. Write IPv6 addresses alone, without brackets or a port. For example,
use `2001:db8::1` because 0.7.3 rejects `[2001:db8::1]:8940`. If you
cannot carry the exclusions over, withdraw private network grants before
rolling back. The restart of each node then ends the calls that still
[keep the grant for `fetch()`](#take-the-grant-back).

## Cluster addresses

Each node blocks tenant traffic to all its own interface addresses, the
addresses advertised by cluster members, the control plane and the object
store. These exclusions apply on every port.

Membership supplies one advertised address per node. On private addresses,
both `fetch()` and raw TCP refuse ports 8930 and 8934. If a tenant's
internal service uses either port, move it to a different port. Raw TCP
also refuses the configured ingress port on private addresses. Port 8934
and all configured peer ports are closed to raw TCP on both public and
private addresses.

**List the cluster's other addresses and aliases on every node.** Set
`COWORKERD_EGRESS_CLUSTER_ADDRESSES` to a comma-separated list of the
following entries that apply to your deployment. The image adds them to
the existing exclusions, including the control plane address.

- Load balancer and NAT addresses, and the host addresses used to publish
  cluster ports.
- Each node's additional public addresses and the private addresses of
  nodes that use nondefault ports.
- DNS names and aliases for cluster services whose addresses can change.
- The full prefix of each NAT64 translator in your network. Tenants then
  reach nothing through that translator, public addresses included.
- Further private addresses of the object store.
- The address of a new control plane, before you add it.

For individual hosts, list their addresses. Excluding an entire subnet
also blocks unrelated services on it, including your database.

When nodes listen on nondefault ports, the startup log includes an
`[egress]` warning with the ports. List **every address of every node**
in `egress.clusterAddresses` or `COWORKERD_EGRESS_CLUSTER_ADDRESSES`.

Use `ADDRESS`, `CIDR` or `HOST[:PORT]`. Write a bare IPv6 address as
`2001:db8::1` and an IPv6 address with a port as `[2001:db8::1]:8940`.
A port on a hostname does not limit the exclusion to that port. URLs,
address ranges written with a hyphen and invalid ports prevent startup.
A hostname whose last label is entirely numeric, such as `rack.7` or
`storage.01:9000`, also prevents startup even if DNS resolves it.
Both startup and `coworkerd check --config FILE` identify the offending
entry and suggest a correction. For example, the diagnostic starts with
`the entry "10.0.0.1-10.0.0.9" of egress.clusterAddresses or COWORKERD_EGRESS_CLUSTER_ADDRESSES is not valid:`.
Correct the entry and run the check again.

Some entries are accepted but do not do what you may expect. See
[the cluster's own addresses](install.md#the-clusters-own-addresses).

- `fd00::5:8934` without brackets is another address. Write
  `[fd00::5]:8934`.
- `10.0.0.1-10` is taken for a name.
- `64:ff9b::a.b.c.d` does not cover the IPv4 address itself. List that one.
- A name on shared public addresses, such as a CDN or a public object
  store, also refuses tenants' connections to those addresses. Open raw
  connections to them are reset.

Do not set the port between the nodes to a common port such as 443. Raw TCP
to that port is refused for every tenant at every address.

Make sure every node can resolve every name. This includes the host name of
a control plane that listens on one. When that control plane is gone, its
registration counts for about 10 more minutes.
[An unresolved name without a port](#check-cluster-names) blocks new
raw TCP connections on that node until the first successful lookup.

### When an open connection ends

The node rechecks open connections. When it cuts a connection, the
remote service sees a reset. Check the `rule` field in the node's
`[egress]` connection log for policy changes and other reasons a
connection ended.

| Rule | What changed |
| --- | --- |
| `tenant-deleted` | The tenant was deleted. New connections can fail with `EGRESS_DENIED: tenant-deleted`. |
| `grant-withdrawn` | The tenant lost the private network grant required for this connection. For `fetch()` see [below](#take-the-grant-back). |
| `outbound-worker` | An administrator attached an outbound Worker to the tenant. |
| `cluster` | The destination became a cluster address. |
| `owner-lost` | The node lost ownership of the Durable Object's shard. |
| `idle` | No traffic crossed the connection for the configured idle interval. |
| `drain` | The node closed connections during shutdown. |
| `timeout` | The connection could not open in time or the relay could not finish delivering data before the deadline. |

**Known limitation.** On a node whose list of tenants was full, deleting a
tenant may leave an existing connection open until it closes or is idle for
15 minutes by default. In 0.7.4 to 0.7.17 that is a node serving more than 256
tenants; from 0.7.18 it is a node that reports `tenantCacheEvictions` above zero
in its state ([#1210](https://github.com/coworkerd/coworkerd/issues/1210)). If access must end immediately,
revoke access at the destination and terminate the tenant's active sessions
there. Verify that the sessions have ended.

## Set up the nodes

Replace the example address with your complete list of cluster addresses.
Keep the test database outside those exclusions. Open only private port
5432 and leave the public list unset. Both TCP port lists start empty.
Port 25 always stays closed. The TCP port lists do not change `fetch()`.

```sh
export COWORKERD_EGRESS_CLUSTER_ADDRESSES='203.0.113.10'
unset COWORKERD_EGRESS_TCP_PUBLIC_PORTS
export COWORKERD_EGRESS_TCP_PRIVATE_PORTS=5432
```

The two port lists accept comma-separated ports and ranges such as `5432,6379,9000-9100`. A nonempty list
replaces the corresponding configured list. An unset or empty variable leaves
that list unchanged. The image defaults to both lists empty.

For a fresh cluster, follow [quickstart, sections 0 and 1](quickstart.md)
in this shell with the 0.7.19 package and the three-node profile. Save the
administrator credential as in section 2 and stop before creating a tenant.
Use the same environment whenever recreating nodes.

### Check the effective ports

In each node's startup log, find the `[egress]` line with `"event":"ready"`.
For this example, check for `"tcpPrivatePorts":"5432"` and
`"tcpPublicPorts":""`. If the lists differ between nodes, a connection
may work on one node and fail on another. The authenticated management
endpoint `GET /__coworkerd/state` reports the same lists under
`egress.tcp.privatePorts` and `egress.tcp.publicPorts`.

A connection to the private database needs both the tenant grant and
the node's port permission.

| Connection error | What to check |
| --- | --- |
| `EGRESS_DENIED: private-network` | The tenant lacks the private network grant, even if the port is open. Check the grant for the tenant running the Worker. |
| `EGRESS_DENIED: port` | Check that `tcpPrivatePorts` on the node includes the database port. If the list is empty, check the [Compose mappings](#upgrading-an-existing-cluster). |

## Take the grant back

```sh
COWCTL_TOKEN=$(cat ~/.cowctl/admin) cowctl tenant update TENANT --no-private-network
```

New calls are refused within seconds. The node also resets the tenant's open
raw TCP connections to private addresses. A connection that is still looking up
its name at that moment can be opened once more: TCP is cut about half a second
later, `fetch()` completes that one call.

**Then restart all nodes one after the other.** A call that is already running
keeps the grant for `fetch()` until it ends. So do open WebSockets and Durable
Objects at work, for 90 seconds and longer in our test. Restarting one node ends
only what runs there, and up to about 30 seconds after the restart begins.

**Deleting a tenant ends what it runs (from 0.7.18).** New requests are refused
within seconds, and at the same time the tenant's requests in progress and open
WebSockets are closed and its Durable Objects are reset, so nothing of it goes
on calling out and nothing has to be restarted. Up to 0.7.17 that work could go
on calling out with `fetch()`, to public addresses and, with the grant, to
private ones, until it ended by itself; there, restart all nodes one after the
other if you do not trust the tenant. Do the same from 0.7.18 on, on a node whose
list of tenants was full (`tenantCacheEvictions` above zero in its state):
it can have let the tenant go while its work ran on, and then does not see
the deletion ([#1210](https://github.com/coworkerd/coworkerd/issues/1210)).

**And when you attach an outbound Worker.** `fetch()` of what is already running
goes past it until it ends.

## Grant access to a dedicated test tenant

The private network grant applies to all Workers of a tenant. It permits TCP to
eligible private hosts on the private port list, including hosts other than your
database. It also gives the tenant the wider [network access for fetch](install.md)
that comes with this grant. Limit database access separately at the network and
database layers. Use a fresh tenant without an outbound Worker.

Run these commands in an empty directory outside other projects. Stop if the id
is already taken. Keep both credential files outside the Worker directory.

```sh
unset COWCTL_TOKEN
COWCTL_TOKEN=$(cat ~/.cowctl/admin) cowctl tenant create pg-demo --private-network
(umask 077; set -C; COWCTL_TOKEN=$(cat ~/.cowctl/admin) cowctl credential create --tenant pg-demo > ~/.cowctl/pg-demo)
```

## Build and deploy the Worker

Use Node.js 22.5 or newer. Replace `db.example.com` below with the database's DNS
name before deploying. The client negotiates TLS on the original PostgreSQL connection.

```sh
mkdir pg-check && cd pg-check
npm init -y
npm install --save-exact pg@8.23.1
cat > wrangler.jsonc <<'JSON'
{
  "name": "pg-check",
  "main": "worker.mjs",
  "compatibility_date": "2026-07-01",
  "compatibility_flags": ["nodejs_compat"],
  "vars": { "PG_HOST": "db.example.com", "PG_PORT": "5432" }
}
JSON
cat > worker.mjs <<'JS'
import { Client } from 'pg';

export default {
  async fetch(request, env) {
    const client = new Client({
      host: env.PG_HOST, port: Number(env.PG_PORT), database: 'demo', user: 'reader',
      password: env.PG_PASSWORD, ssl: true, connectionTimeoutMillis: 10000,
    });
    try {
      await client.connect();
      const { rows } = await client.query(
        'SELECT 42 AS value, ssl AS encrypted FROM pg_stat_ssl WHERE pid = pg_backend_pid()');
      if (rows[0]?.encrypted !== true || rows[0].value !== 42) {
        throw new Error('Unexpected database response');
      }
      return Response.json(rows[0]);
    } finally {
      await client.end();
    }
  },
};
JS
```

**Finish writing before returning.** If a Worker invocation ends with its sending
side still open, the node cannot tell whether the script finished sending. It resets
the connection, so the server can report a broken connection even after receiving
all the data.

Use `await client.end()` for `pg` or `mysql2` and `await client.quit()` for
`ioredis`. The example closes the client in `finally` even if the query fails.

Enter the test role's password at the hidden prompt. The deployment names the
secret without including its value in the project.

```sh
cowctl init --tenant pg-demo --token-file "$HOME/.cowctl/pg-demo"
cowctl secret put PG_PASSWORD
cowctl deploy --secret PG_PASSWORD
for port in 18080 18081 18082; do
  curl --fail --show-error --silent "http://127.0.0.1:$port/pg-demo/pg-check"
  echo
done
```

Expect `{"value":42,"encrypted":true}` from each ingress. If only some requests
succeed, compare the port lists and DNS answers on the nodes.

## Closing a raw socket

**Await each write and close in order.** In 0.7.4 to 0.7.19, closing a raw socket
while a write or the writer's close is pending can leave the server with
[only part of the data or even zero bytes](https://github.com/coworkerd/coworkerd/issues/1110#issuecomment-8041592743).
The server can still see a normal end of stream and `socket.close()` can
still resolve successfully. Neither confirms that the server processed
the request.

For a protocol that finishes sending before it reads the final reply,
use this order on an open socket. Await every write if there are several.

```js
const writer = socket.writable.getWriter();
await writer.write(data);
await writer.close();
// Read the final reply here if the protocol provides one.
await socket.close();
```

After `await new Response(socket.readable).text()` or
`await new Response(socket.readable).arrayBuffer()`, call `await socket.close()`.
These reads consume the entire reply but leave the socket open. If the server
is waiting for you to finish sending, `await socket.closed` can wait until the
idle timeout. With the default `allowHalfOpen: false`, reading to the end
with a stream reader or a `for await` loop closes the sending side automatically.
A resolved `socket.close()` alone does not tell you whether the server saw
a clean TLS shutdown.

**Wait for the final reply when the protocol provides one.** In the example,
`await client.query(...)` reads the answer before the client closes. If you
close the socket without waiting for an answer, the node has at most
`egress.timeoutMs` (30 seconds by default) to deliver the remaining bytes.
The clock starts at close. Progress does not restart it. A slow server may
receive only part of the message before the node resets the connection.

**Check the message length or end marker.** A server that reads the last
available bytes and the reset together may report a normal end of stream
even when the message is incomplete. If you design your own protocol,
have the receiver check the expected length or an explicit end marker
before accepting a message.

## Connection limits

Workers and Durable Objects of the same tenant share these limits on
each node. The defaults apply to plain TCP and TLS together.

| Setting | Default | What it limits |
| --- | ---: | --- |
| `egress.tcpConcurrency` | 256 | Concurrent connections per tenant on this node |
| `egress.tcpConnectsPerSecond` | 100 | New connection attempts per second per tenant on this node |
| `egress.tcpIdleMs` | 900000 | The node closes a connection after 15 minutes without traffic in either direction |

After checking its own resource budgets, the node charges the invocation
one subrequest per new connection attempt. A refusal because of a port
rule, an attached outbound Worker or a tenant limit still counts. Sending
more data on the same connection costs no additional subrequests.

The tenant's slot stays in use until the node closes the connection to
the target. Returning from the handler or resolving `socket.close()`
can happen earlier. Across all tenants, TCP connections together may
use at most one quarter of the node's file descriptor budget and one
quarter of its memory budget for requests. A node can therefore refuse
a connection before the tenant reaches 256.

A tenant looks up at most 8 names at a time on a node, `fetch()` and TCP
together, and all tenants together at most 32. More lookups wait. So a call that
looks up many new names at once takes longer than in 0.7.3: 178 ms in place of
91 ms for 64 names in our test, where each lookup took 20 ms. Four tenants with slow names can still take all
32 places, and other tenants then wait with their new names. Addresses, names
that the node has looked up shortly before, and the cluster's own names do not wait.

## Connections from Durable Objects

A Durable Object uses the port lists on the node where it runs. Its tenant
needs the same private network grant as the Worker in this example. If the
tenant has an outbound Worker attached, the node refuses raw connections
from both callers with `EGRESS_DENIED: outbound-worker`.

A Worker's connection ends with the invocation, also when the client hangs up. In
a Durable Object, the connection belongs to the object, and a client that hangs
up does not end it. It can stay open after the event that
opened it returns or throws. For a connection used by one event, close the
client in `finally`, as in the PostgreSQL example. Otherwise it can remain
open until the script closes it, the object ends or the idle timeout expires.

For a long-lived `pg` client, register an error listener when you create
the client. A connection can fail between events, when no query is waiting
to report the error. For example, if you keep the client in `this.client`,
discard the failed client so the next event can open a new one.

```js
client.on('error', () => {
  if (this.client === client) this.client = undefined;
  console.error('PostgreSQL connection lost');
});
```

Handle errors from individual queries separately. A connection error alone
does not tell you whether a write committed.

Keeping a database connection open across events can delay a deployment.
While the old object still holds the connection, requests for the new version
can receive `503 DO_VERSION_DRAINING`. The first such refusal starts the
`durableObjects.versionDrainTimeoutMs` timer (30 seconds by default). If the
old object is still active at the deadline, the node resets it and ends its
remaining sessions. See [how a new version takes effect](durable-objects.md).

For a single query, close the client with `await client.end()` in `finally`.
Even an idle object can briefly refuse a call during deployment. If the
object refuses a call with `503 DO_VERSION_DRAINING`, wait briefly and retry
that call. It did not start executing. Check the error code before retrying.
With `503 DO_CODE_UPDATED`, the call may already have committed writes.

In [three PostgreSQL trials](https://github.com/coworkerd/coworkerd/issues/1005#issuecomment-8040811234)
on a local three-node cluster, one object closed its client after the query
and another kept it open across events. Each run used a fresh cluster.
After deployment, we checked both objects with 250 ms between rounds.
Each interval runs from the first `DO_VERSION_DRAINING` response to the first
observed success on v2. The deployment time is separate.

| Run | v2 deploy | Closed, 503 count | Closed, interval | Held, 503 count | Held, interval |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 4.575 s | 1 | 0.320 s | 114 | 30.239 s |
| 2 | 4.533 s | 1 | 0.327 s | 108 | 30.229 s |
| 3 | 4.599 s | 1 | 0.320 s | 114 | 30.190 s |

The next check succeeded after a single refusal when the handler closed
its client. With the connection still open, each switch took about 30 seconds.

## Ordering updates to PostgreSQL from a Durable Object

If a shard moves while its previous owner is still running, two instances of
one object can send requests to the same database. A client library may
reconnect after the original connection closes. The same overlap can affect
`fetch()`. The [maintainer's review](https://github.com/coworkerd/coworkerd/issues/1109#issuecomment-8040022271)
found no fixed upper bound on the overlap. An idle timeout gives no such
bound while the old instance still has work. Follow the
[retirement procedure in the installation guide](install.md#tenant-storage-permissions-in-07)
before permanently retiring an unreachable node.

For one object's latest value, **confirm a new sequence number in the
object's own storage before every external write**. If confirmation fails,
send nothing. A counter kept in memory or assigned by a Worker cannot
provide this guarantee. In PostgreSQL, compare and update in one atomic
statement for that object. Once PostgreSQL accepts a higher number, it
rejects lower or equal numbers. Until then, an earlier request still in
flight can arrive first.

**Without replication partners, the comparison alone is insufficient.
After losing a node, terminate its database sessions before resuming writes.**

If the recovered counter is behind, a request still in flight from the
lost node can carry a higher number and overwrite a newer value. An old
instance that can confirm on its own can also use the retry in `publish`
to assign a higher number to an obsolete value.

### Example for a separate test database

Use a dedicated table for one object namespace. The read-only role in the
walkthrough above cannot run this example. Create this table as its owner
and grant the example's database role only the required SELECT, INSERT and
UPDATE privileges on it.

```sql
CREATE TABLE object_value (
  object_id text PRIMARY KEY,
  seq bigint NOT NULL,
  value text NOT NULL
);
```

Use a fresh [Durable Object class](durable-objects.md#1-write-a-class)
with access to `this.ctx`. Its SQLite table `counter` must be unused.
The counter in the linked tutorial has a different schema.

For a value that is still current, call `await this.publish(client, value)`
inside the object with a connected `pg` client and a text value. Close the
client in `finally`. Keep these helpers internal. Never accept a sequence
number from the caller. The example rejects concurrent publications on
the same instance.

```js
async nextNumber(floor = 0) {
  const sql = this.ctx.storage.sql;
  sql.exec("CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)");
  const { n } = sql.exec(`
    INSERT INTO counter (id, n) VALUES (1, ? + 1)
    ON CONFLICT (id) DO UPDATE SET n = max(counter.n + 1, excluded.n)
    RETURNING n`, floor).one();
  if (!Number.isSafeInteger(n)) throw new Error("Counter out of range");
  await this.ctx.storage.sync();
  return n;
}

async applyValue(client, n, value) {
  const result = await client.query(`
    INSERT INTO object_value (object_id, seq, value) VALUES ($1, $2, $3)
    ON CONFLICT (object_id) DO UPDATE SET seq = excluded.seq, value = excluded.value
    WHERE object_value.seq < excluded.seq`, [this.ctx.id.toString(), n, value]);
  return result.rowCount;
}

async publish(client, value) {
  if (this.publishing) throw new Error("Update in progress");
  this.publishing = true;
  try {
    const n = await this.nextNumber();
    if (await this.applyValue(client, n, value) === 1) return n;

    const { rows } = await client.query(
      "SELECT seq FROM object_value WHERE object_id = $1", [this.ctx.id.toString()]);
    const floor = Number(rows[0]?.seq);
    if (!Number.isSafeInteger(floor)) throw new Error("Missing or invalid sequence");
    const retry = await this.nextNumber(floor);
    if (await this.applyValue(client, retry, value) !== 1) {
      throw new Error("Value changed again");
    }
    return retry;
  } finally {
    this.publishing = false;
  }
}
```

By default, a Durable Object waits for confirmation of preceding storage
writes before `connect()` and before each socket write, just as it does
for `fetch()`. Writes using `allowUnconfirmed` opt out of this wait.
Keep the explicit `await this.ctx.storage.sync()` so that a failed
confirmation stops the update before the object sends it to PostgreSQL.

In a three-node trial using an open `pg` connection, PostgreSQL logged
the query only after the partners could reply, even without `sync()`.
With `allowUnconfirmed`, it logged the query while replies were still
on hold. In a separate check, sequence 2 changed one row. When sequence 1
arrived later, it changed zero rows and the newer value remained.

PostgreSQL reports zero changed rows without throwing an error. Even the
current instance can see this if a permanently lost node was retired before
its last updates reached the store. The recovered counter may then lag
behind PostgreSQL. For a still-current update, `publish` reads the stored
number, confirms a number above it and retries once. Never assign a new
number to an obsolete value just because its delivery was late.

With replication partners, an old owner cannot confirm a new number after
another node takes ownership. The new owner continues from the confirmed
counter unless data was lost. Without partners, an owner can confirm on its
own disk. This includes a single node or the remaining node of a two-node
cluster. After a machine pause, that owner can still confirm locally until
it learns the time from the object store. If that instance calls
`publish`, it can read the newer number from PostgreSQL, confirm a higher
one locally and replace the newer value on retry.

The comparison orders values for one object in this table. It provides no
ordering across objects. Use an idempotency key if repeating a logical
operation must have only one effect.

## Check cluster names

For `EGRESS_DENIED: cluster`, check the [cluster addresses](#cluster-addresses)
and reserved ports first.

For `EGRESS_DENIED: cluster-name-unresolved` (403), check
`egress.cluster.unresolvedNames` in the refusing node's state. Look for
the `[egress]` event `cluster-name` with `"resolved":false`. The `name`
field identifies the failed lookup.

- **Name without a port.** Until the first successful lookup, the node
  refuses new raw TCP connections for every tenant on every port. Look
  for `"tcpPortsRefused":"all"`. The log's `source` identifies
  `egress.clusterAddresses` or, for an unexpired legacy record,
  `a control plane's registration`.
  The state field `egress.cluster.tcpClosedBy` lists each name and source
  responsible for closing all ports.
- **Name with a port.** While the name fails to resolve, the node refuses
  new raw TCP connections to all cluster endpoint ports at every address.
  Check `tcpPortsRefused` in the log. The list includes the node and control
  plane ports (by default 8930, 8934 and 8940) and the object store port.
  If the store uses port 443, the restriction also covers unrelated servers
  on 443.

Check DNS from each node. If your control plane uses a different address from
the image default `apiserver:8940`, set `COWORKERD_CONTROL_ADDRESS` to its
actual host and port on every node. Keep the cluster exclusions in place.
The node logs `"resolved":true` when the name resolves again.

## Reading the connection log

For a finished connection, look for the node's `[egress]` line with
`"kind":"tcp"`. Its `rule` field can say `reset` or `cut` even when a TLS
query succeeded. In [client trials](https://github.com/coworkerd/coworkerd/issues/1004#issuecomment-8041355933),
Redis and PostgreSQL could start closing before the client's TLS alert
arrived. MySQL sent a FIN without a TLS alert. All six queries returned
the expected result.

Check the application's reply and errors to determine whether the operation
succeeded. The end rule alone cannot establish data loss. In particular,
a client can report a connection error after returning a successful result.

## If TLS fails

PostgreSQL upgrades an open TCP connection. In this mode, `opened` confirms the
TCP connection and the TLS handshake starts at `startTls()`. With direct TLS,
`opened` waits for the handshake to succeed. Both modes verify the certificate
and require TLS 1.2 or later.

Look for `(TLS: <reason>)` in the connection error. A client library may wrap
the error. The [TCP contract, section 4](https://github.com/coworkerd/coworkerd/issues/950#issuecomment-8037388188)
defines these reasons.

| Reason | What to check |
| --- | --- |
| `unknown issuer` | The issuing CA is not trusted under the node's current set of roots. Check that the server sends the intermediate certificates and that every node trusts the root CA. |
| `name mismatch` | Check the certificate against the host passed to `connect()` or the server name supplied at upgrade. SNI and name verification both drop one trailing dot. |
| `certificate expired` | Check the expiry dates in the server's certificate chain and renew expired certificates. |
| `timeout` | The handshake took longer than 15 seconds and the connection closed. Check that the service speaks the expected protocol on this port. The handshake has its own deadline, separate from `egress.timeoutMs`. |
| `no trust roots` | The Worker process has no usable trust roots. Check the root count in each node's startup log and the trust settings below. |
| `unread plaintext` | Plaintext remains unread at `startTls()`. Read the complete protocol response before starting the upgrade. |
| `handshake failed` | For other handshake errors, check the server's TLS logs and supported protocol versions. |

The environment-only example assumes the image already trusts the server's CA.
For a private CA, set `egress.caFile` in each [node configuration](install.md)
to a PEM file readable inside that node. At startup the node loads this file.
It also loads system roots when `egress.systemTrustStore` is enabled.
Keep certificate verification enabled.

## Clean up

After testing, remove the example Worker and withdraw the test tenant's grant.
Recreating the nodes below ends whatever still [keeps the grant](#take-the-grant-back).

```sh
cowctl remove --versions --yes
cowctl secret delete PG_PASSWORD
COWCTL_TOKEN=$(cat ~/.cowctl/admin) cowctl tenant update pg-demo --no-private-network
```

On this fresh test cluster, unset `COWORKERD_EGRESS_TCP_PRIVATE_PORTS` and recreate
the nodes with the same package. Check that both TCP lists are empty on every node.
Keep the cluster address list in place.
