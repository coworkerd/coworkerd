# Connect a Worker to private PostgreSQL

This walkthrough is for the forthcoming image with outbound TCP and its matching
Compose package. **0.7.3 refuses all outbound TCP connections.** Use a fresh test
cluster on the default local ports. The nodes take their settings from the environment.
The only project files below belong to the Worker.

Use a test PostgreSQL server on a separate private host reachable from every node.
Its DNS name must resolve to that host and match a TLS certificate trusted by the
image. Have a read-only role `reader` on a database named `demo`. The query reads
only the encryption status of its own connection and a constant.

## Set up the nodes

1. **List the cluster's own addresses first.** Include public addresses a node cannot
   discover, such as load balancers, NAT addresses and additional interfaces. Replace
   the example with your own complete list. The image keeps the control plane address
   and adds these entries. Do not put the database in this list. It blocks destinations.
2. Open only private port 5432. Leave the public list unset. Both TCP lists start
   empty and port 25 always stays closed. These settings do not change `fetch()`.

```sh
export COWORKERD_EGRESS_CLUSTER_ADDRESSES='203.0.113.10'
unset COWORKERD_EGRESS_TCP_PUBLIC_PORTS
export COWORKERD_EGRESS_TCP_PRIVATE_PORTS=5432
```

The two port lists accept comma-separated ports and ranges such as `5432,6379,9000-9100`. A nonempty list
replaces the corresponding configured list. An unset or empty variable leaves
that list unchanged. The image defaults to both lists empty.

`COWORKERD_EGRESS_CLUSTER_ADDRESSES` adds comma-separated IP addresses, CIDRs
or hostnames to the cluster exclusions. Write IPv6 addresses without brackets.
A hostname may include a port, but the exclusion applies to every port.
A malformed list stops startup and the error names the variable.

In this shell follow [quickstart, sections 0 and 1](quickstart.md) with the matching
package and the three-node profile. Save the administrator credential as in section 2
and stop before creating a tenant. Use the same environment whenever recreating nodes.

**Every node must have the same port lists.** Before deploying, compare the
`[egress]` ready line in each node's startup log. The authenticated management
endpoint `GET /__coworkerd/state` also shows the effective lists. Expect
`egress.tcp.privatePorts` to be `"5432"` and `egress.tcp.publicPorts` to be
`""`. If the lists differ, a tenant's connection may work on one node and fail
on another.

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

**Await each write and close in order.** On a raw socket, use
`await writer.write(data)`, then `await writer.close()` to finish sending.
Read any final reply, then call `await socket.close()`. Closing the socket
while the write or the writer's close is pending can cut the write short even
if `socket.close()` resolves. Neither close confirms that the server
processed the request.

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

## Connections from Durable Objects

A Durable Object uses the port lists on the node where it runs. Its tenant
needs the same private network grant as the Worker in this example. If the
tenant has an outbound Worker attached, the node refuses raw connections
from both callers with `EGRESS_DENIED: outbound-worker`.

A Worker's connection ends with the invocation. In a Durable Object, the
connection belongs to the object. It can stay open after the event that
opened it returns or throws. For a connection used by one event, close the
client in `finally`, as in the PostgreSQL example. Otherwise it can remain
open until the script closes it, the object ends or the idle timeout expires.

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

Before permanently retiring an unreachable node, follow the
[retirement procedure in the installation guide](install.md#tenant-storage-permissions-in-07).

<!-- #1005: Add the confirmed overlap conditions and the tested PostgreSQL example here. -->

## If the node reports `EGRESS_DENIED: cluster`

Check whether the database address belongs to the cluster or appears in its
exclusions. Also check `egress.cluster.unresolvedNames` in the state of the node
that refused the connection. If the count is above zero, look for the
`[egress]` event `cluster-name` with `"resolved":false`. It names the host that
failed to resolve and lists the affected ports in `tcpPortsRefused`.

While a cluster endpoint with a port fails to resolve, that node refuses raw TCP
connections from **every tenant to all cluster endpoint ports at every address**.
These include the node and control plane ports (by default 8930, 8934 and 8940)
and the object store port. If the store uses port 443, the node refuses even
raw TCP connections to unrelated servers on 443. Other ports and `fetch()`
keep their usual rules. An unresolved name listed without a port does not
trigger this restriction on its own.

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

```sh
cowctl remove --versions --yes
cowctl secret delete PG_PASSWORD
COWCTL_TOKEN=$(cat ~/.cowctl/admin) cowctl tenant update pg-demo --no-private-network
```

On this fresh test cluster, unset `COWORKERD_EGRESS_TCP_PRIVATE_PORTS` and recreate
the nodes with the same package. Check that both TCP lists are empty on every node.
Keep the cluster address list in place.
