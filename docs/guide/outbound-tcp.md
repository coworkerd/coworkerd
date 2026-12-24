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

In this shell follow [quickstart, sections 0 and 1](quickstart.md) with the matching
package and the three-node profile. Save the administrator credential as in section 2
and stop before creating a tenant. Use the same environment whenever recreating nodes.

**Every node must have the same port lists.** Compare the effective lists in each
node's startup log before deploying. Expect only 5432 on private addresses and no
public TCP ports. If the lists differ, a tenant's connection may work on one node
and fail on another.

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

**Close the connection before returning.** If a script writes and returns without
closing, the node cannot tell whether the script finished sending. It resets the
connection, so the server can report a broken connection even after receiving
the last write. Await `socket.close()` for a raw socket, `client.end()` for `pg`
or `mysql2`, and `client.quit()` for `ioredis`. The example uses `finally` so
it also closes the connection if the query fails.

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
succeed, compare the port lists and DNS answers on the nodes. For a TLS failure,
check the certificate name and trust chain. Keep certificate verification enabled.

After testing, remove the example Worker and withdraw the test tenant's grant.

```sh
cowctl remove --versions --yes
cowctl secret delete PG_PASSWORD
COWCTL_TOKEN=$(cat ~/.cowctl/admin) cowctl tenant update pg-demo --no-private-network
```

On this fresh test cluster, unset `COWORKERD_EGRESS_TCP_PRIVATE_PORTS` and recreate
the nodes with the same package. Check that both TCP lists are empty on every node.
Keep the cluster address list in place.
