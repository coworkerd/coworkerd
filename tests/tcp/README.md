# TCP client checks on upstream workerd

Run these before testing the same clients on a Coworkerd cluster. A failure here can occur
without a node, relay or object store. A pass here covers only the upstream runtime.

Use Node.js 22.5 or later, OpenSSL, and a running Podman service with Linux containers.
The first run downloads the official Redis 7, PostgreSQL 16 and MySQL 8.4 images.
Each client goes through the same Wrangler adapter as `cowctl deploy`. From this directory run

```sh
npm ci --prefix ../../cli --ignore-scripts
npm ci --ignore-scripts
npm test
```

For one client, run `npm test -- pg`, `npm test -- mysql2` or `npm test -- ioredis`.
The runner uses a fresh internal network, starts one server at a time and publishes only
random IPv4 loopback ports. It generates a one-day CA, a certificate for localhost and
temporary passwords. Only the test runtime trusts that CA. The runner removes the servers,
anonymous volumes, network and temporary files on exit. It leaves downloaded images cached.

For each driver, `workerd test` dispatches requests under the example route `/tcp/client`.
The last two path segments select `worker` or `object` and `plain` or `tls`. The Worker calls
its Durable Object through a namespace binding. Each makes one plain and one TLS connection. The test checks the value 42 and the
transport of the same session. It fails if either differs or a command times out.

| Client | Server evidence | Settings |
| --- | --- | --- |
| pg | The current backend's row in `pg_stat_ssl` | Wrangler resolves the `workerd` export of `pg-cloudflare`. Use `ssl: true` for the TLS upgrade. |
| mysql2 | The session's `Ssl_cipher` is empty for plain TCP and populated for TLS | Use `disableEval: true` and the server's own public key for plain authentication. The TLS query uses `rejectUnauthorized: true`. |
| ioredis | `CLIENT INFO` reports the server's plain or TLS listener port | No reconnects. Send `QUIT` before disposing of the client. |

Each driver explicitly ends its session before returning. The runner compares server
counts before and after the four queries. It expects four PostgreSQL disconnection
records, four MySQL QUIT commands from the fixture role and four Redis QUIT calls.
It fails on a rise in MySQL `Aborted_clients` or a server log reporting a reset,
unexpected EOF, broken pipe, aborted connection or error reading from a client.
The runner prints counts only. These application-level observations do not establish
how a Coworkerd relay ends a connection.

The bundles use compatibility date 2026-07-01 and `nodejs_compat`. mysql2 also passes a
`checkServerIdentity` callback, so its bundle needs `no_throw_on_not_implemented_tls_options`.
That flag does not implement the callback. The upstream runtime can log
`startTls called with unsupported expectedServerHostname option`. These checks use the
original host name throughout. They do not establish support for a name override or for
mysql2's additional `verifyIdentity` option.

The loopback destination belongs to the local upstream test only. Coworkerd always refuses
loopback destinations. Cluster tests need separate servers on an allowed private network.
