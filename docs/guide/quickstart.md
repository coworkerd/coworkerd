# Coworkerd quickstart

> For release 0.7.1.
> From a wrangler project to the first request: start the cluster -> the administrator creates a tenant and a credential -> `cowctl init --tenant` -> `cowctl deploy` -> `curl` ->
> `cowctl logs` -> a new version -> `cowctl rollback` -> `cowctl secret put` -> `cowctl usage`.
> Installation details, bare-metal deployment and configuration are in [installing and running](install.md); which wrangler features work is in the [compatibility scope](compat.md); errors are in [error codes](errors.md).

Coworkerd's resources have two levels: **tenant -> Worker**. One cluster serves one platform, the platform is the administrator, and each of the platform's users (or teams) is a tenant;
a Worker's full name is `tenant/Worker`, so two tenants can each have a Worker called `hello-world` without affecting each other.

## 0. Preparation

- **Docker Engine 28 or newer** and the Docker Compose plugin (Docker Desktop on the Mac has both; on Linux take a Compose that supports volume `subpath` and the healthcheck's `start_interval`, which the compose file uses; this page was run with Docker 29.2 and Compose 5.1);
- **Node.js 22.5 or newer** (`node --version`): the wrangler that `cowctl deploy` runs requires Node.js 22, and `cowctl`'s adapter uses `path.matchesGlob`, which Node.js has since 22.5;
- `curl`;
- your architecture's two files from [release v0.7.1](https://github.com/coworkerd/coworkerd/releases/tag/v0.7.1) and the checksums: `coworkerd-0.7.1-linux-<arch>.tar.gz`, `coworkerd-0.7.1-linux-<arch>-image.tar.gz`,
  `SHA256SUMS`. A Mac (Apple silicon) uses `arm64`; most Linux servers use `amd64`.

## 1. Start the cluster (well under a minute)

The commands below use the ARM64 package. For AMD64, replace `arm64` with `amd64` in the filenames and directory name. On Linux, you can use `sha256sum -c --ignore-missing SHA256SUMS` instead of `shasum`.

```bash
shasum -a 256 -c --ignore-missing SHA256SUMS
tar -xzf coworkerd-0.7.1-linux-arm64.tar.gz
docker load -i coworkerd-0.7.1-linux-arm64-image.tar.gz
cd coworkerd-0.7.1-linux-arm64
export COWORKERD_PACKAGE="$PWD" PATH="$PWD/bin:$PATH"
(cd docker && docker compose up -d --wait)
```

This starts one node (`node-1`, ingress `18080`), the object store and the control plane (`apiserver`, API `18090`). It is the single-node form used throughout this page. For three nodes, add `--profile cluster` to `up`; the other ingresses are `18081` and `18082`. `bin/cowctl` is the CLI (`cowctl --help` lists its commands).

Two startup warnings are expected with the default single-node Compose setup:

- **Sandbox unavailable.** Docker's default security profile blocks the launcher's namespace setup. In `auto` mode the node runs Workers without launcher isolation. See the [Compose sandbox instructions](install.md#3-option-two-compose-three-nodes) for the host requirements and the overlay that requires isolation.
- **No peer to confirm Durable Object writes.** The node waits for a local disk flush, which can add latency. Keep its data volume across restarts. Losing that disk can lose writes that have yet to reach the object store. See [Durable Objects and local storage](install.md#durable-objects-and-local-storage).

## 2. Administrator: create a tenant and its credential

```bash
mkdir -p ~/.cowctl
(umask 077; set -C; cd "$COWORKERD_PACKAGE/docker" && docker compose run --rm tool admin-credential > ~/.cowctl/admin)
COWCTL_TOKEN=$(cat ~/.cowctl/admin) cowctl tenant create acme
(umask 077; set -C; COWCTL_TOKEN=$(cat ~/.cowctl/admin) cowctl credential create --tenant acme > ~/.cowctl/token)
```

These commands create credential files with mode 600 and refuse to overwrite existing files. If a path is already
in use, choose a new path and use it in the commands that read the credential. For a tenant credential saved outside
the default path, give its path to `cowctl init --token-file FILE`.

The cluster generated an **admin credential** on its first start (for the platform itself: it can create tenants, issue credentials, and see all nodes and all usage). `cowctl credential create` issues the tenant `acme`
a **tenant credential**: it can act only within tenant `acme` (its Workers, its usage and record, and revoking its credentials) and, like every credential, read the cluster's status (`cowctl status`), its value appears only in this one output, and the control plane stores only its hash -- if you lose it, issue a new one and revoke the old one.
`cowctl` reads the credential only from the environment variable `COWCTL_TOKEN` or from the file `cowctl.json` points to (default `~/.cowctl/token`), never from a command line argument.
In 0.7, use the assigned tenant id in `cowctl.json` (the `tenant` field), `--tenant`, credentials,
usage and the default path `/<id>/`. The id takes 1–63 lowercase letters, digits and interior
hyphens. The system reserves `default`. Worker and database names belong to that tenant.

With the admin credential set in `COWCTL_TOKEN`, choose an id or request a generated one.

```sh
cowctl tenant create east-2
cowctl tenant create --note East --json
```

The first command prints `east-2` and suggests `cowctl credential create --tenant east-2`.
Save `tenant.id` from the second command. Repeating it can allocate another tenant.
The note is optional and can be shared by unrelated tenants. Tenant tokens have the form
`cwk_<tenant id>_<keyId>_<secret>` and are shown once. See [creation retries](../control-plane-api.md#tenant-ids-and-pages-in-07).

```sh
cowctl tenant list
cowctl tenant list --limit 1 --json
cowctl tenant list --limit 1 --cursor "$cursor" --json
cowctl tenant update east-2 --quota secrets=1000 --quota secretBytes=2097152
```

Human output lists ids and follows pages by default. JSON or either page option requests
one page. Copy the previous page's nonempty `cursor` into `$cursor` for the next call.
An explicit human page prints `next cursor` when more entries may follow.
With the admin credential, use `cowctl tenant get default` and `cowctl usage --tenant default`
to inspect the system tenant and its hourly usage. Tenant credentials cannot read either.

A `422 QUOTA_EXCEEDED` reason names the count or sealed-byte budget. For
`413 MANIFEST_TOO_LARGE`, remove unused versions, routes or secrets to fit the encoded
revision and its deletion successor. See [quotas and limits](../control-plane-api.md#5-quotas-and-limits).

## 3. Deploy the first Worker

Copy the bundled example as below, or change into your own wrangler project directory before running `cowctl init`.

```bash
cp -R "$COWORKERD_PACKAGE/examples/hello-world" ~/hello-world
cd ~/hello-world
cowctl init --tenant acme
cowctl deploy
curl http://127.0.0.1:18080/acme/hello-world
```

`cowctl init` writes `cowctl.json` in the current directory (the tenant `acme`, the control plane `http://127.0.0.1:18090`, the ingress `http://127.0.0.1:18080`, the credential file, and the
Worker name taken from `name` in the wrangler configuration) and connects to the control plane once to confirm it works. `cowctl deploy` builds the project with wrangler, converts it into a Coworkerd code bundle,
uploads it as the new version `v1`, and **first trial-loads it in a node's quarantine process**; only if it loads does it exist and get switched to:

```text
deployed acme/hello-world v1 (active)
  package: 3 files, 4608 bytes; built in 2.2 s, deployed in 2.2 s
  trial load: node-1 (its quarantine process), 17 ms
  route */acme/hello-world  ->  http://127.0.0.1:18080/acme/hello-world
  confirmed by 1 node (writer 0123456789abcdef, sequence 3) in 1.9 s
```

The last line confirms that each node has processed the change from that writer.
A node can confirm a change for a cold tenant and load the Worker on the first request.
Until the node processes the change it may still serve the previous version or return
`404 ROUTE_NOT_FOUND` for a new route.

After a successful activation, `cowctl deploy` waits up to 15 seconds for
[confirmation](../control-plane-api.md#deployment-confirmation-in-07).
If the wait expires, the command reports that confirmation is pending and keeps
the successful exit status. `cowctl rollback` and `cowctl secret put` wait the same way.
With `cowctl deploy --no-wait`, the last line says `published` and gives the writer and
sequence so you can check confirmation separately.

```text
$ curl http://127.0.0.1:18080/acme/hello-world
Hello from Coworkerd!
```

With more nodes, any ingress can receive a request. The normal stateless warm/home placement policy selects its execution node. By default the route is `/<tenant>/<Worker name>` under the cluster's default host; the administrator can register tenant hostnames for `cowctl deploy --route <hostname>/` (section 10).

## 4. Logs

`cowctl logs` prints the current logs. `cowctl logs --follow` keeps printing new entries; press Ctrl-C to end it before continuing.

```bash
cowctl logs
cowctl logs --follow
```

```text
2026-10-24 06:44:11.514 node-1 log   v1 GET /acme/hello-world
```

Each line is one `console.log`/`info`/`debug`/`warn`/`error` in the Worker: the time, the node that ran it, the level, the version, the content. The control plane fetches this Worker's logs from each node and
merges them by time. `--since 10m` (or `2h`, or an ISO time) shows only the recent ones; `--json` prints one JSON object per line. Log quotas are per **tenant** and per node: each node keeps the latest 1 MiB on its local disk for each tenant,
and each tenant may record at most 100 lines per second on each node (the administrator can adjust both per tenant); lines over the per-second rate are not recorded and a `[dropped]` line counts them, the buffer keeps the newest 1 MiB, and a line over 4 KiB is cut;
all tenants' lines on a node together are kept up to 64 MiB by default. At that limit, or when the disk fills, the oldest lines go first.
History survives a restart with the same node volume. Removing the volume removes its history.

## 5. A new version, and a rollback

```bash
sed -i.orig 's/Hello from Coworkerd!/Hello again!/' src/index.js && rm src/index.js.orig
cowctl deploy
curl http://127.0.0.1:18080/acme/hello-world
cowctl versions
cowctl rollback v1
curl http://127.0.0.1:18080/acme/hello-world
```

The first request above returns `Hello again!`; the request after the rollback returns `Hello from Coworkerd!`.

Each `deploy` is a new version (`v1`, `v2`, ...; `--version` names it yourself), and old versions are kept. Their number per Worker is a tenant quota; when it is full, delete an inactive version with `cowctl versions delete <version>`. The command asks you to type the version to confirm (`--yes` skips the question), and reports how many stored objects the control plane deleted, kept because they are shared, or deferred for its later cleanup. The active version cannot be deleted: activate another with `cowctl rollback <version>`, or stop serving the Worker with `cowctl remove`, first.

`cowctl remove --versions` stops serving the Worker and deletes its versions; secrets and Durable Object namespaces stay. To free its `workers` quota place, delete each remaining secret with `cowctl secret delete <NAME>`; a Worker with a Durable Object namespace keeps its place even after the namespace is marked deleting, so ask the administrator for a higher quota. It asks you to type the Worker's name to confirm (`--yes` skips the question). If cleanup fails part way, the command names the versions whose deletion is not confirmed and exits with an error. Repeat it to continue from the versions the control plane still lists. Without `--versions`, `cowctl remove` keeps the versions.

`rollback <version>` makes it the active version again (again trial-loading first). `deploy --no-activate` only uploads, without switching and without a trial load (the version is trial-loaded when it is activated) and without a route (it refuses `--route`); switch to it later with `rollback`.

```text
$ cowctl versions
acme/hello-world: active v2
  v1       uploaded at revision 2        package 73014de13478
* v2       uploaded at revision 3        package 1df563644dea
  route */acme/hello-world  ->  http://127.0.0.1:18080/acme/hello-world
```

The `package` hashes identify the bundled files. The shown values are examples; changing the source or build-tool output changes the hash.

## 6. Add a secret

```bash
printf 'my-first-secret' | cowctl secret put API_KEY
cowctl deploy --secret API_KEY
curl http://127.0.0.1:18080/acme/hello-world/secret
```

The `/secret` request returns `API_KEY has 15 characters`. The deploy uses the edited source from step 5, so the Worker's root path serves `Hello again!` again. The rollback changed the active version, while the edited local file stayed in place.

A secret's value is read only from standard input (run directly in a terminal, it prompts for it without echoing) or from `--from-file`, with trailing whitespace removed; the secret-management responses show only its name, its length and when it was set. Worker code receives the plaintext and can print it in application logs; do not log secret values.
In the cluster it is stored sealed with the cluster's secrets key: the control plane seals it, and opens it only to check that it opens, each time it evaluates or lists the tenant's Workers (a deployment, a rollback, `versions`, `secret list`); the nodes open it to hand it to the Worker.
A version has to **declare** which secrets it reads: wrangler's convention is to list them in the project's `.dev.vars.example` (only the names are taken; `.dev.vars` and `.env` are never read),
or `deploy --secret NAME`. A version that declares a secret without a value is refused at deployment, with a hint to `secret put` first (with `--no-activate` the upload is accepted, and its activation is refused, naming the secret, until the value is set). `cowctl secret list` lists only names, lengths and when each was set;
`cowctl secret delete <name>` deletes one (the deletion is refused while an active version still uses it). After a declared secret, variable or binding changes, the next new stateless Worker dispatch uses the new environment, even when its version is unchanged. Requests already running, streams, RPC capabilities, background work and WebSockets keep their original environment until they finish. Changing an undeclared secret does not reload that Worker. A Durable Object reopens on its next request after a declared secret or binding changes, as it does after a version change; that object's in-flight requests and connections end when it reopens.

## 7. Usage

```bash
cowctl usage
```

Each node records, per hour and per tenant: requests, CPU milliseconds, egress bytes, log lines, isolate time; it writes them once a minute (so a request you just sent takes a little while to appear).
`--since 7d` shows earlier ones; the administrator sees all tenants with `cowctl usage --all`.

With the [0.7 usage reply](../control-plane-api.md#9-usage), `cowctl usage` and
`cowctl tenant get` mark partial counts as `(incomplete)`. `unavailable` means
the server could verify no count. `no recorded hours` means the range was empty.
A measured zero prints as a number. If `--all` returns `USAGE_TENANT_REQUIRED`,
repeat the query with `--tenant <id>` for each tenant.

## 8. A second tenant

```bash
COWCTL_TOKEN=$(cat ~/.cowctl/admin) cowctl tenant create beta
(umask 077; set -C; COWCTL_TOKEN=$(cat ~/.cowctl/admin) cowctl credential create --tenant beta > ~/.cowctl/beta-token)
cp -R "$COWORKERD_PACKAGE/examples/hello-world" ~/hello-world-beta
cd ~/hello-world-beta
cowctl init --tenant beta --token-file ~/.cowctl/beta-token
cowctl deploy
curl http://127.0.0.1:18080/beta/hello-world
curl http://127.0.0.1:18080/acme/hello-world
curl http://127.0.0.1:18080/acme/hello-world/secret
cd ~/hello-world
cowctl versions --tenant beta
```

The three requests above return `Hello from Coworkerd!` for beta, `Hello again!` for acme (from step 6), and `API_KEY has 15 characters` for acme's secret endpoint. The final `versions --tenant beta` command uses acme's credential and is expected to fail with `FORBIDDEN`.

The two tenants each have a `hello-world` with the same name, without affecting each other: routes, versions, secrets, logs and usage are each their own. A tenant credential acts only on its own tenant;
touching another tenant gets `403 FORBIDDEN`.

## 9. A Durable Object counter and a database

The example stores a counter through the `Counter` object's SQLite-backed key-value API. Its `/rpc` endpoint makes one method call on the same object and one D1 query (`SELECT 42 AS answer`). From the tenant setup above:

```bash
cp -R "$COWORKERD_PACKAGE/examples/durable-counter" ~/durable-counter
cd ~/durable-counter
cowctl init --tenant acme
cowctl d1 create counterdb
cowctl deploy
curl -X POST http://127.0.0.1:18080/acme/durable-counter
curl http://127.0.0.1:18080/acme/durable-counter
curl --fail --retry 10 --retry-delay 1 --retry-all-errors http://127.0.0.1:18080/acme/durable-counter/rpc
cowctl do list
cowctl do inspect Counter
```

The first two calls return `{"count":1}` on a fresh cluster; the method / D1 call returns `{"count":1,"database":42}`. Migrations declare the class namespace; the separately created database is selected by `database_name`. POST increments once for every request: avoid repeating an uncertain write blindly.

Kill the single node, then start it again using the same volume:

```bash
(cd "$COWORKERD_PACKAGE/docker" && docker compose kill -s SIGKILL node-1)
(cd "$COWORKERD_PACKAGE/docker" && docker compose up -d --wait node-1)
curl http://127.0.0.1:18080/acme/durable-counter
curl --fail --retry 10 --retry-delay 1 --retry-all-errors http://127.0.0.1:18080/acme/durable-counter/rpc
cd ~/hello-world
```

The recovery assertion is that both answers still contain `count: 1`. A status-200 answer containing 0 fails this check. The read-only RPC / SQL request retries transient startup failures; node readiness covers ordinary processes, so a durable slot can still be starting or briefly paused. These commands exercise process / node restart on the same disk; a single node losing its disk before upload can lose data. In a larger cluster, a new shard owner rebuilds from snapshots, log segments and surviving peers. Simultaneous loss of the owner and all confirming peers can lose the unuploaded tail. See the [Durable Object guide](durable-objects.md) for classes, IDs, fetch, methods, WebSocket hibernation, alarms, quotas and takeover; the [database guide](databases.md) covers SQL.

## 10. Your own project

In the directory of a wrangler project, `cowctl init --tenant <tenant>`, then `cowctl deploy`:

- if the project has its own wrangler installed (`npm install` was run), it builds with that; otherwise with the wrangler 4.136.1 `cowctl` brings along. For a project with dependencies, run `npm install` first;
- a project that needs its own build first (Vite, React Router and the like): run `npm run build` first;
- unsupported configuration (KV, R2, Queues and others) is listed in full at conversion and refused; platform-type settings (`observability` and others) are ignored with a notice, see the [compatibility scope](compat.md);
- routes: `/<tenant>/<Worker name>` by default. A **static assets site** has its asset paths starting at `/` and needs a whole host: the administrator first registers the hostname to the tenant
  (`cowctl tenant update acme --hostname site.acme.localhost`, which sets the tenant's whole list: name every hostname it keeps; a hostname belongs to one tenant only), then `cowctl deploy --route site.acme.localhost/`
  (then `curl -H 'Host: site.acme.localhost' http://127.0.0.1:18080/`). An unregistered hostname is refused at deployment with `deploy refused: hostname ... is not one of tenant acme's hostnames`, and a path under the default host that does not start with `/<tenant>/` with `deploy refused: the routes of tenant acme under the default host are */acme/...: route */... is outside them` (the API's code is `HOSTNAME_NOT_OWNED` for both);
- quotas: the number of Workers, versions per Worker, bundle size, the number and total size of static assets, the number of secrets, the number of hostnames and the log volume are all tenant quotas (set by the administrator, shown by `cowctl tenant get`);
  over one, the deployment, the secret or -- for the number of hostnames -- the administrator's tenant update is refused with a reason that names the quota (`deploy refused: tenant acme's quota: ...`, the API's code `QUOTA_EXCEEDED`), except the two log quotas, over which lines are dropped (section 4).
  The conversion itself refuses more than 20000 static assets, 100 MiB of them, or one over 25 MiB, and a package larger than 160 MiB -- both the default quota and the control plane's upload limit -- gets `PACKAGE_TOO_LARGE`.

`examples/` also has two official templates as they are: `email-routing-template` (static assets and the `ASSETS` Binding) and `x402-proxy-template` (secrets).
Each serves at `/` of a host of its own: register a hostname to the tenant as above, then in the template's directory `cowctl init --tenant acme --route <hostname>/` and `cowctl deploy`; `x402-proxy-template` also needs `npm ci` first and its secret, `cowctl secret put JWT_SECRET` after `init`;
each example's own `README.md` gives these commands for it.

## 11. Cleaning up

Check the control plane and nodes with `cowctl status`. The Compose command then stops the cluster and deletes all its data.

```bash
cowctl status
(cd "$COWORKERD_PACKAGE/docker" && docker compose --profile cluster down -v)
```

```text
$ cowctl status
control plane http://127.0.0.1:18090: coworkerd-apiserver 0.7.1 (source <package source>); tenant acme
node-1  active  coworkerd 0.7.1 (summary 2.0 s old)
```

`source` identifies the commit used to build the control plane. The summary age shows
how recently the node reported its state. With an admin credential, `cowctl status`
also shows each node's processes, how many tenants it tracks and, when the summary
has room, how many Worker entries its loaded manifests contain.

To stop the cluster and keep the data, run `docker compose --profile cluster down` in the same
directory without `-v`. The next `up` uses the existing tenants, credentials, deployments and secrets.

## 12. Commands

| Command | Purpose |
| --- | --- |
| `cowctl init --tenant T [--url URL] [--ingress URL] [--token-file FILE] [--route PREFIX] [--force]` | Write `cowctl.json` |
| `cowctl deploy [--no-activate] [--version ID] [--route PREFIX] [--secret NAME]... [--memory-mib N] [--no-wait]` | Build, upload a new version, trial-load, switch, wait for the nodes |
| `cowctl versions` | The versions; `*` marks the active one |
| `cowctl rollback <version> [--no-wait]` | Make a version the active one |
| `cowctl remove [--yes]` | Stop serving this Worker (its versions are kept; `deploy` again restores it) |
| `cowctl secret put <NAME> [--from-file FILE] [--no-wait]`, `secret list`, `secret delete <NAME>` | Secrets |
| `cowctl status` | Show the control plane, nodes and versions. Administrators also see processes and local catalog counts. |
| `cowctl logs [--follow] [--since 10m] [--limit N] [--json]` | This Worker's logs |
| `cowctl usage [--since 24h] [--until TIME] [--all]` | Hourly usage |
| `cowctl tenant create\|list\|get\|update\|delete` (administrator) | Tenants: hostnames (`--hostname`), quotas (`--quota name=value`), default limits |
| `cowctl credential create\|list\|revoke` (administrator; a tenant can revoke its own) | Tenant credentials |
| `cowctl node list` (administrator) | Each node's processes, sandbox, rotation, suspects |
| `cowctl do list`, `cowctl do inspect <class>` | This Worker's Durable Object namespaces, and one of them: its shards, the owner of each shard an epoch was taken for, the objects and the bytes |
| `cowctl d1 create <name>`, `d1 list`, `d1 execute <name> --sql SQL [--param V]...`, `d1 delete <name> [--yes]` | The tenant's databases ([databases](databases.md)) |

`--tenant T` names the tenant (default from `cowctl.json`), `--worker NAME` the Worker (default from `cowctl.json`, then `name` in the wrangler configuration);
`COWCTL_CONTROL_PLANE` overrides the control plane's address. On failure it prints one sentence plus the reason the control plane gave (cleaned: no secret values or absolute paths) and exits with 1; a usage error exits with 2, an interrupted command with 130.

## 13. Troubleshooting

| Symptom | Remedy |
| --- | --- |
| `cannot reach the control plane at http://127.0.0.1:18090` | The cluster is not up, or the control plane's port differs: `docker compose ps`; after changing `COWORKERD_CONTROL_PORT` in `.env`, `cowctl init --tenant T --url http://127.0.0.1:<port> --force` (it writes the whole `cowctl.json` again), or set `COWCTL_CONTROL_PLANE` |
| `no credential` / `refused the credential` | Check that `cowctl.json` points to the correct tenant credential file (see step 2), or set `COWCTL_TOKEN` for the command |
| `FORBIDDEN` | A tenant credential acts only on its own tenant; `tenant` (except reading its own record), `credential create` and `credential list`, `node` and `usage --all` need the admin credential |
| `TENANT_NOT_FOUND` | The tenant has not been created yet (`cowctl tenant create`), or the id is misspelled |
| `the project does not convert: Unsupported Wrangler configuration: ...` | The listed settings are not supported by this platform, see the [compatibility scope](compat.md) |
| `deploy refused: version vN does not load (SYNTAX_ERROR ...)` | The new version cannot be loaded and the active version did not change; reasons and categories are in [error codes](errors.md) |
| `deploy refused: Worker ... would be invalid after upsert: missing secret: NAME` | `cowctl secret put NAME` first |
| `deploy refused: tenant ...'s quota` / `deploy refused: hostname ... is not one of tenant ...'s hostnames` | Over the tenant's quota, or the route's hostname does not belong to this tenant: see section 10 |
| `curl` right after `cowctl deploy --no-wait` (or after a deploy that said `not served yet by ...`) gets 404 `ROUTE_NOT_FOUND`, or the previous version | The nodes have not read the deployment yet: they do every 5 seconds. Wait a few seconds and try again |
| `curl` gets 404 `ROUTE_NOT_FOUND` | The path is not under any route: see the routes at the end of `cowctl versions` (by default `/<tenant>/<Worker>`) |
| `curl` gets 503 | The request was refused or did not finish: the JSON answer's `code` says why -- a limit exceeded while running, but also a refusal before anything ran (`WORKER_INVALID`, `TENANT_UNAVAILABLE`, `SERVER_DRAINING`, `PROCESS_UNAVAILABLE` and others), see [error codes](errors.md); if it ran, `cowctl logs` shows what it printed |
