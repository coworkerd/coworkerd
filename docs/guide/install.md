# Installing and running Coworkerd

> **The upgrade from 0.7.17 to 0.7.18 requires a coordinated stop** of every node, control plane and tool.
> Follow [Upgrading an existing bucket](#upgrading-an-existing-bucket) before the first restart. From 0.7.18 to 0.7.19 and
> from 0.7.19 to 0.7.20 the nodes are replaced one at a time (section 9).

> For release 0.7.20. A cluster on 0.7.19 is upgraded in place, one node at a time (section 9). A cluster on 0.7.18 goes to 0.7.19 first, the
> same way. A cluster on 0.7.17 goes to 0.7.18 first, with
> everything stopped at once. A cluster on 0.7.4 to 0.7.16 is upgraded in place to 0.7.17 first, one node at a time. A cluster on 0.7.3 goes
> to 0.7.4 first, one on 0.7.2 to 0.7.3 before that. 0.7.20 cannot read or convert a 0.6 bucket, nor a bucket or a node directory of 0.7.0 or 0.7.1: from
> those versions it starts on a fresh bucket with fresh node directories, and data kept in them does not carry over.
> Before a move from 0.6.4, review [permissions](#tenant-storage-permissions-in-07), [fresh setup](#fresh-setup-for-07),
> [durable storage](#durable-object-storage-in-07), [usage export](#usage-retention-and-export-in-07)
> and [deployment checks](#checking-a-tenant-deployment-in-07).
> For platform operators meeting Coworkerd for the first time: follow this page to start a cluster on your own machine, create a tenant, deploy a Worker and send the first request.
> Tenants, credentials, deployments, logs, new versions, rollbacks, secrets and usage are done with the command line `cowctl`, see the [quickstart](quickstart.md); this page covers installation, startup, configuration and operations.

## 1. What it is, and what the release contains

Coworkerd is a Workers infrastructure layer for platforms, based on Cloudflare `workerd`: one cluster runs all the Workers of one platform, the platform is the only administrator,
the platform's users are **tenants**, and Workers belong to tenants (full name `tenant/Worker`). Each **node** is one `coworkerd` process (the node daemon) and the
`workerd` processes it manages. Membership, desired state, suspects, usage, code and uploaded durable history are in one bucket of an S3-compatible object store; the latest confirmed object tail may still be on nodes;
nodes keep recovered SQLite files and an append log. The bucket address, marker and credentials identify the cluster a node joins. A request enters through any node's ingress
and runs on that node or another one according to the placement rules. The **control plane** `coworkerd-apiserver` and its operations tool, with the same identity, are the only writers of the desired state (tenants, credentials, deployments), and `cowctl` talks only to the control plane;
nodes read desired state and write their own membership, suspects, usage and WAL segments, plus shared Durable Object ownership and history, each with an object storage identity of its own (section 4, "Object storage identities").

Download the files for your architecture from [release v0.7.20](https://github.com/coworkerd/coworkerd/releases/tag/v0.7.20).
Each version comes in two architectures (`linux/amd64`, `linux/arm64`), two files each, plus one checksum file:

| File | Contents |
| --- | --- |
| `coworkerd-0.7.20-linux-<arch>.tar.gz` | The package, unpacked into `coworkerd-0.7.20-linux-<arch>/` (the next table) |
| `coworkerd-0.7.20-linux-<arch>.json` | The release record: which sources and binaries this architecture's package and image were built from, each with its SHA-256, the required GLIBC version of each binary, and the image's index digest |
| `SHA256SUMS` | The SHA-256 of each file above (both architectures) |

The image is not a release file. It is `ghcr.io/coworkerd/coworkerd:0.7.20` in GitHub Container Registry, one index
for `linux/amd64` and `linux/arm64`, and the Compose file pulls it on the first start. Use the version's tag:
`ghcr.io/coworkerd/coworkerd:latest` moves to each new release. The release page and `image.index` in the release
record give the index digest. To start exactly that image, set `COWORKERD_VERSION=0.7.20@sha256:<digest>` in `.env`
(section 2); Docker then pulls the image by its digest.

The package:

| Entry | Contents |
| --- | --- |
| `bin/` | `coworkerd` (the node daemon; `coworkerd check` is its self-check, `coworkerd check storage` the object store's), `coworkerd-apiserver` (the control plane, and the operations tool `coworkerd-apiserver tool`), `coworkerd-launcher` (starts the kernel in a least-privilege environment, see "Sandbox" in section 4), `coworkerd-threaded` (the server for ordinary, quarantine and durable processes), `cowctl` (the command line; it runs `lib/cowctl` with the machine's Node.js), and `coworkerd-syscalls-startup.txt`, `coworkerd-syscalls-steady.txt` and `coworkerd-syscalls.json` (the system call allowlist of this workerd and the record of how it was generated, see "System call allowlist" in section 4) |
| `lib/` | `lib/cowctl/`: `cowctl` and the wrangler adapter with their dependencies |
| `docker/` | The compose file `docker-compose.yml`, `docker-compose.sandbox.yml` (section 3), `entrypoint.sh` for the Coworkerd services, `storage-entrypoint.sh` for storage, the `Dockerfile`, `.env.example`, and `examples/hello/`: the example project the compose `tool` service mounts by default |
| `examples/` | `hello-world`, `durable-counter` (the quickstart's Durable Object counter with one D1 query, section 9 of the quickstart) and two official Cloudflare templates |
| `docs/` | This document, the quickstart, the compatibility scope, the error codes, the databases guide, the Durable Objects guide and the guide to outbound TCP |
| `INSTALL.md` | A copy of this document; read it first after unpacking |
| `VERSION` | What `coworkerd --version` prints |
| `SHA256SUMS` | The SHA-256 of every file in the package |

A Mac (Apple silicon) uses `arm64`; most Linux servers use `amd64` (`uname -m` is `x86_64`).

Keep `storage-entrypoint.sh` beside the Compose file from the same package. Compose mounts it read-only into
the storage container; copying only the YAML is insufficient. Storage uses an init process to reap children and
allows 40 seconds for a normal stop. Preserve that budget when using an external service manager. A forced
storage termination remains a failure; a supervisor exiting does not imply that the store shut down cleanly.

Requirements: **Docker Engine 28 or newer** (compose's internal network uses `gateway_mode_ipv4: isolated`, which only exists from 28.0; 27.x rejects it) and the Docker Compose plugin (Docker Desktop on the Mac includes it; the compose file uses volume `subpath` and the healthcheck's
`start_interval`; use a Compose version that supports both). Budget memory for the ordinary and quarantine slots, the durable processes and their resident isolates, plus the control plane and object store; the durable process count and resident-object target are configured below.

Bare-metal Linux requires **glibc ≥ 2.38**: Debian 13 or Ubuntu 24.04 and later; Ubuntu 22.04 and Debian 12 report `GLIBC_2.38 not found`. Compose users are unaffected because the image includes its Debian trixie base.

**Virtual-machine hosts.** Provision memory so the host does not reclaim the guest's free pages. Before installing,
run `coworkerd check host` (default 256 MiB), or `coworkerd check host 3072` for a larger sample. It requests fresh
anonymous memory, writes each page, and prints one JSON line with counts of 1 MiB chunks taking at least 5, 20 and
100 ms, their total slow-chunk wall time, and the eight largest chunks' wall, user and system CPU times. Exit status
is 1 when any chunk took at least 20 ms, 0 otherwise, and 2 when the check could not complete. A clean sample does
not rule out intermittent stalls. `balloon` lists each Linux virtio balloon device's feature bits and whether bit 5
(free page reporting) was negotiated; a missing driver, no devices, a read error and a non-Linux system are reported
separately. Negotiation is a warning, not proof of a current stall.

In our validation VMs, a first touch of 1 MiB took as long as 419 ms and the guest charged most of that time as the
faulting thread's system CPU. A light request can therefore exceed its CPU limit before doing much application work.
An operator can disable free-page reclaim on the host or reserve guest memory so it stays backed. Another option is
to make the guest's balloon driver inactive; that is a root-level system configuration for the operator to apply and
maintain. Coworkerd only measures and reports: it does not change the driver, kernel settings or request limits.

## 2. Option one: compose, one node (one command)

```bash
# 1. Verify and unpack the package (amd64 as the example)
sha256sum -c --ignore-missing SHA256SUMS      # skips the lines of files you did not download; on a Mac: shasum -a 256 -c --ignore-missing SHA256SUMS
tar -xzf coworkerd-0.7.20-linux-amd64.tar.gz
cd coworkerd-0.7.20-linux-amd64/docker

# 2. Start the cluster: the object store, initialization, one node and the control plane; the first start pulls ghcr.io/coworkerd/coworkerd:0.7.20; --wait waits until the ingress is ready (usually 10-30 seconds)
docker compose up -d --wait

# 3. The administrator creates a tenant and a credential, deploys hello-world and sends the first request: with cowctl, see the quickstart (quickstart.md), sections 2-3
```

**A host that cannot reach `ghcr.io`.** From a machine that reaches `ghcr.io` and a registry the host can reach, copy
the image into that registry. `--all` copies the index with both architectures, and `--preserve-digests` keeps its
digest or fails:

```bash
skopeo copy --all --preserve-digests docker://ghcr.io/coworkerd/coworkerd:0.7.20 docker://registry.example.com/coworkerd:0.7.20
```

Then set `COWORKERD_IMAGE_REPOSITORY=registry.example.com/coworkerd` in `.env` (below), and `docker compose up`
pulls the image from that registry. The copy has the digest of the release page, so the pin above holds for it too.
Before an upgrade, copy the new version the same way. The store's image comes from Docker Hub
(`chrislusf/seaweedfs`, pinned by digest in the Compose file). A host that cannot reach Docker Hub needs a mirror of
Docker Hub that holds it (`registry-mirrors` in the Docker daemon's configuration); this step was not tested.

The services: `secrets` and `init` run at every start and exit, `storage` is the object store (SeaweedFS 4.48), `node-1` the node and `apiserver` the control plane (the API `cowctl` connects to);
`node-2` and `node-3` are in the profile `cluster` (section 3), and `tool`, the operations tool, in the profile `tools`, run on demand. The store's bucket `coworkerd` holds desired state and uploaded durable history. Node volumes also hold SQLite files and the local append log; retain them because they may contain the latest confirmed tail.

**What `secrets` generates.** On the first start the `secrets` container (no network, exits once it is done) generates every credential of the cluster into the data volume named `secrets`, and on every later start only what is missing:

| Credential | Used by |
| --- | --- |
| The object store identity `deploy` | The control plane and `tool`: it reads, writes and lists the whole bucket, as the store's administrator (`init` creates the bucket with it) |
| An object store identity `node-<nodeId>` for every node | That node: it reads what a node reads -- including usage reports under `nodes/` -- and writes only its own `members/<nodeId>/` and `nodes/<nodeId>/` and the objects' own prefixes (section 4, "Object storage identities") |
| The **secrets key** `secrets-key.json` | The control plane seals secrets' values with it before they are stored, and every node opens them with it |
| The **cluster key** | The nodes sign their peer connections with it (section 12) |
| The **management token** (unless `COWORKERD_MANAGEMENT_TOKEN` is set) | The control plane, the operations tool and operators calling a node's management endpoints (section 8); nodes sign their own sessions with the cluster key |
| The **admin credential** (unless `COWORKERD_ADMIN_CREDENTIAL` is set) | The administrator of `/v1`, used by `cowctl`'s administrator subcommands (`tenant`, `credential`, `node list`, `usage --all`) |

From the identities it writes the store's identity file `s3.json`, which holds the deploy identity, and a file per node, `storage/hotload/<id>.weed`, which the store's container puts into the store's filer (again at every start, from the identities in the volume), and it writes the configuration that closes the store's own gRPC interface to everyone. It puts each credential into the
directory of every service that reads it, on a "whoever reads it gets it" basis, and the store, the nodes, the control plane and `tool` each mount only their own directory, read-only (`secrets` and `init` mount the whole volume): a node has its own identity, the cluster key, the secrets key and the management token;
the control plane (and `tool`) has the deploy identity, the secrets key, the management token and the admin credential; the store has `s3.json`, its gRPC configuration and the nodes' identities (`hotload/`). The nodes it prepares are `COWORKERD_NODE_IDS` of the `secrets` service in `docker-compose.yml`: `node-1,node-2,node-3`.

**What `init` does.** It creates the bucket and runs `coworkerd check storage` with the deploy identity for writes and the first node's identity for reads.
The check requires the store to refuse unsigned requests, preserve the first sequential create, complete a concurrent create round without request errors,
and return `Date` and `LastModified` on listings. This machine's clock must be within 2 s of the store's. `init` retries failed checks for up to two minutes
while the store starts and logs the check's result as one line,
`[init] {"contract":{...}}`, which also reports `conditionalPutAtomic` (whether create-if-absent holds under concurrency) and `policy` (whether the first node's identity is held to its own prefixes).
Then `coworkerd-apiserver tool init` writes the cluster's marker `cluster/bucket` and makes sure the system tenant `default` is active, keeping its setup file in the `secrets` volume (`[init] {"operation":"init",...,"format":"created",...}`, and `"present"` on a later start, which only verifies; see [fresh setup](#fresh-setup-for-07));
nodes and the control plane refuse to start on a bucket without the marker. Every later `up` runs `secrets` and `init` again and leaves existing credentials and state untouched.

On a fresh start, SeaweedFS can log `InvalidAccessKeyId` (`attempted key … not found`) if `init` reaches it before
the first node's storage identity has loaded. The message shows the access key ID. The startup check retries while
the store initializes. If the warnings persist after startup, check the node's storage identity and the store's
`[storage-hotload]` logs.

Common operations:

| What | Command |
| --- | --- |
| Show the admin credential | `docker compose run --rm tool admin-credential` (for `cowctl`'s administrator subcommands: `COWCTL_TOKEN=$(...) cowctl tenant list`) |
| Show the management token | `docker compose run --rm tool token` |
| Show the nodes' state | `COWCTL_TOKEN=<admin credential> cowctl node list`; or read a node directly: `curl -H "Authorization: Bearer $(docker compose run --rm tool token)" http://127.0.0.1:18080/__coworkerd/state` |
| Show the store's check | `docker compose logs init` |
| Show logs | One Worker's: `cowctl logs` (see section 4 of the quickstart); the node's own: `docker compose logs -f node-1`; all of workerd's output is in `logs/workerd.log` of the node's data volume (tenant `console.*` output appears there as plain lines without attribution; the lines `cowctl logs` shows reach the node separately over workerd's per-Worker tail channel, attributed to the Worker that wrote them), rotated at 256 MiB x 4 |
| Add a node | `docker compose run --rm secrets add-node <nodeId>`, then start it: "Adding a node" below |
| Rotate the cluster key | `docker compose run --rm secrets rotate-cluster-key add`, then `promote`, then `retire` (section 12) |
| Stop (keep the data) | `docker compose down` |
| Stop and delete all data | `docker compose down -v` |
| Show the version | `docker run --rm ghcr.io/coworkerd/coworkerd:0.7.20 version` |

Allow about 30 seconds for `docker compose down` with the bundled SeaweedFS. The filer's gRPC drain can take
15 seconds, followed by the volume server's 10-second heartbeat wait. A later `up -d --wait` on retained volumes
can also take around 30 seconds while the `init` storage checks and the service health checks run.

To change the image, ports, tokens or the project directory, copy `.env.example` to `.env` and edit it (every entry may be left out):

| Variable | Default | Effect |
| --- | --- | --- |
| `COWORKERD_IMAGE_REPOSITORY` | `ghcr.io/coworkerd/coworkerd` | The image repository the services start: a registry of your own that holds a copy (section 2, "A host that cannot reach `ghcr.io`") |
| `COWORKERD_VERSION` | `0.7.20` | The tag the services start, the version; `0.7.20@sha256:<digest>` starts exactly the image of that digest (section 1) |
| `COWORKERD_BIND` | `127.0.0.1` | The local address the ingress ports and the control plane's port bind to; set `0.0.0.0` to let other machines reach them |
| `COWORKERD_HTTP_PORT` (`_2`, `_3`) | `18080` (`18081`, `18082`) | The local port of node-1's (node-2's, node-3's) ingress |
| `COWORKERD_CONTROL_PORT` | `18090` | The local port of the control plane (the API `cowctl` connects to) |
| `COWORKERD_MANAGEMENT_TOKEN` | empty: the one `secrets` generated | Your own management token (16-4096 visible characters, no spaces); used from the control plane to the nodes and by the nodes' management endpoints |
| `COWORKERD_ADMIN_CREDENTIAL` | empty: the one `secrets` generated | Your own admin credential for `/v1` (same rules); used by `cowctl`'s administrator subcommands, do not give it to tenants |
| `COWORKERD_PROCESS_COUNT` | `1` | Ordinary workerd processes per node (plus 2 quarantine processes, see `quarantineProcesses` in section 5) |
| `COWORKERD_EGRESS_TCP_PUBLIC_PORTS`, `COWORKERD_EGRESS_TCP_PRIVATE_PORTS` | empty: no port is open | The ports that tenant code may reach by raw TCP, on public and on private addresses, such as `5432,6379,9000-9100` ("Outbound TCP" in section 11) |
| `COWORKERD_EGRESS_CLUSTER_ADDRESSES` | empty | More addresses of the cluster that tenant code must not reach: addresses, networks such as `10.1.0.0/16`, or `HOST[:PORT]`, separated by commas. Fill it in before you open a port. An entry that is none of these stops the start |
| `COWORKERD_PROJECT_DIR` | `./examples/hello` | The local directory mounted at `/work` in the `tool` container (the project to deploy) |
| `COWORKERD_PROJECT` | `coworkerd` | The compose project name (to tell several clusters on one machine apart) |

**The store's other interfaces.** Only SeaweedFS's S3 gateway listens on the store container's network; its master, volume and filer servers listen on the container's loopback, and the gateway's own gRPC interface takes only client certificates of a certificate authority that has signed none and whose key is not kept; the gateway's own certificate, whose key the volume holds under `storage/`, comes from another authority, so it opens nothing either.
The filer also serves an identity service without authentication, which the loopback keeps closed: do not publish the filer's ports. The initialization scripts discard `weed shell`'s `s3.configure` output. Treat identity-management output and `docker compose logs storage` as potentially containing credentials; redact them before sharing.

### Adding a node

A node joins a running cluster with an identity of its own, which the store takes without a restart. For a fourth node `node-4`:

```bash
docker compose run --rm secrets add-node node-4
cat > docker-compose.node-4.yml <<'YAML'
services:
  node-4:
    image: ${COWORKERD_IMAGE_REPOSITORY:-ghcr.io/coworkerd/coworkerd}:${COWORKERD_VERSION:-0.7.20}
    init: true
    restart: unless-stopped
    stop_grace_period: 45s
    environment:
      COWORKERD_STORAGE_ENDPOINT: http://storage:8333
      COWORKERD_MANAGEMENT_TOKEN: ${COWORKERD_MANAGEMENT_TOKEN:-}
      COWORKERD_PROCESS_COUNT: ${COWORKERD_PROCESS_COUNT:-1}
      COWORKERD_EGRESS_TCP_PUBLIC_PORTS: ${COWORKERD_EGRESS_TCP_PUBLIC_PORTS:-}
      COWORKERD_EGRESS_TCP_PRIVATE_PORTS: ${COWORKERD_EGRESS_TCP_PRIVATE_PORTS:-}
      COWORKERD_EGRESS_CLUSTER_ADDRESSES: ${COWORKERD_EGRESS_CLUSTER_ADDRESSES:-}
      COWORKERD_NODE_ID: node-4
      COWORKERD_PEER_ADDRESS: node-4-peer:8934
      COWORKERD_PEER_LISTEN_ADDRESS: node-4-peer:8934
    healthcheck:
      test: ["CMD", "coworkerd-entrypoint", "healthcheck"]
      interval: 5s
      timeout: 3s
      retries: 3
      start_period: 120s
      start_interval: 1s
    networks:
      frontend: {}
      backend:
        aliases: [node-4-peer]
    ports: ["${COWORKERD_BIND:-127.0.0.1}:18083:8930"]
    volumes:
      - node-4-data:/var/lib/coworkerd
      - {type: volume, source: secrets, target: /var/lib/coworkerd-secrets, read_only: true, volume: {subpath: nodes/node-4}}
volumes:
  node-4-data:
YAML
docker compose -f docker-compose.yml -f docker-compose.node-4.yml up -d --wait node-4
```

`secrets add-node node-4` (one line per step, never a value) creates the directory `nodes/node-4/` with the node's own identity and the cluster's keys, and writes
`storage/hotload/node-4.weed`, which the store's container applies within about 2 seconds with `weed shell`'s `s3.configure` -- kept in the store's filer and in force at once, so the store is not restarted.
The file defines `node-4` as `docker-compose.yml` defines `node-3` -- except that it has no profile and does not wait for `init`, being for a cluster that runs -- with that directory and the ingress on local port `18083`; once it is ready, it is a member like the others (`cowctl node list`).
Measured on a three-node cluster: `node-4` was ready about 4 seconds after `add-node` returned, the store still running since its start.
Pass both files to every later compose command for this cluster (or write `COMPOSE_FILE=docker-compose.yml:docker-compose.node-4.yml` into `.env`), for example to stop and delete it:
`docker compose -f docker-compose.yml -f docker-compose.node-4.yml --profile cluster down -v`.

Adding the id to `COWORKERD_NODE_IDS` of the `secrets` service and running `up` again goes the same way. Restarting the store (`docker compose restart storage`) applies every hotload file again, with a period of storage unavailability: the nodes keep serving the tenants they already hold (see [checking a tenant deployment](#checking-a-tenant-deployment-in-07)), and the control plane reads the store for every request, so its reads and changes can answer `503 STORAGE_UNAVAILABLE`. A failed answer can follow a committed write; inspect the resulting state before retrying a mutation.
Do not edit `s3.json` or the hotload files by hand: `secrets` writes them again from the volume's identities at every start, a hotload file for every `nodes/<id>/` directory.

**Removing a node** for good: stop it, then `docker compose run --rm secrets remove-node node-4` removes its directory `nodes/node-4/` and its `storage/hotload/node-4.weed`, and writes `storage/hotload/node-4.remove.weed`, which the store's container applies within about 2 seconds with `s3.configure`'s deletion: the identity leaves the store's filer, and requests signed with it are refused from then on, without a restart of the store.
This holds for every node, `node-1` to `node-3` included: `s3.json`, which the store reads at its start, holds only the deploy identity, and every node's identity is a `storage/hotload/<id>.weed` that the store's container puts into the filer at each of its starts and whenever one appears. Take an id that is in `COWORKERD_NODE_IDS` out of it as well (the line `remove-node` prints says `"inNodeIds":true`), or the next `up` gives that node a new identity.

The bundled SeaweedFS store uses 1024 MiB volumes and automatically sets its volume count from the free space of
Docker's data disk (`-volume.max=0 -master.volumeSizeLimitMB=1024`). It has no fixed 1.28 GB cap; available disk space,
SeaweedFS's free-space reserve and metadata limit capacity. Reserve enough space for at least one 10 GiB object's
history plus the cluster's other data. Accumulated small logs can far exceed the object's current SQLite size.
Since [#964](https://github.com/coworkerd/coworkerd/pull/964), each merge adds a file alongside the original small logs.
Budget for both. For production, use your own object storage with capacity planning and the required consistency properties.

## 3. Option two: compose, three nodes

```bash
docker compose --profile cluster up -d --wait
for port in 18080 18081 18082; do curl -s http://127.0.0.1:$port/acme/hello-world; done
# All three ingresses take requests; a Worker runs on its home node (computed from the full name tenant/Worker) unless the receiving node ran that version within the last 30 s (even then about one request in twenty goes to the home node); otherwise the request is forwarded
docker compose --profile cluster down -v      # stops all three nodes and deletes the data
```

Each node registers an epoch below `members/<nodeId>/`, writes its heartbeat every 5 seconds and lists
`members/` every 5 seconds. Nodes connect by their aliases on the internal network (`node-N-peer:8934`).
A separate GET checks for the next deployment every 5 seconds. After activation, `cowctl deploy` waits up to
15 seconds for confirmation of the tenant's writer and sequence. A warning means publication succeeded
but confirmation is incomplete. `--no-wait` prints the published position and skips the confirmation check.
A node that stops is dropped by the others at their next listing, one that crashed about half a minute after its last heartbeat; a fourth node joins as "Adding a node" in section 2 describes.

**The sandbox under compose**: the nodes' `sandbox.mode` defaults to `auto` -- each workerd starts through `coworkerd-launcher` in a least-privilege environment (see "Sandbox" in section 4),
and when the conditions are not met workerd starts directly with a warning. Docker's default seccomp profile does not let a process without `CAP_SYS_ADMIN` create namespaces, so **in a cluster started with the commands above the sandbox is off**:
each node's log has a line `[sandbox] {"event":"warning",...}`, the state endpoint's `processes.sandbox.active` is `false`; the node is running without launcher isolation.
To turn it on, first meet the host prerequisites of section 4, then add the package's `docker-compose.sandbox.yml` (it only lifts the default seccomp and AppArmor profiles for `node-1`, `node-2` and `node-3` -- a node added as in section 2 needs the same settings in its own file --, adds
`no-new-privileges`, adds no capability, and sets `sandbox.mode` to `launcher`: a node that cannot set up the environment refuses to start instead of running without the sandbox):

```bash
docker compose -f docker-compose.yml -f docker-compose.sandbox.yml up -d --wait
# or write COMPOSE_FILE=docker-compose.yml:docker-compose.sandbox.yml into .env, and every later compose command takes it
```

The sandbox Compose file selects AppArmor `unconfined` for the node containers by default. On a Docker host
that restricts unprivileged user namespaces, load a named AppArmor profile with the `userns` permission and set
`COWORKERD_SANDBOX_APPARMOR_PROFILE` in `.env` to that profile's name. Compose applies it to the three node
containers. See the host prerequisites in section 4.

## 4. Option three: bare metal (Linux, systemd)

Bare-metal Linux requires **glibc ≥ 2.38**: Debian 13 or Ubuntu 24.04 and later; Ubuntu 22.04 and Debian 12 report `GLIBC_2.38 not found`. Compose users are unaffected because the image includes its Debian trixie base.

For running the nodes and the control plane directly on Linux hosts, with your own object storage.

**Which object store.** The SeaweedFS store of the compose file serves only the containers of that compose project:
its port 8333 is on the compose file's `backend` network, which is internal (no route to or from the host), and
each node's storage identity exists only in the `secrets` volume, with no command that hands it out. The supported
combinations are therefore: the compose install with its bundled store, every node on the one machine (sections 2
and 3); or nodes on several machines, installed as this section describes, with your own S3-compatible store and an
identity you create for each node. Do not point nodes on other machines at the bundled store.

**Preparation**

- S3-compatible object storage and a bucket. The compose files pin **SeaweedFS 4.48**.
  Verify that concurrent creates of the same key with `If-None-Match: *` have exactly one winner.
  Check `conditionalPutAtomic: true` in the output of `coworkerd check storage`. The command can exit
  successfully with this flag false, as observed on SeaweedFS 3.97.
  The store must also support read-after-write consistency, overwrites, and ordered listings with
  each object's `LastModified` and ETag and the response's `Date`. It must accept both presigned
  reads (host only, unsigned payload) and writes signed in the `Authorization` header.
  Keep versioning off and **create the bucket first**, then deploy.
- One identity of the store for the control plane (`deploy`: it creates the bucket -- the self-check's first request -- and reads, writes and lists it; compose gives it SeaweedFS's `Admin`, `Read`, `Write` and `List`) and one for each node, held to the policy in "Object storage identities" below.
  Confirm them with the package's self-check, here with node-1's identity:
  `AWS_ACCESS_KEY_ID=<deploy> AWS_SECRET_ACCESS_KEY=<deploy> COWORKERD_READ_ACCESS_KEY=<node-1's> COWORKERD_READ_SECRET_KEY=<node-1's> COWORKERD_READ_NODE_ID=node-1 bin/coworkerd check storage http://storage:8333 coworkerd`
  It creates the bucket, writes a probe object and reads it back with the node's identity, expects unsigned requests to be refused, and checks sequential
  create-if-absent, a listing's `Date` and `LastModified`, and this machine's clock within 2 s of the store's.
  It prints one line for each request of the signature probe and then `{"contract":{...}}`. The concurrent round races eight conditional creates
  on each of twenty keys. `concurrency.statuses` counts successful creates, precondition outcomes (HTTP 412 or 409), and errors. A create resolved
  by read-back counts by its resolved outcome.
  `concurrency.retriedCreates` counts writers that sent another conditional PUT. `retryAttempts` counts the additional
  PUTs and `retriedStatuses` groups those writers by their final outcome. `confirmedAfter503` counts creates whose
  own bytes were found on read-back after a retryable PUT reply, including when only one PUT was needed.
  Each unresolved failure appears in `concurrency.errors` with the zero-based round and writer and the failed phase (`create` or `read-back`).
  The entry includes the failed request's HTTP status and S3 code when available and a category such as `refused`, `reset`, `disconnected` or
  `timed-out` for a transport failure. A failed writer that sent additional PUTs carries its `retries` count.
  Any such failure sets `ok: false`, adds `concurrency` to `failedStages`, and makes the command exit 1.
  The separate `conditionalPutAtomic` flag records whether exactly one writer won per key. The node identity's `policy` and the presence of the
  cluster's marker are also reported.
- The cluster's **secrets key**, one file for the control plane and every node: `printf '{"key":"%s"}\n' "$(openssl rand -hex 32)" > secrets-key.json`, then copy it to each of them as `/etc/coworkerd/secrets-key.json`, owned by coworkerd, mode 0600.
- The **cluster key** (section 12), one file for every node: `printf '{"keys":[{"id":"k1","secret":"%s"}]}\n' "$(openssl rand -hex 32)" > cluster-key.json`, then copy it to each node as `/etc/coworkerd/cluster-key.json`, owned by coworkerd, mode 0600.
- An ordinary user, for example `useradd --system --home-dir /var/lib/coworkerd coworkerd`; the programs go into `/opt/coworkerd` (the unpacked `bin/`).
- **The sandbox's prerequisites** (see "Sandbox" below): Linux allows unprivileged user namespaces; `kernel.yama.ptrace_scope` is 1 (Ubuntu's default) or stricter. On Ubuntu 24.04 this means loading the AppArmor profile of "AppArmor restrictions" below before the first start.
- Clocks within 2 seconds of the store's (NTP): a node refuses to start beyond that.

**Sandbox**: the node starts each workerd process through `bin/coworkerd-launcher`; the process runs in a read-only root directory holding only the few files it needs (a new mount namespace), without a usable network
(a new network namespace: `lo`, down -- on a kernel with tunnel drivers loaded also their inert fallback devices, down -- and no route), as 65534 in a new user namespace, without any capability, with `no_new_privs`; when the node is killed, its workerd processes end with it.
At its first request -- the node's readiness probe -- workerd marks itself non-dumpable (the bit the launcher sets is reset by `execve`, so workerd sets it again itself); a node's workerd processes share one outside uid, so the host also needs
Yama's `kernel.yama.ptrace_scope=1` (attach only to descendants; Ubuntu's default, 2 and 3 are stricter) to keep them from attaching to each other.
The launcher has to create user namespaces as an ordinary user and mount inside them. To check (run the launcher's own check as the user that runs the node; `ok` means the prerequisites are met; on failure it prints a line
`[coworkerd-launcher] {"event":"failed",...,"step":...}` saying which step failed):

```bash
sysctl kernel.apparmor_restrict_unprivileged_userns     # no such key or 0: not restricted by this
cat /proc/sys/user/max_user_namespaces                  # greater than 0
cat /proc/sys/kernel/yama/ptrace_scope                  # 1 or greater; when 0: echo 'kernel.yama.ptrace_scope = 1' | sudo tee /etc/sysctl.d/60-coworkerd-ptrace.conf && sudo sysctl --system
sudo -u coworkerd /opt/coworkerd/bin/coworkerd-launcher --user --net --ipc --uts --root /tmp --drop-caps --no-new-privs --check && echo ok
```

**AppArmor restrictions:** the tested Ubuntu 24.04 machines had `kernel.apparmor_restrict_unprivileged_userns=1` (in a bare-metal install on Ubuntu 24.04, loading the profile below let the launcher start; lifting the restriction for the whole machine let the launcher's check pass on an Ubuntu 24.04 machine, with compose's `docker-compose.sandbox.yml`): a user namespace created by a process without an AppArmor permission has no capabilities in it,
and the check above fails at the step `id-maps`: the `[coworkerd-launcher]` line it prints has `"step":"id-maps"` and `"error":"cannot open /proc/self/setgroups"`, and a node in `auto` mode logs a `[sandbox]` warning whose reason starts with the same step and error. The message does not name AppArmor. Pick one:

- Permit only the launcher (recommended): `/etc/apparmor.d/coworkerd-launcher`

  ```
  abi <abi/4.0>,
  include <tunables/global>
  profile coworkerd-launcher /opt/coworkerd/bin/coworkerd-launcher flags=(unconfined) {
    userns,
  }
  ```

  then `sudo apparmor_parser -r /etc/apparmor.d/coworkerd-launcher`; verify the profile is loaded again after a reboot;
- or lift the restriction for the whole machine: `echo 'kernel.apparmor_restrict_unprivileged_userns = 0' | sudo tee /etc/sysctl.d/60-coworkerd-userns.conf && sudo sysctl --system`.

At startup the node prints a line `[sandbox] {...}`: `active` being `true` means it is in effect; the state endpoint's `processes.sandbox` says the same, and each process's `sandbox.observed.layers` are the layers the node
read from `/proc`. `sandbox.mode` defaults to `auto`: when the prerequisites are not met, workerd starts without the sandbox and a separate warning line is printed; `launcher` refuses to start when the prerequisites are not met (recommended for production);
`off` turns it off.

### System call allowlist

Before handing the process to workerd, the launcher installs the last layer of the sandbox. The system call allowlist **is generated by the build from profiles of this workerd**
(`bin/coworkerd-syscalls-startup.txt` and `coworkerd-syscalls-steady.txt`, shipped in the package; the `syscalls` section of the release record `.json` holds their hashes and the hash of the
workerd they belong to), not written into the code -- following upstream, changing the compiler or changing build options can all change the set. The comment at the top of the file says which workerd it was generated for, and the node checks the pair itself when it starts: with a list that does not name its workerd, `sandbox.mode` `launcher` refuses to start,
and `auto` runs workerd without the filter (every other layer in effect, a `[sandbox]` warning line, `processes.sandbox.syscalls.active` false with the reason); a binary replaced while the node runs that the list does not cover
is refused by the launcher at its start (the state endpoint's `lastExitCategory` is `launch-failed`, with both hashes in the reason).

Three modes (`sandbox.syscalls.mode`, default `observe`):

| Mode | Behaviour | When to use it |
| --- | --- | --- |
| `off` | No filter is installed | Temporarily, while investigating a sandbox problem |
| `observe` | A call outside the allowlist **is first reported to the server, then executed as usual**; the process behaves the same (the kernel's "notify the supervisor, then allow", from 5.5; the supervisor is the local node process) | The default. Run a new allowlist this way first |
| `enforce` | A call outside the allowlist **kills the whole process**; the server classifies such an exit as `syscall-denied` and counts it into that slot's restart backoff, and the tenant requests in flight at the time get 503 | After the checks below |

**Both published tables can be enforced.** The release's package test starts ordinary, quarantine and durable
processes on three nodes with both tables in `enforce`, on both architectures, and fails if the filter ends a
process. In 0.6.0, enforcing both could kill a child process before it was ready
([#163](https://github.com/coworkerd/coworkerd/issues/163)). The defaults stay `observe` for the startup table
(`sandbox.syscalls.mode`) and `off` for the steady-state table (`sandbox.syscalls.steady.mode`). A table is
generated from profiles, and a host or a load can reach a call that the profiles did not. Check on your own
hosts before you enforce.

**Before switching the startup table from `observe` to `enforce`**, run both checks below. This applies to the
published table and to a locally generated one.

1. run a complete regression (not just a core subset), with zero observations;
2. soak with real traffic for a while (for example 2 hours of mixed load), still with zero observations.

Both look at the state endpoint's `processes.sandbox.syscalls`:

```bash
# The management endpoints need the token (section 8; for a compose cluster get it with docker compose run --rm tool token)
curl -s -H "Authorization: Bearer $TOKEN" localhost:8930/__coworkerd/state \
  | python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin)["processes"]["sandbox"]["syscalls"], indent=1, ensure_ascii=False))'
```

| Field | Meaning |
| --- | --- |
| `mode`, `active`, `reason` | The configured mode; whether it is really installed at every start; why it was not installed |
| `allowlist.path`, `sha256`, `calls`, `workerdSha256s`, `workerdSha256Running`, `workerdSha256Matched` | Which file was read, its hash, how many calls, the workerd binaries it covers, the workerd file this node hashed at its start (each process keeps this `binarySha256` until the node restarts), and which one matched |
| `notifications`, `observed[]` | The calls reported in observe mode: the total count, and the list deduplicated by call number (call number, name, count, first and last time, thread names, which processes) |
| `denied`, `recentDenials[]` | The number of processes the filter killed in enforce mode, and the latest records |
| `interrupted`, `errors` | How often the thread was already interrupted by a signal while a notification was being produced; how often the supervision itself failed (should be 0) |

**What to do about an observation**: each record is a log line `[syscall-observed] {...}` (rate-limited to one line per call number per 10 seconds; the counts are not affected) with the call (`call`, `name`), its total `count`, and this observation's `processId`, `processClass` (`ordinary`, `quarantine` or `durable`), `generation`, `pid`, `tid`, `thread`, `countThisProcess`, `mode`, `allowlistSha256` and `observedAtUnixMs`.
Steps:

1. Tell from `name`/`call` and `thread` who made it (thread names tell V8's worker threads, our watchdog thread and the main thread apart);
2. confirm whether it is **really needed** (for example a path only some load reaches, a connection only some generation opens) or a sampling artifact;
3. if it is really needed, generate the allowlist again with `--relax <call name>` of the generator `scripts/syscall-allowlist.py`, which adds the call to both tables and records it in `allowlist.json` under `relaxed` and in its
   `evidence` as "added by the operator (--relax)" -- the reason itself is not recorded, so keep it yourself; the generator needs the source tree (the package ships no `scripts/`), the workerd file (`--workerd`), the profile summaries it takes with `--profile`
   (the release record keeps only their digests), and a Linux machine of the package's architecture with a C compiler and the kernel's system call headers: it writes the call numbers of the machine it runs on;
4. after putting the new file in place, restart the server (processes started before keep the filter they started with, and the state endpoint reports the file read at the server's start and counts since then; the launcher reads the file at every start), then repeat the two steps above to confirm the count is back to zero.

**Replace the complete package on a stopped node.** The startup allowlist names the supported
kernel hashes. The launcher checks the file at each launch. The node selects its executable and
launcher at startup. Keep its release directory intact while it is running, including both syscall
allowlists. A file replacement cannot upgrade a live slot. On Linux a restart after a crash uses
the executable opened at node startup. A sandboxed launch also needs the path to name that
same file. If either check fails, the slot stays down with a configuration error. Drain and
restart the node with a complete release.
See [upgrading nodes](#from-074-to-0716-to-0717).

The launcher installs the startup table, which has to contain the calls used only during startup (the filter stays in force after `execve`). The narrower steady-state table is installed by workerd itself at its first request, with its own mode:
`sandbox.syscalls.steady.mode` (`off`/`observe`/`enforce`, default `off`; environment variable `COWORKERD_SANDBOX_SYSCALLS_STEADY`); workerd writes a line `[coworkerd-seccomp]` into `logs/workerd.log` saying what it installed; the state endpoint's
`processes.sandbox.syscalls.steady` reports the mode and the table's hash, each process's `sandbox.syscalls.steadyMode` its mode and `sandbox.observed.layers.steadySyscalls` whether the second filter is on.

The steady-state table is `off` by default. Run it in `observe` first and switch it to `enforce` only after the
checks above produce zero steady-state reports in `logs/workerd.log`.
Steady `observe` also requires the startup table to be in `enforce`: each process has only one seccomp notification listener, which startup `observe` holds, so the node rejects steady `observe` under startup `observe` with an `EBUSY` reason (`auto` warns and leaves steady off; `launcher` refuses to start); steady `enforce` is unaffected.
It is part of a workerd upgrade too: workerd reads only the table's call numbers, without a digest check, and the node checks it against the binary only at its own start, so replace it in the same order as the startup table.

**The V8 sandbox and memory protection keys**: the V8 sandbox per isolate is an optional build configuration of the workerd kernel (`--config=coworkerd-sandbox` in the fork's `.bazelrc`, kernel patch 0043), off by default: the release's `workerd` and `coworkerd-threaded` are built without it, the node reports `mode` `off` (below) and keeps `processPool.threadedResidentLimit` as configured, and what follows about sandboxes, guard regions, per-process limits and buffers applies only to a kernel built with it. In such a build every Worker's isolate in an ordinary process has its own V8 sandbox of 8 GiB (4 GiB for its objects, 4 GiB for its buffers): a bug in V8 that lets a Worker corrupt memory reaches no further than its own sandbox -- not the process's own memory, not another Worker's. Around each sandbox there must be either memory protection keys (the hardware fence Cloudflare uses) or V8's guard regions, 64 GiB of unmapped address space in front and behind. The configuration has the guard-region mode only. Guard regions make one isolate reserve 136 GiB of address space (virtual, not memory: monitoring shows a large virtual size, which is not a leak), so a process with 48-bit addresses (128 TiB for user space) holds about 720 Workers; the node computes the per-process limit at startup from the address space and `vm.max_map_count`, keeps 10% below it, and lowers each ordinary process's resident limit (`processPool.threadedResidentLimit`) to it. The number of ordinary processes stays `processPool.count`, so the node holds `processPool.count` x the lowered limit resident Workers in them (one process, the default, holds about 650 on our test machine instead of 1,840); for more, raise `processPool.count` -- every process gets its share of the memory budget (`processPool.threadedMemoryBytes`, section 5). A Worker beyond the limit is refused (`OVERLOADED`), never the end of the process. Inside its sandbox one Worker's ArrayBuffers together take at most 2 GiB (a pool reserved and committed when the isolate is created: on a host with strict overcommit, `vm.overcommit_memory=2`, or a data limit for the node, `ulimit -d` or systemd's `LimitDATA=`, every resident Worker counts 2 GiB of commit, so leave those off), one Wasm memory at most 1 GiB; one buffer larger than the pool (or a resizable buffer whose maximum is) is a `RangeError` the Worker can catch, and any other buffer counts against the Worker's memory limit as without the sandbox (above it the request ends with `MEMORY_LIMIT_EXCEEDED`).

`sandbox.protectionKeys` (environment variable `COWORKERD_SANDBOX_PROTECTION_KEYS`):

| Value | Behavior in this release |
| --- | --- |
| `auto` (default) | Probes the keys and reports them; runs with guard regions |
| `off` | Guard regions |
| `required` | Refuses to start without keys, naming what is missing: the CPU (no `pku` in `/proc/cpuinfo`), the kernel (`pku` without `ospke`), or the container (`pkey_alloc` fails, for example under a seccomp profile that does not allow it). On a machine with keys it refuses too, since this release has no protection-key mode yet |

At startup the node prints `[server] {"event":"v8-sandbox","plan":{...}}`: `mode` (`guard-regions`; `off` for a workerd built without the V8 sandbox; `unknown` when the probe of `coworkerd-threaded --sandbox-facts` failed, with a `[server] {"event":"warning","subject":"v8-sandbox",...}` line saying why: nothing is then planned and each process keeps its configured limit), `protectionKeys.state` and `reason`, `addressSpaceBytes`, `maxMapCount`, `addressLimit` and `mapLimit` (isolates per process by each), `perProcessLimit`, `configuredResidentLimit` and `residentLimit`, `processes` (always `processPool.count`), `residentCapacity` (`processes` x `residentLimit`) and, when the limit was lowered, `lowered`: the sentence `the per-process resident limit is lowered from N (processPool.threadedResidentLimit) to M (one V8 sandbox per isolate): this node holds count x M = C resident Workers in its ordinary processes; for more, raise processPool.count`, which the node also prints as `[server] {"event":"warning","subject":"v8-sandbox",...}`; the state endpoint's `processes.configuration.v8Sandbox` has the same. Each workerd also checks its own sandbox: one `[coworkerd-sandbox]` line per process and per isolate in `logs/workerd.log`; when V8 does not report its sandbox as secure (for example something already mapped in the first 4 GiB of the address space, or `vm.mmap_min_addr` above 64 KiB), the process refuses to start (exit 78) and the line says why.

To see what a machine has: `grep -o -w -e pku -e ospke /proc/cpuinfo | sort -u` (both are needed; inside a virtual machine the hypervisor must pass `pku` through), the kernel 4.9 or later, and from inside the container `python3 -c 'import ctypes,os; k=ctypes.CDLL(None,use_errno=True).syscall(330,0,0); print(k, os.strerror(ctypes.get_errno()))'` on x86-64 (`pkey_alloc` is system call 330 there; a key number means the container lets processes use keys). Do not set an address-space limit for the node or workerd (`ulimit -v`, systemd's `LimitAS=`): the sandboxes cannot be reserved under one. The per-process limit is the smaller of what the address space holds and what `vm.max_map_count` holds (the node counts 100 mappings per isolate; a resident minimal Worker uses about 55), less 10%. V8 places every sandbox at a random address, so the address space holds about three quarters of its size divided by 136 GiB: the node measures it at startup (`coworkerd-threaded --sandbox-facts` creates isolate groups until V8 refuses) -- 720 on our 48-bit test machine, a limit of 648. With `vm.max_map_count` at 65,530 (the default of many distributions; Ubuntu 24.04 sets 1,048,576) the mappings hold 635, a limit of 571. For a higher density raise `vm.max_map_count` yourself (for example `sysctl -w vm.max_map_count=1048576` and a file in `/etc/sysctl.d/`); the node never changes it.

An arm64 host needs a kernel with 48-bit virtual addresses (`CONFIG_ARM64_VA_BITS_48` or more; check with `grep VA_BITS /boot/config-$(uname -r)`, or see whether `[stack]` in `/proc/self/maps` starts with `ffff`): with 39 bits the address space (512 GiB) holds about one isolate per process. The node starts all the same, and when the limit is below 50 prints `[server] {"event":"warning","subject":"v8-sandbox",...}` with the reason; the state endpoint's `processes.configuration.v8Sandbox.warning` has it too.

**Object storage identities**. Only the deploy identity used by the control plane and the operations tool
can write the desired state. The store enforces each node's grants below. What each grant is for is in
[tenant storage permissions](#tenant-storage-permissions-in-07).

| Identity | Actions | For |
| --- | --- | --- |
| `deploy` | Create the bucket (the self-check's first request), and read, write and list it -- compose gives it SeaweedFS's `Admin`, `Read`, `Write` and `List` | The control plane and the operations tool |
| `node-<nodeId>` | Read `cluster/bucket`, `cluster/format/1`, `cluster/format/do-root-1`, `cluster/features/`, `cluster/changes/`, `cluster/retired-nodes/`, `tenant-ids/`, `namespaces/`, `hostnames/`, `tenants/`, `members/`, `do/` and `nodes/`; list `members/`, `cluster/features/`, `cluster/changes/`, `hostnames/`, `tenants/`, `do/` and `nodes/`; read, write and list `members/<nodeId>/` and `nodes/<nodeId>/`; write `do/*/shards/*` (term records, end marks and alarm hints for the Durable Object shards that any node can take over) and `do/*/objects/*` (database logs, snapshots written by restore, cuts and facet registrations). List and write `alarm-wake/` across owners (empty alarm locators); no Read action is needed there. Across `nodes/`, a node reads the other members' `nodes/<id>/durable-usage` (each node's Durable Object bytes by tenant, for the `durableObjectBytes` limit) and lists the prefix to find the usage rows and retention markers it reads for usage history ([bucket format](https://github.com/coworkerd/coworkerd/blob/main/docs/bucket-format.md)) | That node |

Every prefix ends with `/`, so that `node-1`'s policy does not cover `node-10`; a node's identity cannot read the credentials under `credentials/`, and cannot write another node's `members/` or `nodes/` entries, `cluster/` or `tenants/`.
In the pinned SeaweedFS 4.48 these are the actions of the identity's entry in its identities (`s3.json`, or the filer's, which `s3.configure` writes); for the bucket `coworkerd` and the node `node-1`:

```json
{"name": "node-node-1", "credentials": [{"accessKey": "...", "secretKey": "..."}],
 "actions": ["Read:coworkerd/cluster/bucket*", "Read:coworkerd/cluster/format/1*", "Read:coworkerd/cluster/format/do-root-1*",
   "Read:coworkerd/cluster/features/*", "Read:coworkerd/cluster/changes/*", "Read:coworkerd/cluster/retired-nodes/*",
   "Read:coworkerd/tenant-ids/*", "Read:coworkerd/namespaces/*", "Read:coworkerd/hostnames/*", "Read:coworkerd/tenants/*",
   "Read:coworkerd/members/*", "Read:coworkerd/do/*", "Read:coworkerd/nodes/*", "List:coworkerd/members/*",
   "List:coworkerd/cluster/features/*", "List:coworkerd/cluster/changes/*", "List:coworkerd/hostnames/*",
   "List:coworkerd/tenants/*", "List:coworkerd/do/*", "List:coworkerd/nodes/*", "Read:coworkerd/members/node-1/*",
   "Write:coworkerd/members/node-1/*", "List:coworkerd/members/node-1/*", "Read:coworkerd/nodes/node-1/*",
   "Write:coworkerd/nodes/node-1/*", "List:coworkerd/nodes/node-1/*", "Write:coworkerd/do/*/shards/*",
   "Write:coworkerd/do/*/objects/*", "List:coworkerd/alarm-wake/*",
   "Write:coworkerd/alarm-wake/*"]}
```

A running SeaweedFS takes a new identity at once with `weed shell`'s `s3.configure -user=... -access_key=... -secret_key=... -actions=... -apply` (what compose's `secrets` hands its store for every node), kept in its filer, and withdraws one the same way with `-delete`; it reads `s3.json` again only when it starts, and an identity read from it stays in force until then -- so compose keeps only the deploy identity there.
`coworkerd check storage` with `COWORKERD_READ_NODE_ID` reports whether a node's identity is held to the policy: the `policy` part of its last line, where writes below another node's `members/` and `nodes/` and below `cluster/`,
and reads of a credential and a revocation below `credentials/`, must be refused with `AccessDenied`, while the node's own prefixes take a write and a removal, and reads of `cluster/bucket` and both 0.6 markers and a listing of `members/` succeed. It also writes and removes an empty marker under its own `alarm-wake/<nodeId>/` prefix and lists that prefix. These three policy items are reported, not required for the storage contract. The items try no write below `tenants/` or the code's prefixes, so an identity that may write those still reports `policy.ok: true`.

#### Tenant storage permissions in 0.7

Use separate credentials for the deploy identity and each node. Keep all object store credentials
out of tenant projects. The control plane and operations tool use the deploy identity. It needs
to list `cluster/` and `do/` during setup and to read, list and write the desired state. Only
the control plane manages API credentials under `credentials/`. A tenant calls the control plane
with a tenant token and never needs bucket access.

The following table covers ordinary node operation. Read includes checking object metadata.
List applies to the indicated directory and the required subdirectories.

| Object or prefix | Node access | Purpose |
| --- | --- | --- |
| `cluster/bucket` | Read | Check the format and cluster id. |
| `cluster/format/1`, `cluster/format/do-root-1` | Read | Detect either incompatible marker, including on later checks. |
| `cluster/features/` | Read and list | Check every feature. |
| `cluster/changes/` | Read and list | Discover writers and follow their sequences. |
| `cluster/retired-nodes/` | Read | Check retired ids. |
| `tenant-ids/`, `namespaces/` | Read | Resolve registrations and permanent deletion marks. |
| `hostnames/` | Read and list | Verify claims under a hostname. |
| `tenants/` | Read and list | Read a tenant's content and list its manifest revisions. |
| `credentials/` | None | Deny reads, listings and writes, including revocations. |

**Permanent retirement** has one narrow exception. A departing node uses its own identity to
create `cluster/retired-nodes/<its own id>` once. It first closes admission, settles outstanding
work, releases its live shards and persists the decision locally. Grant no overwrite, delete or
prefix-wide write. For a lost node, the operator must prevent the id from running again and
wait for all its leases to expire before retiring it. Keep that exclusion through an uncertain
outcome. In both cases, verify the retirement record's exact key, format and node id before
cleanup. See [restart and leaving](../durable-data-format.md#64-restart-and-leaving).

Preserve the separate membership and data grants.
Read and list `members/` and `nodes/` across nodes. Restrict writes there to `members/<nodeId>/`
and `nodes/<nodeId>/`, including deletion of the node's own expired usage. Keep the final slash
so `node-1` cannot write for `node-10`. The legacy control-plane advertisement
`members/control-plane-<id>` is outside those write grants. The name `members/tool-<id>` is
reserved for feature registration.

For bucket format 2, check these grants on a fresh bucket before starting the nodes.

| Identity | Temporary keys | What the check establishes |
| --- | --- | --- |
| Deploy | `check/storage-<time>-<pid>/` | The storage check can create, read, list and remove its own test objects. |
| Node | `members/<node>/probe/check-<time>-<pid>` | The node can write and remove a membership object before it joins. |
| Node | `nodes/<node>/probe/<run>-<round>` | The policy check writes round 0. The startup measurement uses the same prefix outside the membership listing. |

Use 16 lowercase hexadecimal digits for the Unix millisecond time and 12 for the random run id.
The process id and round are unpadded decimal numbers. Keep the node's write and delete
permissions for `nodes/<node>/durable-usage`, `nodes/<node>/usage-rows/` and
`nodes/<node>/usage-retention/`. Other nodes can read these reports and list their prefixes.

**Check the effective policy before admitting nodes.** Use a disposable target with the same
policies. Run `coworkerd check storage` with the deploy and node identities and
`COWORKERD_READ_NODE_ID` as above. Inspect the individual results.
The released examples and probe do not cover the full 0.7 table. In particular, the RustFS
example alone does not establish the multipart permissions needed for snapshot recovery.

- Verify a node can read the marker, follow a change, list a tenant's revisions and read its
  module. The signed content probe uses the system tenant's module prefix.
- Verify it gets `403 AccessDenied` for credential reads and listings, for writes to desired
  state and for writes to another node's prefixes. Check its own write and removal separately.
  A missing test object alone cannot establish denial.

#### Object store retries

GET, HEAD and ListObjectsV2 retry HTTP 500, 502, 503 and 504, including responses without an S3 error code.
A signed plain PUT of a code object can retry HTTP 503 with `SlowDown` or `ServiceUnavailable` when the key is the SHA-256 of its payload. Mutable PUTs, bucket creation and POST requests are sent once. DELETE also uses one attempt, because a replay after a lost reply could remove an object recreated at the same key. HTTP 429 is returned to the caller.

A conditional create reads the key back after one of the four transient status codes or a lost reply. Matching bytes confirm the create, different bytes mean another writer won, and a 404 allows another conditional PUT within the retry budget. If the budget runs out, the client reports the store status and any filtered S3 error code it received.

By default there are at most three retries, with randomized waits of 50–100 ms, 100–200 ms, and 200–400 ms. The first eligible HTTP failure starts a recovery deadline for the request or listing page, including pauses, read-backs and subsequent attempts. First attempts use their connect, reply and per-chunk timeouts. When no HTTP retry deadline is active, GET, HEAD, listings and conditional creates have one transport retry under their usual phase budgets. A shorter caller deadline still applies.

#### RustFS evaluation

The packaged Coworkerd 0.6.0 has been evaluated on RustFS **1.0.7**, image index
`sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c`. The tested topology had
three Coworkerd nodes and four RustFS containers on one Docker Engine. Quickstart, tenant isolation,
deployment, SQL and Coworkerd process recovery passed in this topology. The latest hosted direct
check recorded zero create exceptions. The same run's separate RustFS relay fixture recorded six
`503 ServiceUnavailable` replies and failed the compatibility suite. An earlier hosted direct
check reported 11 unattributed create exceptions out of 160.
[Compatibility and latency results](../object-storage-acceptance.md)

A later healthy-store run on the merged retry change in #224 passed direct init and two deployments on
both RustFS and SeaweedFS. It observed no complete 503 replies in either separate relay fixture.
[Post-#224 comparison](../object-storage-acceptance.md#healthy-comparison-after-the-client-retry-change)

A build from commit `1e4192a4` then passed all six compatibility cases on RustFS 1.0.7 and SeaweedFS 4.48
on the same hosted machine. The cases covered the native storage check, quickstart, deployment
and tenant index convergence, S3 consistency and identities, SQL atomicity, Durable Object owner
takeover and peer acknowledgement. Each direct probe reported 20 successful creates, 140 failed
preconditions and zero terminal errors. Product recovery ran with the storage members healthy.
[Six-case comparison and build receipt](https://github.com/coworkerd/coworkerd/issues/190#issuecomment-7387351916)

RustFS 1.0.7 can be used within the tested single-host scope. Later builds with changes to the distributed
lock were outside this evaluation. The direct S3 probes observed one winner and consistent read-back
for the completed conditional create and replacement rounds. In the hosted paired baseline, the
client-observed median for conditional creates on one key was 13 ms with two writers (two of 16
replies took about 1.3 s) and 1.283 s with sixteen writers (128 replies).
The four-member setup still uses RustFS's distributed lock. Under heavier concurrent writes to one
bucket, the shared lock can time out and return HTTP 503 even when all storage members run on one
machine. Coworkerd 0.6.1 uses bounded retries with backoff on retryable 503 responses and reads back a
conditional create to check its outcome. If the retries run out, the request can still fail. If the
store acknowledges two different bodies for one key or loses an acknowledged object, Coworkerd
cannot repair the inconsistency through retries.
[Upstream lock report](https://github.com/rustfs/rustfs/issues/9329) ·
[Coworkerd assessment](https://github.com/coworkerd/coworkerd/issues/190#issuecomment-7386857782)

Across hosts, RustFS 1.0.7 with four members on three hosts passed the correctness criteria of
[#318](https://github.com/coworkerd/coworkerd/issues/318) under the recorded faults: a member killed and
restarted, a member paused and resumed, the storage links split three to one and healed, a member's
volume full, and the whole store stopped and restarted. No two conditional writers succeeded for one
key, no acknowledged write was lost, and no successful read returned bytes other than the acknowledged
ones. The result covers this version, this layout and these faults.
[Qualification record](../../tests/cluster/storage/evidence/rustfs-cross-host/qualification.md)

During such a fault the store answers some requests with 503 or not at all. Coworkerd retries reads, and
it reads a conditional create back before sending it again. A request whose retries run out fails. A
deployment can answer 503 although its version took effect, so read the Worker's versions before
deploying again. [#344](https://github.com/coworkerd/coworkerd/issues/344)

For an evaluation, create an IAM user for the control plane and a separate IAM user for each Coworkerd node. Use the
[deploy policy](../../tests/cluster/storage/rustfs-deploy-policy.json) for the control plane and the
[node policy template](../../tests/cluster/storage/rustfs-node-policy.json) for each node.
Replace `coworkerd` in the bucket ARNs with your bucket name and `NODE_ID` with the literal node ID. Keep the slash
between `NODE_ID` and `*` so that a user for `node-1` cannot write keys for `node-10`.

In RustFS IAM, create one custom policy from each document, create the users, and attach only the corresponding policy
to each user. With the RustFS `rc` CLI on a trusted administration machine, the operations are `rc admin policy create`,
`rc admin user add`, and `rc admin policy attach --user`. The [RustFS IAM guide](https://docs.rustfs.com/en/security-compliance/iam)
describes the same setup. Use the root credential for provisioning only. Write the generated `accessKey` and `secretKey`
into the service's credential file with restricted permissions. The control plane and operations tool use the deploy
identity and each node uses its own `server.json`. Configure the external endpoint and bucket in each service's
`storage` settings. The packaged `secrets` and `storage` services manage the bundled SeaweedFS identities.

Run the storage self-check directly against the endpoint with the deploy credential and one node
credential at a time. Require `contract.ok`, `conditionalPutAtomic` and `policy.ok` to be true and the
count in `concurrency.statuses.error` to be zero or absent. A nonzero count is a failed check even
when each key had one winner. `concurrency.errors` lists each failure with its HTTP status and S3 code
when the store gave them.
With `COWORKERD_CHECK_DATA_FORMAT=all` the same check also tests what the durable data format needs from the store
([section 12](../durable-data-format.md#12-what-the-store-must-do)): one JSON line per check and its result in
`contract.dataFormat`. These checks take minutes and write an object of 68 MiB, so `init` leaves them out. The deploy
policy above grants the multipart listing and abort they need. To see whether the store takes a rule that expires
unfinished uploads, name a bucket reserved for this check in `COWORKERD_CHECK_LIFECYCLE_BUCKET`: while that
bucket has no rules, the check sets the rule there, reads it back and removes the bucket's rules again. It never creates
or deletes a bucket and never reads or changes the configured bucket's rules; without a reserved bucket this fact stays
unknown.
After the check passes, initialize the bucket with the operations tool as described below.

**The configuration file** `/etc/coworkerd/config.json` (at minimum the nodeId, the object store, the secrets key and the cluster key; the rest in section 5):

```json
{
  "nodeId": "node-1",
  "advertisedAddress": "10.0.0.11:8934",
  "storage": {
    "endpoint": "http://10.0.0.6:8333",
    "credentialsFile": "/etc/coworkerd/storage.json"
  },
  "secrets": {"keyFile": "/etc/coworkerd/secrets-key.json"},
  "peerAuth": {"keyFile": "/etc/coworkerd/cluster-key.json"}
}
```

`/etc/coworkerd/storage.json` (owned by coworkerd, mode 0600): `{"accessKey": "...", "secretKey": "..."}` (this node's own identity). The secrets key file and the cluster key file must be readable by their owner only, otherwise the node refuses to start.
Without `peerAuth.keyFile` a node starts, but its peer connections are not authenticated: it prints `[server] {"event":"peer-auth","enabled":false,...}`, and a node that has the cluster key refuses its connections (`[peer-auth]` reason `missing`, section 10). Give every node the same file.
A node needs a management token and refuses to start without one: it goes into the environment file `/etc/coworkerd/env` (mode 0600): `COWORKERD_MANAGEMENT_TOKEN=...` (16 to 4096 visible characters, no spaces; the same for every node and the control plane); do not put it on the command line. Only a development node may start without one, with `"management": {"allowWithoutToken": true}` in its configuration: its management endpoints are then open to whoever reaches it (section 8).
`nodeId` is this node's name in the cluster and the name of its prefixes `members/<nodeId>/` and `nodes/<nodeId>/`: do not change it once set (a changed one is a new node, which needs its identity first).
`advertisedAddress` is what the other nodes dial; without it, the host's name and the peer port.

A node id must run in one place at a time. Before moving it to another machine, confirm that the old machine's node processes have stopped; an expired or missing heartbeat alone does not establish this.

**The control plane** `coworkerd-apiserver --config /etc/coworkerd/control.json` reads the same kind of configuration file; it uses `storage` (the **deploy** identity), `secrets.keyFile`, like the nodes `management.token`, `usage.retentionHours`, `membership.ttlSeconds` and `membership.livenessGraceMs`
(which members are live) and `desiredState.startupTimeoutMs`, and the `control` section: `control.listenAddress` (default `0.0.0.0:8940`), `control.adminCredential` (the admin credential, 16-4096 visible characters; better put into the environment file as
`COWORKERD_ADMIN_CREDENTIAL`), `control.pathRouting` (default `true`: tenants may route `/<tenant>/...` under the cluster's default host; with `false` only the hostnames registered to them),
`control.maxUploadBytes`, `control.serverTimeoutMs` (default 2000: how long it waits for each node's state or logs), `control.pollIntervalMs` (default 5000: the interval of its bucket checks and of tenant maintenance, below),
`control.cleanupGraceMs` (default 3600000, at most 604800000: see tenant maintenance below)
and `control.temporaryDirectory` (default `$TMPDIR`, else `/tmp`: where an upload is unpacked; it must exist). It also needs `COWORKERD_MANAGEMENT_TOKEN` (to call the nodes' trial load and read their state and logs). It refuses to start without the admin credential or the secrets key. The admin credential is the platform's own;
tenant credentials are created with it through `/v1` (`cowctl credential create --tenant T`), and the store keeps only their hashes.

**Concurrent publication** requires atomic create-if-absent (`conditionalPutAtomic: true`).
Two requests to one API server can compete for the same global position even when
they edit different tenants. If the store lacks this guarantee, externally serialize
all desired-state writes across requests, background maintenance and deployment
tools. Running a single API server alone does not serialize those writes.

**Tenant maintenance in 0.7** visits a tenant after a request for it, one step every
`control.pollIntervalMs` (default 5000), and again after `control.cleanupGraceMs`. In between
it asks the store nothing, unless a deletion is unfinished. A maintenance step gets
`control.serverTimeoutMs` (default 2000). The store clock determines when unreferenced
content is older than `control.cleanupGraceMs` (default 3600000) and can be reported.

Each control plane keeps up to 256 tenant ids from authorized requests to
`/v1/tenants/{id}` and its subpaths. A deployment service managing more than 256 distinct
tenants can fill the rotation. A new id replaces the earliest entry. The next request for
an evicted id can add it again. Restart clears the rotation. No startup scan fills it.

Each interval allows one step for one id. A visit can take several intervals.
A visit reads the tenant manifest and can resume interrupted deletion. It can prune old
revisions, keeping at least the latest two ([`tenant-availability`](https://github.com/coworkerd/coworkerd/blob/v0.7.2/tests/cluster/faults/tenant-availability.case.mjs)).
Reporting unreferenced content does not delete code. The timer works one tenant at a time.

**A new cluster's bucket** needs the cluster's marker before the first node or control plane starts; they refuse to start on a bucket without it, so that one connected to the wrong bucket does not serve as if nothing were deployed.
Set the bucket up as [Fresh setup for 0.7](#fresh-setup-for-07), right below, describes: `coworkerd-apiserver tool init` writes the marker `cluster/bucket`.
A 0.7 node or control plane refuses a bucket holding a 0.6 marker (`cluster/format/1` or `cluster/format/do-root-1`), so a 0.6 bucket cannot be reused.
From then on, tenants, credentials and deployments go through the control plane (`cowctl`).

### Fresh setup for 0.7

**Reserve a new bucket before running this command.** Choose the endpoint and bucket explicitly.
Drain outstanding writes and make sure nothing else points at that bucket. Only
`coworkerd-apiserver tool init` can initialize it. The operator keeps the bucket exclusive to this invocation.
There is no bucket lock. Keep nodes, the control plane and all other tools stopped until
`init` reports a definite result and all setup requests have settled. Start services only on success.

Set `COWORKERD_STORAGE_ENDPOINT` and `COWORKERD_STORAGE_BUCKET` to the reserved target.
Supply the deploy identity through `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY`.
Choose an unused `SETUP_FILE` path in a private, persistent directory outside the bucket.
Let the tool create the file. Discard any provisional bucket, its setup file and
its node directories together. Never reuse them with bucket format 2.

```bash
coworkerd-apiserver tool init --storage-endpoint "$COWORKERD_STORAGE_ENDPOINT" \
  --storage-bucket "$COWORKERD_STORAGE_BUCKET" --setup-file "$SETUP_FILE"
```

The tool saves the proposed bucket format (`2`) and random cluster id. It syncs the file and its directory
before dispatch. It checks that both `do/` and `cluster/` are empty before creating
`cluster/bucket`. The lock on the setup file protects only that file.
This single marker covers tenant state and object data. Within the same reservation, `init` ensures
that the system tenant `default` is active. It finishes a bare registration and leaves an active
revision untouched. Compose uses a file in its persistent init directory and starts nodes and the
control plane only after successful initialization. A later start with the same file and an active
`default` only verifies the existing state.

**If setup stops or loses its reply**, keep the bucket reserved. Run the same command with the
same file against the same bucket. Never copy an id from the bucket into the proposal.

| Saved state | What a retry can do |
| --- | --- |
| The original file still has its complete `pending` line | Try first use again with the original id. |
| Only the proposal line remains, even if the process stopped just before sending | Check the marker against the saved format and id. Never send another marker PUT. A match permits the remaining compatibility and system tenant checks. |
| Dispatch is uncertain and the marker is missing, unreadable or different | Keep the reservation. A missing marker cannot rule out a late write. |

If the first invocation omitted `--setup-file`, save only the single proposal line printed to
standard error before dispatch, verbatim including its final newline. Use a private regular
file with a single link. Run the same `tool init` against the same reserved target with
`--setup-file FILE` pointing to that copy. The line alone counts as dispatched. Never append
anything, recreate a lost file from the bucket or replace an invalid file with an empty one.

If the outcome remains unknown, **finish the same setup or discard the bucket and the file
together**. Never reuse the file with a different bucket.

Nodes, the control plane and other tool commands require an existing compatible marker.
Stop and verify the endpoint, bucket and node directory if either 0.6 marker is present, the
cluster id changes or a required feature is unknown. A provisional marker, an absent
marker or a different format also blocks startup. `coworkerd check storage` can probe
before setup when both `cluster/` and `do/` are empty. On an initialized bucket it
checks the marker and feature registry before writing probe objects and again before
reporting success.

#### Upgrading an existing bucket

The shared sequence changes the meaning of a deployment receipt. A rolling upgrade
with old writers can silently miss invalidations. Stop deployments and tools,
stop control planes and nodes, and let outstanding writes settle. Upgrade
every node, API server and deployment tool together. Exclude `cluster/changes/`
from bucket lifecycle deletion. Leave the old per-writer entries alone. A
fresh global sequence uses the reserved writer `0000000000000000`. Stored
tenants, code and packages need no conversion. The first start discards
incompatible manifest checkpoints and loads tenants on demand.

Before restarting, configure `egress.clusterAddresses` on every node with
all control-plane endpoints. Compose includes `apiserver:8940` by default.
The control plane no longer registers itself in the bucket. Check network
policies and test isolation from a tenant with private-network access.

Buckets from 0.7.17 need no feature flag or repeat initialization. If testing
a development build that installed `cluster/features/change-recovery`,
do not mix it with this build or remove the marker on a running bucket.
Use a clean test bucket or restore a pre-test backup. Rollback also requires
a coordinated stop. Before rollback, a subsequent forward switch or a change of
retention, stop each node and locate its **effective cache directory**. The default
is `<stackDirectory>/cache`. Use the configured path from `storage.cacheDirectory`
or `desiredState.cache.directory` if nonempty. These are alternative forms.
The node rejects `desiredState.cache` together with either `storage.cacheDirectory`
or `storage.cacheMaxBytes`. Remove only `manifests.sqlite` and any matching
`manifests.sqlite-wal`, `manifests.sqlite-shm` and `manifests.sqlite-journal`
files there. Preserve node identity, durable data and hash caches.
See the [change protocol](../bucket-format.md#71-the-change-list).

Move a node's directory with its id only after stopping that node. Never clone or roll back
the directory or reuse a retired id. See the [marker and node identity rules](../bucket-format.md#11-the-marker-the-cluster-id-features).

### Starting the service

**The systemd unit** `/etc/systemd/system/coworkerd.service`:

```ini
[Unit]
Description=Coworkerd node
After=network-online.target
Wants=network-online.target

[Service]
User=coworkerd
Group=coworkerd
EnvironmentFile=/etc/coworkerd/env
ExecStart=/opt/coworkerd/bin/coworkerd --config /etc/coworkerd/config.json
# SIGTERM starts the drain (at most 30 seconds by default); the node exits once drained
KillSignal=SIGTERM
KillMode=mixed
TimeoutStopSec=45
Restart=on-failure
StateDirectory=coworkerd
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

```bash
systemctl daemon-reload && systemctl enable --now coworkerd
curl http://127.0.0.1:8930/__coworkerd/ready        # ready
```

**A unit for the control plane** `/etc/systemd/system/coworkerd-apiserver.service`, on a machine of its own or beside a node.
Its environment file has `COWORKERD_MANAGEMENT_TOKEN` and `COWORKERD_ADMIN_CREDENTIAL` (mode 0600). A node's unit sets
`KillSignal`, `KillMode` and `TimeoutStopSec`, because a node has child processes and needs up to 30 seconds to drain. The
control plane has neither, so systemd's defaults are right for it:

```ini
[Unit]
Description=Coworkerd control plane
After=network-online.target
Wants=network-online.target

[Service]
User=coworkerd
Group=coworkerd
EnvironmentFile=/etc/coworkerd/control-env
ExecStart=/opt/coworkerd/bin/coworkerd-apiserver --config /etc/coworkerd/control.json
Restart=on-failure
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

```bash
systemctl daemon-reload && systemctl enable --now coworkerd-apiserver
curl http://127.0.0.1:8940/__coworkerd/ready        # {"ready":true}
```

At startup the node prints one line with the effective configuration (`[server] {"event":"configuration",...}`; credentials and tokens show only whether they are set); without a token it does not start, unless `management.allowWithoutToken` is `true`, and then it prints a warning (`[server] {"event":"management",...}`).
`coworkerd check --config /etc/coworkerd/config.json` checks the configuration, management token,
egress, peer key, secrets key and sandbox prerequisites without starting the node. It prints one
`[check]` line per check and exits with status 1 if any check fails. With `sandbox.mode` set to
`auto`, read the `[sandbox]` line to see whether the sandbox would be active.

Run this check only after setup has settled. With the node's storage identity it checks
`cluster/bucket`, both legacy markers and the feature registry. It compares any existing
`cluster-id` in the data directory without creating or replacing it. It checks read access to
the system tenant's modules, lists `members/` and compares the store's `Date` with the local
clock. It also conditionally creates a temporary key under `members/<nodeId>/probe/` and
removes it after confirming creation. A lost reply or a change of cluster can leave a probe
behind. The check never registers the node or writes a heartbeat.

## 5. Configuration reference

The configuration file is a JSON object (unknown fields are refused). The table lists the common entries; `coworkerd --config FILE` reads it (the control plane `coworkerd-apiserver --config FILE` reads the same kind of file).

| Field | Default | Description |
| --- | --- | --- |
| `nodeId` | required | This node's name in the cluster (letters, digits, `-_.`, at most 255 characters, not `.` or `..`); also the segment of its objects `members/<nodeId>/` and `nodes/<nodeId>/`, which no other node's identity writes |
| `storage.endpoint` | required | The object storage's S3 endpoint (`http://`); desired state, code and uploaded durable history are there |
| `storage.bucket` / `storage.region` | `coworkerd` / `us-east-1` | The bucket and the region |
| `storage.credentialsFile` | none: the environment variables `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | The node's own identity `{"accessKey","secretKey"}` (the control plane: the deploy identity) |
| `storage.connectTimeoutMs` / `storage.readTimeoutMs` / `storage.createTimeoutMs` | `2000` / `5000` / `30000` | Phase timeouts for connecting, awaiting or transferring a reply, and awaiting a create-if-absent reply |
| `storage.operationTimeoutMs` | `0` | Recovery budget starting at the first eligible HTTP failure. An explicit value must cover `connectTimeoutMs` plus the larger reply timeout and be at most 900000 ms. `0` uses the greater of 30 seconds and twice the connection-plus-reply budget plus `max503Retries × retryMaxBackoffMs`. Defaults are 30 s for ordinary requests and 65.2 s for conditional creates |
| `storage.max503Retries` | `3` | Maximum retries after an eligible HTTP failure per request, from 0 to 10. `0` disables those replays |
| `storage.retryInitialBackoffMs` / `storage.retryMaxBackoffMs` | `100` / `400` | The upper end of the initial randomized delay and its cap, both positive and at most 60000 ms. The upper end doubles at each retry up to the cap, and the lower end is half that value |
| `storage.timeoutMs` | `30000` | How long a prefetch waits for one object |
| `secrets.keyFile` | required | The cluster's secrets key `{"key":"<64 lowercase hexadecimal characters>"}` (that field only), readable by its owner only; the same file on the control plane and every node. The environment variable `COWORKERD_SECRETS_KEY_FILE` overrides it |
| `storage.cacheDirectory` / `storage.cacheMaxBytes` | `<stack directory>/cache` / 5 GiB | Definitions, package directories, code and static files share this disk budget across all tenants. The node reuses verified files after a restart and evicts the least recently used files first |
| `desiredState.tenantCacheMaxBytes` | `134217728` (128 MiB) | Node RAM budget for resident tenant views, including `default` and pinned tenants. Minimum 4096 bytes. Allow enough room for `default` to load at startup |
| `desiredState.manifestCacheMaxBytes` | `536870912` (512 MiB) | Separate disk budget for `manifests.sqlite` in the [effective cache directory](#upgrading-an-existing-bucket). Allow temporary space for its SQLite journal. Minimum 1 MiB, or `0` to disable |
| `desiredState.packageCacheMaxBytes` | `33554432` (32 MiB) | Independent RAM budget for hot decoded package directories. Set to `0` to bypass this memory cache |
| `stackDirectory` | `/var/lib/coworkerd` | The stack directory: `logs/`, `run/` (the Unix sockets shared with workerd, mode 0700; a stack directory whose path is too long for those sockets stops the start), `cache/`, and on Linux with the sandbox not `off` `sandbox/` (0700) |
| `listenAddress` | `0.0.0.0:8930` | The ingress (also the management endpoints) |
| `peerListenAddress` | `0.0.0.0:8934` | The peer listener (calls from other nodes, trial loads during deployment) |
| `advertisedAddress` | `<hostname>:<peer port>` | The address other nodes use to reach this node; they must be able to connect to it |
| `management.token` | required | The management token (see section 8); the environment variable `COWORKERD_MANAGEMENT_TOKEN` takes precedence. A node without one refuses to start |
| `management.allowWithoutToken` | `false` | `true` lets a development node start without a token: its management endpoints are then open to whoever reaches its ingress or peer port, and it warns at startup |
| `processPool.count` | `1` | The number of ordinary workerd processes |
| `processPool.inFlightLimit` | obsolete | Accepted for compatibility with existing files. Durable calls use memory and descriptor budgets. See [waiting-call admission](#waiting-call-admission). |
| `processPool.ordinaryServer` | `threaded` | The execution backend for ordinary and quarantine processes. Use `threaded` when specifying this field |
| `processPool.threadedExecutable` | `coworkerd-threaded` beside `coworkerd` | Executable for ordinary, quarantine and durable processes. Build it with `//src/workerd/threaded:coworkerd-threaded` in the matching workerd fork |
| `processPool.threadedMemoryBytes` | `0` | Automatic sharing of the service memory limit. A positive value sets an explicit local process ceiling in bytes. |
| `processPool.memoryPressure.stopExpansionPercent` | `80` | Stop creating ordinary instances and reclaim idle ones. |
| `processPool.memoryPressure.stopOrdinaryPercent` | `90` | Stop new local ordinary work, including new ordinary WebSocket upgrades. |
| `processPool.memoryPressure.stopObjectsPercent` | `95` | Stop new object work and new forwarding. |
| `processPool.threadedResidentLimit` | `1840` | Maximum resident Worker versions in a native process, from `1` to `1840` for this shared pointer-space build. Memory and address budgets can refuse earlier. Idle versions are evicted before a new version is admitted |
| `processPool.ordinaryCopyLingerMs` | `1000` | How long a quiet stateless copy keeps its execution thread after its last task drains. `0` releases the thread when work drains. The warm isolate stays eligible for reuse under the existing idle and memory rules. `COWORKERD_ORDINARY_COPY_LINGER_MS` overrides this setting |
| `quarantineProcesses` | `2` | The number of quarantine processes. A **tenant** identified as the culprit (all its Workers) is kept here for an observation period, assigned to one of them by the tenant's hash, so that a tenant crashing a quarantine process does not affect the tenants in another shard; deployment **trial loads** run here too (in the target tenant's shard), so that a new version crashing a process does not take the in-flight requests of the ordinary processes with it. `0`: no quarantine processes; suspects and trial loads both fall back to the ordinary processes (not recommended) |
| `suspectBaseMs` / `suspectMaxMs` | `600000` / `3600000` | Initial and maximum suspicion periods. Another offense while suspected or in local probation doubles the previous duration, capped by the maximum |
| `suspectProbation` | `true` | After the deadline, keep stateless calls in quarantine until one invocation dispatched there after expiry fully completes without killing or crashing the process. Each node releases independently; probation is local and lost on restart. `false` restores release at expiry; no effect with `quarantineProcesses: 0`. See [process isolation](https://github.com/coworkerd/coworkerd/blob/main/docs/process-isolation.md), section 7 |
| `cpuLimitMs` | `30000` | Default CPU milliseconds per Worker request, Durable Object event or database event, with Worker and tenant limits taking precedence for the invocation and `COWORKERD_CPU_LIMIT_MS` overriding the file, while values above 30,000 ms raise only the stateless Worker default up to 300,000 ms |
| `memoryLimitMiB` | `128` | Memory MiB per isolate by default. Worker or tenant limits take precedence |
| `hostCheck.intervalMs` | `60000` | Independent first-touch check at startup and once per interval; `0` disables it, otherwise `1000` to `86400000` ms. The node skips the round under memory pressure. No measurement process or sample mapping remains between rounds |
| `hostCheck.sampleMiB` | `16` | Fresh anonymous memory touched per round, `1` to `4096` MiB; larger samples increase both detection probability and cost. A failed helper is reported in `state.host` and retried at the next interval; service continues |
| `idleEvictMs` | `300000` | How long a Worker may stay idle before it is evicted |
| `drainTimeoutMs` | `30000` | How long to wait for in-flight calls when exiting; `0` turns the drain off (a drain closes the node's WebSocket connections with `1001` at its start) |
| `ingress.tcpKeepalive.idleSeconds`, `intervalSeconds`, `probes` | `30`, `10`, `3` | TCP keepalive for accepted ingress connections. With the defaults, an unresponsive TCP endpoint is detected in about 60 seconds even while the response is silent. A socket error or a client FIN after the Worker reads the body starts the drain promptly. If an unread body hides the FIN, a reset or keepalive detects the disconnect. |
| `ingress.webSocketsPerNode` | `0` (use resource limits) | A positive value caps pending upgrades and open connections across all tenants on this ingress node. See [inbound WebSocket capacity](#inbound-websocket-capacity) |
| `durableObjects.socketFrameBytesPerNode` | `134217728` (128 MiB) | Budget shared by all tenants for text and binary payloads in transit to threaded homes on this node. Each message reserves twice its payload size. `0` refuses all nonempty data messages that need home delivery. See [Durable Object WebSockets](durable-objects.md#4-websockets-and-hibernation) |
| `sandbox.mode` | `auto` | The least-privilege environment of workerd ("Sandbox" in section 4): `auto` turns it on when the prerequisites are met, otherwise runs without it and warns; `launcher` refuses to start without them; `off` turns it off |
| `sandbox.launcherPath` | `coworkerd-launcher` in the directory of `coworkerd` | The launcher. The node checks and fixes it at startup: replacing the file while running has no effect on the selected launcher, and the state endpoint's `processes.sandbox.pendingRestart` says the new one is used only after a restart |
| `sandbox.protectionKeys` | `auto` | The V8 sandbox's fence ("The V8 sandbox and memory protection keys" in section 4): `auto` and `off` run with guard regions in this release, `required` refuses to start without memory protection keys. The environment variable `COWORKERD_SANDBOX_PROTECTION_KEYS` overrides it |
| `sandbox.syscalls.mode` | `observe` | The system call allowlist ("System call allowlist" in section 4): `off` installs nothing; `observe` reports calls outside the allowlist and executes them as usual; `enforce` kills the process on a call outside the allowlist (exit category `syscall-denied`). The environment variable `COWORKERD_SANDBOX_SYSCALLS` overrides it |
| `sandbox.syscalls.allowlistPath` | `coworkerd-syscalls-startup.txt` in the directory of `coworkerd` | The allowlist file (shipped in the release package, generated by the build for this workerd). The environment variable `COWORKERD_SANDBOX_ALLOWLIST` overrides it |
| `loadCheck` | `true` | Check that a Worker loads before its first dispatch, and refuse explicitly when it does not (`LOAD_FAILED`) |
| `logs.tenantBufferBytes` / `logs.linesPerSecond` | `1048576` / `100` | How much log each tenant keeps on this node and how many lines per second are recorded; `logBufferBytes` and `logLinesPerSecond` of the tenant's quota take precedence |
| `logs.totalBufferBytes` | `67108864` | Node-wide disk budget for attributed Worker history in `logs/workerd.log.history/`. The drainer keeps the index and one staged record in memory. The existing `COWORKERD_WORKER_LOG_TOTAL_BYTES` override now sets this disk budget. Ordinary traffic reaches this bound when many tenants fill their combined allocation. See [log retention and recovery](../process-isolation.md#10-logs) for accounting, scratch space and full-disk behavior. |
| `logs.maxLineBytes` | `4096` | Maximum bytes of a message's escaped JSON text, cut at a character boundary |
| `usage.flushIntervalMs` | `60000` | Delay between writes of changed hours to storage. An hour in which a tenant's loaded Workers only used memory is written when it is over. Failed reads or writes can extend the interval and increase the counts at risk on a crash. |
| `usage.retentionHours` | `744` | In 0.7, `0` and values above `744` mean 744 hours. Export within 31 days or sooner for a shorter period. See [usage retention and export](#usage-retention-and-export-in-07). |
| `usage.sampleIntervalMs` | `1000` | Sampling interval for resident isolate time. |
| `egress.mode` | `on` | Outgoing requests of tenant code (section 11): `on` goes through this node's egress service; `off` refuses every outgoing request at the policy point (`EGRESS_DENIED: egress-off`). The environment variable `COWORKERD_EGRESS_MODE` overrides it |
| `egress.defaultPolicy` / `egress.publicPorts` | `public` / `[80, 443]` | Direct egress without a private-network grant: `public` permits public addresses on these ports; `deny` permits none. The environment variable `COWORKERD_EGRESS_DEFAULT_POLICY` overrides the policy. An attached outbound Worker's physical fetch uses its own tenant's grant |
| `egress.clusterAddresses` | none | Cluster addresses the node cannot see itself (load balancers, the nodes' other networks): an address, a network such as `10.1.0.0/16`, `HOST[:PORT]`, or `[ADDRESS]:PORT` for IPv6. An entry that is none of these stops the start, and the error says what to write instead; like object storage, the members and the control planes registered in object storage, tenants may not reach them. The environment variable `COWORKERD_EGRESS_CLUSTER_ADDRESSES` adds to the list |
| `egress.timeoutMs` / `concurrency` / `requestsPerSecond` | `30000` / `0` / `0` | The timeout of each outgoing request, and the per-tenant limits on outgoing concurrency and request starts per second on each node. Each limit is off at `0` |
| `egress.dnsCacheMs` / `caFile` / `systemTrustStore` | `10000` / none / `true` | How long a resolution result may be reused at most (`0`: resolve every time); extra PEM certificates trusted for HTTPS destinations and for TLS over raw TCP; whether the system's root certificates are trusted |
| `egress.tcpPublicPorts` / `egress.tcpPrivatePorts` | none / none | The ports open to raw TCP connections of tenant code ("Outbound TCP" in section 11), on public addresses and on private ones. Each entry is a string, a port or a range: `["5432", "9000-9100"]`. The environment variables `COWORKERD_EGRESS_TCP_PUBLIC_PORTS` and `COWORKERD_EGRESS_TCP_PRIVATE_PORTS` replace the lists |
| `egress.tcpIdleMs` | `900000` | A raw TCP connection without traffic for this long is ended |
| `egress.tcpConcurrency` / `egress.tcpConnectsPerSecond` | `256` / `100` | Open raw TCP connections, and new ones per second, for each tenant on each node. `0` turns the limit off |
| `peerAuth.keyFile` / `peerAuth.windowMs` | none / `30000` | The cluster key file (section 12): when set, peer connections are signed and only signed ones accepted; the time window. The environment variable `COWORKERD_PEER_KEY_FILE` overrides it |
| `membership.ttlSeconds` / `membership.heartbeatIntervalMs` / `membership.listIntervalMs` / `membership.livenessGraceMs` | `15` / `5000` / `5000` / `10000` | Membership on the object store: a heartbeat every interval (less than half the TTL), a listing of the members every interval, and a member whose heartbeat is older than the TTL plus the grace is dropped; the grace must be more than the heartbeat interval plus 2,150 ms (a node refuses to start otherwise and names the values); a node that wrote none for the TTL considers its epoch expired and confirms no Durable Object write of it from then on (cluster-state section 3); after this node could not list the store for longer than the TTL, the members whose heartbeat objects still exist are kept for the TTL plus the grace from its first listing again. **Every node must use the same TTL, interval and grace**: nothing checks this across nodes |
| `membership.clockSkewToleranceMs` / `membership.createSettleMs` | `2000` / `1000` | How far this machine's clock may be from the store's `Date` (more refuses the start, and is only warned of while running); how long a new epoch's registration settles before it is read back |
| `membership.backend` / `desiredState.backend` | `objectStore` with the `storage` block | Where the members and the desired state are kept: a node started with `--config` requires `objectStore` for both, and `file` is only the command line's test form (a 0.3 `etcd` backend is refused, section 9) |
| `desiredState.pollIntervalMs` | `5000` | Milliseconds between change checks (50 to 3600000), independent of member listings. A present entry immediately leads to the next GET. If idle 404 responses consistently lack a `Date`, the checkpoint expires after half the retention period and the node lists the tail again. |
| `desiredState.changeRetentionHours` | `24` | Minimum notice retention (1 to 168 hours). Use the same value on every node and control plane. Keep the poll interval below half this duration. A local checkpoint expires at half the retention period. |
| `desiredState.startupTimeoutMs` | `15000` | The node loads the `default` tenant before it becomes ready. Each completed metadata or code object read during this load renews the timeout. The node logs both counts about every five seconds. Individual storage requests can time out sooner. |
| `control.pathRouting` | `true` | Controls submission of ordinary tenants' default-host routes. Turning it off leaves stored routes in service. See [tenant routes](#tenant-state-and-routes-in-07). |
| `placement.subcalls` | `local` | Stateless Service Binding fetch / method placement: `local` tries the caller's node first and falls back to the normal warm/home policy on refusal. Select `home` to use that policy directly for memory-first deployments or large caller fan-out. Object calls follow their shard owner |
| `initialPlacementHops` | `3` | Maximum number of distinct nodes a dynamically placed stateless call can try. A larger value can help in a large cluster where overload is usually confined to a few nodes and extra attempts fit the latency budget. |
| `placement.*`, `membership.*`, `desiredState.*` | see the schema | Detailed parameters of placement, membership and the desired state; `storage` is the shorthand of `desiredState.objectStore` (they cannot both be given) and puts the desired state and the membership on the object store, which a node requires. Entries in `placements` use `nodeId`, and Workers their full name `tenant/Worker` |
| `control.*` | see "The control plane" in section 4 | Used only by `coworkerd-apiserver` (`listenAddress`, `adminCredential`, `pathRouting`, `maxUploadBytes`, `serverTimeoutMs`, `pollIntervalMs`, `temporaryDirectory`), but every daemon validates the section: a malformed `control` section stops a node too |

With dynamic ingress placement, a candidate can decline a new stateless root at 95% of available
node CPU over about three seconds. Linux cgroup v2 usage covers the node's own cgroup and its
descendants. If the first pass finds no candidate, ingress may revisit explicit CPU refusals once,
rotating equally healthy candidates without sorting by in-flight counts. Each process checks
descriptors and readiness. The execution owner knows whether an actual expansion is required.
See [cluster placement](../cluster-state.md#7-placement).

Remove the retired `memoryWatermarkEnabled`, `placement.loadBandForTest` and
`COWORKERD_MEMORY_WATERMARK_ENABLED` settings. `memoryBudgetBytes` remains the fallback node
budget. The host diagnostic skips a round when the node is under memory pressure.

Remove `placement.rootLimit`, `placement.nestedLimit`, `placement.tenantRootLimit`, `placement.tenantNestedLimit`, `placement.tenantBorrowBelowPercent`, `processPool.tenantInFlightLimit`, `processPool.tenantAdmissionWaitMs` and `processPool.threadedThreadIdleMs` from existing configurations. Remove `COWORKERD_TENANT_IN_FLIGHT_LIMIT`, `COWORKERD_THREADED_TENANT_IN_FLIGHT_LIMIT` and `COWORKERD_THREADED_THREAD_IDLE_MS` from service environments. Startup names any retired setting it finds. Set `processPool.ordinaryCopyLingerMs` to control how long a quiet execution owner stays attached. Ordinary and quarantine admission uses measured memory and descriptors.

Remove the entire `rotation` block, even if empty, and every `COWORKERD_ROTATION_*` entry from
service environments. Startup rejects these settings. Use the top-level `drainTimeoutMs` or
`COWORKERD_DRAIN_TIMEOUT_MS` to set the node drain deadline. See [slot recovery](../process-isolation.md#9-slot-recovery).

All fields are in `ServerConfig` of the source `common/schema/coworkerd.capnp`. Fields with `ForTest` are for tests only; do not set them in production. A configuration that names `etcdEndpoint` or `etcdCredentialsFile`, or `etcd` as a backend, is refused with a sentence that says 0.4 has no etcd (section 9).

**Per-Worker limits**: the CPU and memory limits are also properties of the Worker (`limits` of `PATCH /v1/tenants/{t}/workers/{w}`, at most the tenant's
`maxWorkerCpuMs` and `maxWorkerMemoryMiB`; when absent, the tenant's default limits, and when those are absent, the node's `cpuLimitMs` and `memoryLimitMiB`), recorded in the tenant's manifest with the active version.
**Nodes apply them per Worker**: each isolate in the same workerd process uses its own Worker's limits (the state endpoint's `workerLimits` shows the value in effect as `applied`, for each Worker whose own or tenant's limits apply, at most 256 per tenant); a Worker for which neither it nor its tenant names a limit uses the node's configuration. The kernel starts with a fixed WebAssembly ceiling
of 1,024 MiB with sandbox guard regions and 4,096 MiB otherwise. Per-Worker memory limits still
apply to the committed pages. A higher limit on a JavaScript Worker leaves existing Wasm Workers
and their execution processes running.

To set limits on the first deployment, use Wrangler `limits.cpu_ms` for CPU and
`cowctl deploy --memory-mib 256` for memory. They must fit the tenant's ceilings. The upload API accepts
`workers[].limits: {"cpuMs":2000,"memoryMiB":256}` with `?activate=true`; a staged version can be activated with
`POST .../versions/{v}:activate` and `{"limits":{"cpuMs":2000,"memoryMiB":256}}`.
The supplied object replaces both fields: an omitted field or `null` inherits the tenant default, then the node's.
Without a limits object, a deploy or rollback keeps the Worker's current limits. An upload without activation refuses
limits; they are not saved for later. Every trial load uses the limits its successful activation would leave in effect,
and only a successful trial permits the pointer and limits to be written together. A failed trial preserves both.
The control-plane trial still has a 5-second wall-time bound, regardless of `cpuMs`; raising the CPU budget does not extend it.

If stateless calls to the same Worker share a promise, a CPU limit that interrupts one call's microtask checkpoint can discard another call's continuation queued there. The other call keeps its own context and CPU meter and can reach its own deadline if nothing wakes it.

**Environment variable overrides** (take precedence over the configuration file): `COWORKERD_MANAGEMENT_TOKEN`, `COWORKERD_ADMIN_CREDENTIAL` (control plane), `COWORKERD_SECRETS_KEY_FILE`, `COWORKERD_PEER_KEY_FILE`, `COWORKERD_DRAIN_TIMEOUT_MS`, `COWORKERD_LOAD_CHECK` (`0`/`1`),
`COWORKERD_CPU_LIMIT_MS`, `COWORKERD_MEMORY_LIMIT_MIB`, `COWORKERD_QUARANTINE_PROCESSES`, `COWORKERD_IDLE_EVICT_MS`,
`COWORKERD_SANDBOX_MODE`, `COWORKERD_SANDBOX_SYSCALLS`, `COWORKERD_SANDBOX_ALLOWLIST`, `COWORKERD_SANDBOX_SYSCALLS_STEADY`, `COWORKERD_SANDBOX_STEADY_ALLOWLIST`, `COWORKERD_EGRESS_MODE`, `COWORKERD_EGRESS_DEFAULT_POLICY`,
`COWORKERD_EGRESS_TCP_PUBLIC_PORTS`, `COWORKERD_EGRESS_TCP_PRIVATE_PORTS`, `COWORKERD_EGRESS_CLUSTER_ADDRESSES` (this one adds to the file's list),
and for the Workers' logs `COWORKERD_TENANT_LOG_BUFFER_BYTES`, `COWORKERD_WORKER_LOG_TOTAL_BYTES`, `COWORKERD_WORKER_LOG_LINES_PER_SECOND`, `COWORKERD_WORKER_LOG_MAX_LINE_BYTES`, `COWORKERD_WORKERD_LOG_MAX_BYTES`, `COWORKERD_WORKERD_LOG_FILES`.
Some settings have no field in the file and are set only this way: `COWORKERD_LEASE_TTL_MS` for preparation, WebSocket message leases and bounded actor-originated trees (default `30000`) and the legacy overrides described under [invocation budgets](#invocation-budgets);
the limits on a package's assets, `COWORKERD_ASSET_MAX_COUNT` (`20000`), `COWORKERD_ASSET_MAX_FILE_BYTES` (25 MiB) and `COWORKERD_ASSET_MAX_TOTAL_BYTES` (100 MiB); and the log buffers `COWORKERD_LOG_BUFFER_BYTES` and `COWORKERD_WORKERD_LOG_BUFFER_BYTES` (4 MiB each).
Names ending in `_FOR_TEST` are for tests only.

**The image's entry point script** writes a configuration file from environment variables (to `config.json` in the stack directory `COWORKERD_STACK_DIR`, by default `/var/lib/coworkerd`) and then starts: `COWORKERD_NODE_ID` and
`COWORKERD_STORAGE_ENDPOINT` (these two are required), `COWORKERD_STORAGE_BUCKET`, `COWORKERD_STORAGE_REGION`,
`COWORKERD_STORAGE_CREDENTIALS_FILE` (by default `server.json`, the node's own identity, in the secrets directory), `COWORKERD_SECRETS_KEY_FILE` (by default `secrets-key.json` there; the node does not start without it),
`COWORKERD_PEER_KEY_FILE` (by default `cluster-key.json` there, used when present), `COWORKERD_PEER_ADDRESS`, `COWORKERD_LISTEN_ADDRESS`, `COWORKERD_PEER_LISTEN_ADDRESS`,
`COWORKERD_PROCESS_COUNT`, `COWORKERD_STACK_DIR`, and `COWORKERD_CONTROL_ADDRESS` (the control plane's address, written into `egress.clusterAddresses`, default `apiserver:8940`; `COWORKERD_EGRESS_CLUSTER_ADDRESSES` adds further ones);
with `COWORKERD_CONFIG=<file>` set, that file is used directly. Both ways give the same configuration. The secrets directory is `COWORKERD_SECRETS_DIR` (default `/var/lib/coworkerd-secrets`); either way the management token, `COWORKERD_MANAGEMENT_TOKEN` or else the secrets directory's `management-token`, reaches the node through its environment, so it takes precedence over a file's `management.token`.

### Usage retention and export in 0.7

Set `usage.retentionHours` to the number of hours to keep. The default and maximum are
**744 hours (31 days)** for both the older node totals and the per-tenant rows. Zero no longer
means unlimited retention. The 0.7 contract calls for the effective period in the startup log.
If a build lacks that diagnostic, use the table below to plan exports.

| Configured hours | Effective hours |
| --- | --- |
| 0 | 744 |
| 24 | 24 |
| 744 | 744 |
| 745 | 744 |

A node writes one absolute count per tenant and UTC hour at
`nodes/<node>/usage-rows/<tenant>/<hour>/<revision>`. For example, the third flush for
tenant `acme` in the hour starting at noon UTC on 1 May 2026 can create
`nodes/node-1/usage-rows/acme/2026-05-01T12/0000000003`. Only the highest revision
counts. Adding the revisions double-counts earlier requests. Use the usage API to sum
the latest counts across nodes.

Each node subtracts the effective period from the current time and rounds down to the UTC hour.
At 12:30 UTC on 1 June with 744 hours, the configured cutoff is 12:00 UTC on 1 May.
The cutoff hour and the current partial hour both count, for a span of up to 745 UTC hours.
An hour expires when its end is at or before the cutoff.

The later of that cutoff and the node's greatest confirmed
`nodes/<node id>/usage-retention/<first retained hour>` marker wins. Once confirmed, the marker
excludes older hours from history even if cleanup has yet to remove their objects. Keep the latest
marker even for offline and retired nodes. Restarting, rolling back the clock or raising retention
cannot reopen a sealed hour. After an increase, history starts at the existing bound and grows
from there. A late charge for an expired hour is logged and discarded.

For example, shorten retention to 24 hours, then restart with 48 hours the next day.
Each row follows a successful sweep on the same node. Times are UTC.

| Sweep time | Configured hours | First retained hour |
| --- | --- | --- |
| 2026-05-04 12:30 | 48 | 2026-05-02 12:00 |
| 2026-05-04 13:30 | 24 | 2026-05-03 13:00 |
| 2026-05-05 01:30 | 48 | 2026-05-03 13:00 |
| 2026-05-05 14:30 | 48 | 2026-05-03 14:00 |

**Export within 31 days** or within the shorter period you set. Allow time for retries. For example,
with the default period, export yesterday's completed UTC hours daily and revisit recent hours for
late writes. Keep the results outside the cluster. Use aligned Unix millisecond boundaries with an
exclusive `to`. This request selects 1 May 2026 UTC.

```http
GET /v1/tenants/acme/usage?from=1777593600000&to=1777680000000&by=hour
```

Use that tenant's credential or an administrator credential. Save the hour, tenant, exact counters
and flags. Never sum overlapping replies. Keep a complete observation if a later read at the
retention boundary supplies only a subtotal.
Check both `rows` and `total` against the [usage reply rules](../control-plane-api.md#07-usage-replies).

- `complete: false` with counters gives only the proven subtotal. With `unavailable: true` there
  are no proven counters. Recheck before expiry and preserve any gap in the export.
- An empty range can have `complete: true` with no counters. Only a numeric zero proves zero.
- If a store read fails, retry the whole range after recovery. The usage endpoint returns
  `503 STORAGE_UNAVAILABLE`. A tenant record can still be read with `usageLast24h: null` if
  only the usage lookup failed. For `422 USAGE_TENANT_REQUIRED` on the administrator's
  `GET /v1/usage`, request each live tenant separately.

**Export before deleting a tenant.** If 65,537 tenants use one node in an hour, the default
all-tenant limit can force the individual queries above. After deletion the tenant's own
usage endpoint can return 404 even while its hourly objects are still within retention.

The same counters and flags apply to `usageLast24h` on `GET /v1/tenants/{id}` for the same
24 hours and observations. Preserve the integer counts (`requests`, `logLines` and `egressBytes`)
exactly. The 0.7 contract requires the whole request to fail with no total if any required sum
exceeds 18,446,744,073,709,551,615. This applies to a sum across nodes or hours, including the
tenant detail request. A successful response with a null field cannot signal integer overflow.

### Forwarding loops

A node runs one forwarding loop per available logical CPU by default, up to 16 loops.
Each loop has its own thread. On Linux the node counts the CPUs in its affinity mask at
startup and applies the tightest visible cgroup v2 `cpu.max` quota on its cgroup or any parent
cgroup. It rounds a fractional CPU up and always runs at least one loop. With eight CPUs in the mask
and a quota of `150000 100000` it starts two loops. With 32 CPUs and no quota it starts 16.
On macOS the node uses the logical CPU count reported by the system, with the same limit of 16.
The loops share those CPUs with the Worker processes.
Changing `processPool.count` changes the number of ordinary Worker processes independently.

Leave `COWORKERD_FORWARDING_LOOPS_FOR_TEST` unset to use the default. If an old test setup sets it to
`0`, remove that setting before upgrading. A count of zero is a startup configuration error that
names the setting.

On Linux, a node reserves each ingress and peer TCP port in its network namespace until it exits.
Two nodes in the same network namespace must use different ports, even when their bind addresses differ.
This applies to IPv4 and IPv6, including wildcard addresses.

Linux distributes new TCP connections among the forwarding loops with `SO_REUSEPORT`. The same loop
handles every request on a keep-alive connection. If many long-lived connections gather on one loop,
the node leaves them there and continues to let the kernel distribute new connections. The loop yields
after each ingress accept so established connections can make progress. A proxy that sends all traffic
over one persistent connection uses only one ingress loop.

The accepting loop serves static assets for public HTTP, Service Bindings and `ASSETS`.
Public asset responses count as in-flight ingress up to the ingress drain deadline.

To inspect forwarding on a particular node, read `GET /__coworkerd/state` with the management token
([section 8](#8-management-endpoints-and-the-token)). On Linux, set `pid` to the value of `server.pid`
and run this in the node's PID namespace to count the running forwarding threads.

```sh
grep -hE '^cow-ingress-[0-9]+$' /proc/"$pid"/task/*/comm | wc -l
```

| Field | What to look for |
| --- | --- |
| `executions[].openAttempts[].nodeOwner` | When present, the node thread that opened the session to the Worker process. `1` is `cow-ingress-0`, `2` is `cow-ingress-1`, and so on. `0` is the control loop. The separate `owner` identifies the execution owner inside the process. |
| `peerInbound` | `pendingHandshakes` counts against `maxPendingHandshakes`. Pending handshakes and `activeSessions` together count against `maxTotalSessions` across all loops. A rising `refused` means a new handshake hit one of these limits. |
| `peerInbound.nativeGrants`, `peerInbound.legacyFallbacks` | The first counts incoming calls granted to a forwarding loop. The second counts preparations returned to the control loop for relay or execution. Both record decisions before a call completes. |
| `processes.invocationDescriptors` | `peerInbound` and `peerOutbound` count descriptors by direction. `peerFromReserve` is the part covered by `peerSessionReserve`. The rest reduces the common budget shown as `remaining`. |
| `forwardingPeerConnections` | Outgoing sessions from forwarding loops by peer node ID, including counts of connected and connecting loops, connection attempts, successful connections and disconnects. Control-loop outgoing sessions are reported separately in `peerConnections`. |
| `durableLog.peerSessions` | The durable log dials its own sessions. For a peer node ID, check `connected`, `connecting`, `connectAttempts`, `successfulConnections`, `disconnects` and `tailFailures` when investigating replication or recovery. |

### Waiting-call admission

Ordinary and quarantine processes start execution threads on demand for stateless Worker copies. Calls waiting for upstream I/O, streaming or WebSocket events keep their contexts and can share a copy with other calls. The last task starts the thread's linger interval. The evaluated isolate remains available for a new owner according to its idle and memory rules.

The node and native processes check socket descriptors independently. Active ordinary copies
have their own OS threads. Stack and event-loop pages count as they become resident.
CPU headroom and per-invocation limits still apply. See the [execution model](../execution-model.md).

#### Node memory pressure

Set the three percentages together in the node configuration and restart the node.
They accept fractions, must be strictly increasing and must fall between 0 and 100,
exclusive. Omitted fields keep their defaults. There is no fixed byte cap on the margin.

```json
{
  "processPool": {
    "memoryPressure": {
      "stopExpansionPercent": 80,
      "stopOrdinaryPercent": 90,
      "stopObjectsPercent": 95
    }
  }
}
```

At the first threshold, an ordinary request can still use an existing instance.
A new object can start where it belongs. At the second, dynamic placement can
choose another eligible execution node for ordinary work before dispatch.
Bindings to object owners still work, subject to their other limits. A new
ordinary handler must itself gain admission before it can call an object.
At the third, the node declines new object calls and forwarding. An admitted
handler can finish its response, and existing connections keep their own
lifetimes. Growth remains subject to available memory.

A pre-execution capacity refusal is retryable. If a running handler issues a
new object call that the node refuses to forward, only that unsent subcall is
eligible for retry. An interrupted call may already have produced effects, so
do not replay it automatically.

The node samples about every 500 ms. Pressure rises on one reading and falls
after two lower readings. With a finite cgroup v2 limit, the node reads
`memory.current` and `memory.stat` alongside the tightest visible `memory.max`.
It discounts clean disk cache on both the active and inactive file lists.
Shared memory, dirty pages, writes in progress and kernel memory still count.
The same adjusted value sets the pressure level and the room for growth in
running calls. This is an estimate. The kernel enforces the full limit,
including cached pages, and reclaim can take time. Other members of the group
count too. Use a dedicated service cgroup.

Without a finite cgroup limit, the node uses `memoryBudgetBytes` or physical
memory and estimates usage from daemon and child RSS. Shared mappings can
count more than once in this fallback. If a process reading is unavailable,
the node keeps that generation's last RSS and counts newer allocations
separately until a fresh reading.

If the service reading or required cache counters are unavailable, the node
keeps the last pressure level. After 1.5 seconds it also stops ordinary
admission until readings resume.

Inspect `memory.serviceBytes`, `budgetBytes`, `usageSource`, `sampleAgeMs`,
`pressureLevel` (0 through 3), `stopExpansionBytes`, `stopOrdinaryBytes` and
`stopObjectsBytes` in `/__coworkerd/state`. The daemon allocator and process
RSS readings are diagnostic when a finite cgroup limit is present. Higher
percentages leave less space for sudden growth between samples. Test peak
growth and recovery before raising them.

#### Measured cost of a waiting call

These Linux ARM64 readings are for the 0.6.1 execution model at the revisions in the
linked reports. RSS is incremental KiB per added wait between populated plateaus.
FD and thread deltas cover the measured node and native processes. A shared session
or copy can have a fixed cost when it first opens. Live heap allocations come from
separate captures and cannot be subtracted from RSS to obtain a resident breakdown.

| Route | Node RSS (KiB) | Process RSS (KiB) | Added FDs, node / process | Added threads, node / process | Retained state beyond buffers |
| --- | ---: | ---: | --- | --- | --- |
| Stateless WebSocket, same node | 150.4 | 133.5 ordinary | 1 / 0 | 0 / 0 | Gateway request, local relay and Worker context. Allocation split unmeasured on the current pair. [Same-node fill][waiting-route-readings] |
| Stateless WebSocket, forwarded | 92.3 ingress, 134.2 execution | 133.5 ordinary on execution node | 1 ingress, 0 execution / 0 | 0 / 0 | Gateway request, peer relay and Worker context. Allocation split unmeasured on the current pair. [Forwarded fill][waiting-route-readings] |
| Durable Object WebSocket, parked on the same node | 213.7 | 18.8 ordinary, 17.7 durable | 0.99 / 0 ordinary, 0 durable | 0 / 0 | Separate node heap captures name the ingress route coroutine (10.70 KiB), relay (1.63 KiB), and managed pump (1.42 KiB) per socket. Child allocation split unmeasured. [#209 parked profile](../idle-websocket-profile.md#cost-of-an-added-parked-socket) |
| Durable Object WebSocket, accepted without hibernation | 309.3 | 219.1 ordinary, 112.4 durable | 2 / 1 ordinary, 0 durable | 0 / 0 | Ordinary and durable relay state and the object's socket handlers. Allocation split unmeasured. [Non-hibernating fill][waiting-route-readings] |
| Stateless server-sent event stream, same node | 133.6–134.1 | 137.9–139.9 ordinary | About 1 / 0 | 0 / 0 | The gateway request and stream continuations remain live. Allocation split unmeasured on this pair. [#208 settled profile][waiting-session-profile] |
| Stateless call waiting for upstream headers, same node | 152.4 | 131.8 ordinary | 3 / 1 | 0 / 0 | Gateway request, egress attempt and Worker context. Allocation split unmeasured. [Stateless upstream fill][waiting-route-readings] |
| Durable Object call waiting for upstream headers, same node | 270.4 | 218.8 ordinary, 89.2 durable | 4 / 1 ordinary, 1 durable | 0 / 0 | Gateway request, egress attempt, ordinary context, binding and home event. Allocation split unmeasured. [Durable Object upstream fill][waiting-route-readings] |

In the accepted mixed fill, 1,305 streams and 434 stateless sockets on a 1,408 MiB
node reached the WebSocket memory admission line. The same processes served a fresh
call within 206 ms of the final client close. A separate mixed run held 1,500 streams
and 500 sockets with three daemon threads and 21–22 child threads, the same counts
as at rest. The parked same-node fill held 4,268 sockets on a 2 GiB node before a
memory refusal. A descriptor-constrained run held 1,470. Plain HTTP and an existing
socket kept working at the parked boundary. [#207 acceptance](https://github.com/coworkerd/coworkerd/issues/207#issuecomment-7396276581) ·
[#209 acceptance](https://github.com/coworkerd/coworkerd/issues/209#issuecomment-7362266644)

The parked row includes the ordinary process's resident pages after the upgrade and
handoff. Its descriptors stayed fixed and its copy-owner and in-flight counts returned
to zero while the sockets remained parked. [#209 parked profile](../idle-websocket-profile.md#cost-of-an-added-parked-socket)

The route fills record the first named resource refusals, independent
traffic during the fills and recovery after release. For a Durable Object waiting
on an upstream, the ordinary admission line also refused new plain HTTP while
an already-open socket kept exchanging messages. [Waiting-route evidence][waiting-route-readings]

When the node reaches its egress memory limit during a running Worker's upstream call,
the Worker's `fetch()` rejects with `Error: EGRESS_FAILED: node egress memory` and the
Worker decides what HTTP response to return.

The 0.6.0 baseline measured about 216 KiB in the node and 187 KiB in the ordinary
process per same-node stateless socket. The 2 GiB run stopped serving ordinary requests
at 512 open sockets. In the later per-call transport, the same-node relay change
measured about 141 KiB in the node and 185–186 KiB in the ordinary process per socket.
The node heap capture identified promise arenas, the gateway coroutine and the relay
object alongside read-ahead and HTTP input buffers.
[0.6.0 WebSocket baseline](../idle-websocket-profile.md#readings) ·
[#212 relay profile](https://github.com/coworkerd/coworkerd/pull/212)

The [0.6.0 HTTP waiting-call runs](../waiting-call-capacity.md) cover the previous
thread-and-slot model. The [execution model](../execution-model.md#baselines-and-verification)
records intermediate builds and comparisons.

[waiting-session-profile]: https://github.com/coworkerd/coworkerd/tree/024f4285ad23890d2f5f5debabec3a52de774ff5/docs/measurements/208-session-switch-2026-12-02
[waiting-route-readings]: https://github.com/coworkerd/coworkerd/blob/5476d4a246e7d344c4fef60ddf139609e7ea1f4c/docs/measurements/204-waiting-routes/README.md

### Invocation budgets

Each invocation starts with 10,000 subrequests by default, including invocations through Service Bindings and Durable Object calls. Set `limits.subrequests` in a Worker's Wrangler configuration to give that version a limit from 1 through 10,000,000. An administrator can set a lower tenant default for versions that omit the field.

```toml
[limits]
subrequests = 20000
```

```sh
cowctl tenant update T --default-subrequests 50 --default-d1-queries 50
```

`defaultLimits.subrequests` accepts 1 through 10,000. `defaultLimits.d1Queries` accepts 1 through 1,000 and applies across the tenant's database bindings. Each invocation gets its own D1 allowance. A query, a `batch()`, or an `exec()` spends a single D1 request and one subrequest. The administrator sets the full `defaultLimits` object in one update. Include any CPU and memory defaults you want to keep.

Existing Worker versions inherit the tenant or node default. `COWORKERD_SUBREQUEST_BUDGET` still supplies the node's fallback in lieu of 10,000. An existing `COWORKERD_SUBREQUEST_GRANT` setting is accepted with a startup warning. Each callee resolves its own limit when its invocation starts: after a change of the tenant's defaults, a Durable Object event started by a request or WebSocket that was already running gets the new allowance, while that request keeps what is left of its own. Upgrade the nodes, control plane and kernel together before deploying versions with `limits.subrequests`. See [the call lease](https://github.com/coworkerd/coworkerd/blob/main/docs/architecture.md#3-the-path-of-one-call) for counted operations and [error codes](errors.md) for quota refusals.

A Durable Object's outgoing `fetch()` between incoming events has no invocation budget to debit. Its egress policy and any configured rate limits still apply.

### Inbound HTTP capacity

Ordinary and Durable Object calls use shared sessions on the execution owner. A warm call uses its own memory reservations and shares the session descriptor. The node accounts for the accepted ingress and Binding streams and the real sockets used for egress. A confirmed shortage can return `503 OVERLOADED` before dispatch.

### Inbound WebSocket capacity

The ingress node counts pending upgrades and open WebSockets together across all tenants.
A positive `ingress.webSocketsPerNode` adds an operator ceiling. Before dispatch, a descriptor
or configured ceiling returns `503 WEBSOCKET_NODE_CAPACITY`. Descriptor exhaustion reports
`node descriptors`. A new upgrade follows the same [node pressure policy](#node-memory-pressure)
as other work of its execution class.

The node reserves fixed descriptors for configured processes, listeners, storage and other files. The rest form the shared descriptor budget for ingress, Binding, egress and native execution sessions. Part of the fixed reserve covers accepted ingress, Binding and egress streams. The node raises its soft `RLIMIT_NOFILE` as needed for the effective WebSocket ceiling and fixed infrastructure, subject to the hard limit. The node refuses to start when the hard limit does not cover its fixed descriptors, one native session for each ordinary and quarantine process and one WebSocket. If a listener hits the OS descriptor limit, it retries while established connections continue.

The startup configuration and `webSockets.limitPerNode` on `/__coworkerd/state` show the effective ceiling. The same state section reports `inUse` for pending upgrades and open connections, plus `places` and `refused` by tenant. `processes.invocationDescriptors` reports descriptors by owner, including the accepted-stream reserve and remaining common budget. `processes.nativeExecutionMemory` reports retained bytes by use.

The daemon reports allocator and RSS diagnostics. New ordinary HTTP and WebSocket work
use the same node decision. Existing sockets can still send, receive and close.

Before upgrading, remove `ingress.webSocketsPerTenant` from any configuration file that sets it, including files that set it to zero.

## 6. Tenants and deployments

### Durable Object storage in 0.7

Use a fresh bucket and a separate writable stack directory per node. Follow the
[0.7 permissions](#tenant-storage-permissions-in-07). Nodes also need access to
shared shard records, alarms, facet registrations and database files under `do/`.
Support conditional creation, complete listings with validators, conditional range
reads, multipart upload including listing and abort, and cleanup. Keep list and write
access to `alarm-wake/` across owners. See the
[store requirements](https://github.com/coworkerd/coworkerd/blob/main/docs/durable-data-format.md#12-what-the-store-must-do).

**Size the disks for unuploaded writes.** Keep the original directory with its node ID.
Leave space for SQLite databases, WAL files, owner and partner logs, and temporary files
for recovery and publication. Include idle databases, and databases of shards that have moved to another node
since this one started. The node does not evict them to make room
([#952](https://github.com/coworkerd/coworkerd/issues/952)). When it starts it removes the database files of its earlier runs.
Disk exhaustion can prevent a first open or a write. Deleting a log can destroy the only confirmed copy.

**Check the term before diagnosing a delay.** Inspect `durableLog.data` on the
owner and successor with the [shard inspection tool](durable-objects.md#inspect-a-shard-without-opening-its-databases).
With three nodes and the default two partners, one partner answer suffices for a write.
After loss of the owner, both partners must finish the old term unless a release or
permanent retirement changes the obligation. Each persists its refusal of further
appends and completes the required uploads before answering. The successor must do
this too if it was a partner. A timeout cannot substitute for a missing holder.
A `503 DO_SHARD_WAITING` refusal means the request did not execute. A lost reply
after a write can leave the outcome unknown. Use [an operation ID for safe retries](durable-objects.md#what-can-be-retried).

**Plan bulk writes and recovery.** A commit must fit a single owner record
(67,104,768 bytes by default) and an encoded small log (68 MiB including LTX overhead).
Split a bulk import into smaller transactions when one transaction changes too many pages.
CPU, memory, object and tenant limits also apply. The default owner upload interval is
30 seconds. A partner missing coverage notices can upload after three intervals.
Folding the WAL into the SQLite database file does not shorten bucket history. Merges and
snapshots do ([below](#when-the-node-uploads-merges-and-snapshots-a-database)). A cold open
reads the newest snapshot and the files after it, or the whole history if there is no snapshot.
A restart can require downloading a database again even if local files remain
([#359](https://github.com/coworkerd/coworkerd/issues/359)).
Preserve the logs across restarts. See [storage operations and policy](https://github.com/coworkerd/coworkerd/blob/main/docs/cluster-state.md#storage-operations-and-policy).

### When the node uploads, merges and snapshots a database

The node that owns a database writes its history to the bucket. These thresholds are fixed in
0.7.20. No setting changes them.

| File | Written when |
| --- | --- |
| Small log | Every 30 seconds while the database is written, or once for each use if the object goes idle in between. A database that was not written gets none. Several files when the changes do not fit one 68 MiB request |
| Merged log | A cold open would read 64 small logs, or 32 MiB of them, or small logs are left after five minutes without a write. In the step right after an open, 16 small logs are enough. The merge after five minutes without a write takes small logs only. Merged logs are merged with each other when a cold open would read 64 of them (16 in the step right after an open) or 32 MiB of them. A database of 4 MiB or more that has no snapshot yet does not merge its merged logs with each other |
| Snapshot | The files a cold open would read after the last snapshot reach the size of the database, and at least 4 MiB. Or they include more than 128 small logs, and the database has at most 256 MiB. While a database has no snapshot yet, logs of either kind count toward the 128 |

- **Compaction starts when the owner opens a database.** About one second later the owner takes one step, if one is due.
  Regular passes follow every 30 seconds while the node keeps the database, also after the object has gone idle. Writes
  that arrive meanwhile do not delay a step that is due. A database that nobody has used since its owner started stays as
  it is until its next request or alarm.
- **If a snapshot and a merge are both due, a regular pass takes the snapshot first.** In the step right after an open, the
  snapshot goes first in a database up to 32 MiB, and in one up to 256 MiB with more than 128 small logs (logs of either
  kind while it has no snapshot yet). Otherwise a due merge goes first. If the copy for a snapshot fails, the next open
  does a due merge first, once.
- **A snapshot is copied from the running object.** An idle object closes its database after about ten seconds. If it is
  closed when a regular pass comes, the pass merges files that are due and leaves the snapshot for later. The step after
  an open gives objects that are active only in short bursts their merges and snapshots. If no place is free or the
  database cannot be read then, the owner tries again about once a second until the next regular pass.
- **A very large database that is used only in short bursts can go without a snapshot.** The copy must finish before the
  object closes its database. In our tests a copy took 1.5 s for 36 MiB, 2.7 s for 100 MiB and 6.3 s for 207 MiB. The
  upload goes on after the close, except for a snapshot that does not fit into the temporary space
  ([#997](https://github.com/coworkerd/coworkerd/issues/997)).
- **Work per pass.** A merge takes at most 512 files, 64 MiB of files and 32 MiB of database pages. A long history above
  256 MiB needs several passes, 30 seconds apart. The merge in the step after an open reads for about five seconds and
  publishes what it has. Above 256 MiB it takes only neighbouring files of at most 4 MiB each. A snapshot is one
  compressed copy of the whole database, uploaded in parts of 8 MiB or more. Writes continue meanwhile. A node runs at
  most four merges or snapshots at once, and two per tenant.
- **Temporary space.** Merges and snapshots use files in `/tmp`: together at most a quarter of the space that was free
  when the node started, and half of that per tenant. A snapshot that does not fit is uploaded without a temporary copy.
  At startup the node warns `upload scratch per tenant may not fit the largest snapshot or restore` when that can happen.
  With the default `objectBytes` it warns when `/tmp` has less than about 88 GiB free. The warning needs no action.
- **Replaced files.** After a merged log or a snapshot is uploaded, the owner removes the files that it replaces. Those of a D1
  database stay for seven days, so that it can be restored to any time in them. 0.7.3 to 0.7.12 removed nothing: what they
  left goes when the database is opened the next time. A database that nobody opens keeps it.
- **Unfinished uploads.** If a node stops during an upload, its parts stay in the bucket. You can set a lifecycle rule on
  the bucket that ends incomplete multipart uploads after seven days. An upload of a node normally takes seconds or minutes.

**Check that databases are compacted.** In the state of a node (`GET /__coworkerd/state`), `durableLog.data.maxSmallLogs`
gives the `database` with the most small logs after its last snapshot or merge, and their `count`. The count normally stays
below about 64. Above 512 the node logs `publication-small-log-backlog`, and again at 1,024, 2,048 and so on. If a snapshot
has to wait, the node logs `publication-snapshot-deferred` or `publication-snapshot-timeout` with the `reason`. The release
notes have [a command that counts them from the bucket](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/releases/0.7.3-full.md#before-you-start), in step 3 there.

**Opening a database with many small logs takes long.** The node reads them one after the other. The open goes on when the
client gives up, and the next request joins it. All requests that still wait are executed when the database opens. So
repeat only reads, or requests that may safely run more than once. After 60 seconds without a request the open goes on only
if the node has room for it: four such opens, and two per tenant. A node opens at most `rebuildConcurrency` databases at the
same time, and the others wait in line.

The keys `segmentBytes`, `snapshotBytes`, `snapshotIntervalMs`, `snapshotPartBytes`, `uploadRetryMs` and
`uploadRetryMaxMs` look as if they set these thresholds. They have no effect, and neither do `recoverTimeoutMs` and
`idleCheckpointMs`. If your configuration sets any of these eight, even to its default, the node logs one warning when it
starts and names them ([#989](https://github.com/coworkerd/coworkerd/issues/989)):

```text
[server] {"event":"warning","subject":"durableObjects","reason":"These settings have no effect in this release: segmentBytes, snapshotBytes"}
```

### Durable Objects and local storage

`durableObjects.processes` defaults to `1` (`d0`), accepts `0`–`64`, and is independent of `processPool.count`. At `0` a node still receives and forwards object / database calls but acquires no shards. Its membership advertises that count. Durable slots run the threaded server on Linux with object-store membership. The same server runs Worker object calls and [HTTP SQL and D1](databases.md#threaded-database-capacity) on the shard owner. The durable settings below belong in the JSON configuration (`COWORKERD_CONFIG` uses that file directly).

| `durableObjects` key | Default | Meaning |
| --- | --- | --- |
| `processes` | `1` | Number of durable workerd slots, not per tenant |
| `maxHomes` | `0` (derived) | Safety ceiling for home threads in each threaded durable process. At 0, request one home per MiB of process memory, from 512 to 16,384. An explicit ceiling accepts 1–16,384. Host task limits may lower either ceiling. |
| `peers` | `2` | Accepted (at most 8) and shown in the state endpoint; the number of partners comes from the number of members (two with three nodes, three from four nodes), not from this key |
| `confirmTimeoutMs` | `5000` | Confirmation deadline; range 100–29000 ms |
| `recoverTimeoutMs` | `30000` | **No effect.** Accepted (at least 1000 ms) and shown in the state endpoint |
| `segmentIntervalMs` | `30000` | The interval of a partner's log pass (at least 100 ms). It does not change the owner's upload interval, which is 30 seconds |
| `segmentBytes` | `16777216` | **No effect.** Accepted (at least 64 KiB). Small logs are written by time, not by size: [the fixed thresholds](#when-the-node-uploads-merges-and-snapshots-a-database) |
| `snapshotBytes` | `67108864` | **No effect.** Accepted (at least 1 MiB). A snapshot is due at the size of the database, and at least 4 MiB: [the fixed thresholds](#when-the-node-uploads-merges-and-snapshots-a-database) |
| `snapshotIntervalMs` | `86400000` | **No effect.** Accepted. No snapshot is written because of time alone: [the fixed thresholds](#when-the-node-uploads-merges-and-snapshots-a-database) |
| `snapshotPartBytes` | `16777216` | **No effect.** Accepted (64 KiB–256 MiB). Parts are 8 MiB, or more for a database above about 78 GiB |
| `diskBytes` | `0` | **No effect** since 0.7.15. Accepted. A node uses the disk that it has |
| `peerBufferBytes` | `268435456` | Enters only the single-record limit below |
| `objectBytes` | `10737418240` | 10 GiB per object including its facet databases, based on reported checkpoint / open / close sizes |
| `checkpointBytes` | `4194304` | WAL size at which SQLite's checkpoint runs, 4 MiB |
| `idleCheckpointMs` | `10000` | **No effect.** Accepted |
| `sqlDatabaseSpillBytes` | `1073741824` | Uncommitted WAL plus live SQLite temporary files for one threaded platform database. Range 64 KiB–1 TiB |
| `sqlProcessSpillBytes` | `0` | Combined spill in one persistent durable process. `0` uses four times the per-database limit (4 GiB with defaults). Explicit range 64 KiB–4 TiB |
| `uploadRetryMs` / `uploadRetryMaxMs` | `500` / `30000` | **No effect.** Accepted (`uploadRetryMaxMs` at least `uploadRetryMs`). A failed upload is tried again at a later pass |
| `recoverParallelism` | `4` | Downloads in flight per recovery; range 1–16 |
| `rebuildConcurrency` | `4` | Concurrent rebuilds doing work per node, range 1–64. Foreground and alarm recoveries share the slots. Collecting evidence or waiting for a holder releases the rebuild slot |
| `alarmDiscoveryIntervalMs` | `60000` | A node with durable processes looks for shards of stopped members that have pending alarms at its start and at each membership change, then once more after this interval and as long as something is left. After that it does not look until the members change again. At least 200 |
| `alarmTakeoverConcurrency` | `4` | Such shards a node takes over at once; range 1–4 |
| `versionDrainTimeoutMs` | `30000` | Time from the first refused request for the new definition to a targeted reset of the old threaded tree. The node can replace an unresponsive durable process after a further `confirmTimeoutMs` |
| `partnerGrants` | `true` | As a partner, check the first write of an owner in a term against the store and take the next ones under that check, without waiting for the store: [how a partner checks a write](durable-objects.md#how-a-partner-checks-a-write). `false` checks every write in full. Earlier releases do not start with this key in the file |
| `residentObjects` | `4096` | Target idle object-tree eviction per durable process; `0` unlimited; active trees can exceed the target |
| `usagePublishMs` | `3600000` | Publish this node's estimated tenant object bytes every hour |

For default startup sizing, ordinary and durable generations share the host's remaining
tasks evenly after fixed threads are counted. Capacity a generation cannot use for its
homes or ordinary slots is available to the other kind. The startup log reports any reduced
home ceiling or default ordinary slot count.
Each created home reserves one thread, five descriptors and
256 KiB for its loop. A new isolate copy also reserves 2.5 MiB to begin loading, then charges
the process for its allocated heap, SQLite and other tracked memory. A root reserves four
descriptors and 16 KiB for routing. Objects of one Worker definition can share a copy.
Each open database owns a copy and a home. A home thread exits and returns its
reservations after its copy and calls have settled. See [threaded object admission](durable-objects.md#threaded-object-admission)
for per-object waiting limits.

A single encoded WAL record is limited to `min(64 MiB, 256 MiB, peerBufferBytes, UInt32 message limit) - 4 KiB`
(67,104,768 bytes with defaults), so an acknowledged record fits the existing peer recovery RPC. The normal
32 MiB page budget permits one larger record by itself. `durableLog.settings.recordLimitBytes` reports the
limit; it is not a new configuration key. Oversized commits fail with `STORAGE_UNAVAILABLE` before replication
and are discarded by the existing repair path; split large transactions. CPU and memory limits can reject
smaller transactions. See the record-size discussion in cluster-state section 12.

For threaded platform database tests, allow `durableObjects.processes ×` the effective
`sqlProcessSpillBytes` per node for uncommitted WAL and live temporary files, plus space for
committed WAL, database images, logs, and recovery. Each threaded platform database opens its
SQLite temporary files under the durable storage directory in either launch mode.

The stack directory holds `cache/` for local manifests, package metadata, code and static files, `do/` for database files,
`owner-records/` and `partner-records/` for the two journals, `run/` for sockets and
`logs/` for logs. Keep the volume writable
and leave room for the WAL, recovery and uploads. Never remove files that could hold the
only surviving copy of a confirmed write.

**Watch `durableLog.disk.freeBytes`,** the free space of the filesystem that the stack directory is on. A node uses the
whole disk; there is no limit of its own (up to 0.7.14 it refused writes at half of the disk). On a full disk it stores no
write, neither its own nor for another node, and those calls end as uncertain. Its log then has a line
`"event":"disk-full"`, at most once a minute, with the name of the node whose disk is full. The owner of the object logs
the same when a partner refuses a write for that reason. Keep the disk from filling up. After it was full, make room and
restart the node once: until then it may confirm nothing for other nodes. A node does not start while its disk is full.

A node removes local files that it cannot use any more: when it starts, the database files of its earlier runs, and all the
time the small records of an owner or a partner that a later one has replaced. It does not evict databases by idle time or
size ([#952](https://github.com/coworkerd/coworkerd/issues/952)).

**Tenants** are the platform's users: the administrator (the platform) creates a tenant with the admin credential, registers hostnames for it, sets its quota, and then issues it a tenant credential; the tenant deploys its own Workers with its own credential.
`cowctl tenant create|list|get|update|delete` and `cowctl credential create|list|revoke` are the administrator's subcommands (see sections 2 and 11 of the [quickstart](quickstart.md));
the API is `/v1/tenants/...` (the control plane, compose's `apiserver` service, local port `18090`), and each request carries `Authorization: Bearer <credential>`.

| Tenant quota (`--quota name=value`) | Default | Where it is enforced |
| --- | --- | --- |
| `workers`, `versionsPerWorker` | 100, 50 | In the control plane when a new version is uploaded, and `workers` also when a secret is set for a Worker the tenant does not have yet. When full, delete an inactive version with `cowctl versions delete <version>`, or stop serving a Worker and delete its versions with `cowctl remove --versions`; both ask for confirmation unless `--yes` is given. To free its `workers` quota place, also delete each remaining secret with `cowctl secret delete <NAME>`. A Worker with a Durable Object namespace keeps its place even after the namespace is marked deleting; ask the administrator for a higher `workers` quota. Versions are not cleaned up automatically. |
| `packageBytes`, `assetFiles`, `assetBytes` | 160 MiB, 20000, 100 MiB | In the control plane on upload |
| `secretBytes` (0.7) | 2 MiB | Total sealed bytes across Workers, including nonce and tag. Allow space inside the separate [8 MiB manifest bound](../control-plane-api.md#5-quotas-and-limits) for versions and routes |
| `secrets`, `hostnames` | 1000, 100 | In the control plane when a secret is set or a hostname registered |
| `logLinesPerSecond`, `logBufferBytes` | 100, 1 MiB | On each node, per tenant (lines over the limit are counted in `[dropped]`; requests are not affected) |
| `maxWorkerCpuMs`, `maxWorkerMemoryMiB` | 30000, 512 | In the control plane when Worker-level limits are set (the limits themselves: see the end of section 5) |

`durableObjectNamespaces` defaults to 16, counting class namespaces, databases and retained deleting namespaces. `durableObjectBytes` defaults to 10 GiB (10,737,418,240 bytes), enforced at durable confirmation using lagging node summaries; it can overshoot. After confirming a namespace deletion and settling its old root and facet writes, each node releases that namespace’s bytes and publishes the lower total. A peer can take up to one of its own `usagePublishMs` intervals to read it. Over the object cap a write gets `413 DO_OBJECT_TOO_LARGE`; over the tenant byte estimate it gets `422 QUOTA_EXCEEDED`. Reads continue; a refused transaction can remain locally visible until reopen repairs it. [Durable Objects](durable-objects.md) and [databases](databases.md) give the usage model.

Over a quota gives `422 QUOTA_EXCEEDED`, with a `reason` that starts with the quota's name (`defaultLimits` when a tenant's default limits exceed its ceilings; [error codes](errors.md)). A package may be as large as the smaller of `packageBytes` and the control plane's `control.maxUploadBytes`: a larger one gets `422 QUOTA_EXCEEDED` while `packageBytes` is the smaller, otherwise -- as with the defaults, both 160 MiB -- `413 PACKAGE_TOO_LARGE`. **Hostnames**: a hostname belongs to one tenant only (`cowctl tenant update T --hostname H` sets the tenant's whole list: repeat `--hostname` for every one it keeps);
a tenant's routes may use only the hostnames registered to it, or paths starting with `/<tenant>/` under the cluster's default host `*` (not the latter when `control.pathRouting` is `false`), otherwise `403 HOSTNAME_NOT_OWNED`. A request whose hostname is registered to a tenant is matched against that tenant's routes only, and a path prefix matches whole path segments (`/acme` does not take `/acme-corp/...`).
**Deleting a tenant** (`cowctl tenant delete T`, which asks for confirmation, or without a terminal needs `--yes`): the tenant stops serving, its namespaces and credentials are removed, and the permanent deletion mark keeps its id from being used again. Export its usage first ([usage retention and export](#usage-retention-and-export-in-07)). An interrupted deletion is finished by running `cowctl tenant delete T` again;
[control plane API](https://github.com/coworkerd/coworkerd/blob/main/docs/control-plane-api.md), section 6, describes each step and what a failure answers.

**What is still running of a deleted tenant is ended (from 0.7.18).** When a node learns of the deletion, a few seconds
after it, the tenant's requests in progress and open WebSockets are closed, its Durable Objects are reset, and its code
leaves the node's processes. A client of such a request sees its connection close. Other tenants in the same processes
are not touched, and nothing has to be restarted. Up to 0.7.17 that work went on until it ended by itself, and could go
on calling out with `fetch()`; there, [restart all nodes one after the other](outbound-tcp.md#take-the-grant-back) after
deleting a tenant you do not trust. One case is still open in 0.7.20: a node whose list of tenants was full
(`tenantCacheEvictions` above zero in [its state](#8-management-endpoints-and-the-token)) can have let a tenant go while
that tenant's work ran on. It does not see the deletion of such a tenant, and the work goes on as before
([#1210](https://github.com/coworkerd/coworkerd/issues/1210)).

**Deploying with `cowctl`**: in the directory of a wrangler project, `cowctl init --tenant T` and `cowctl deploy`, then `logs`, `versions`, `rollback`, `secret put` and `usage` --
see the [quickstart](quickstart.md). It talks only to the control plane and needs neither the address nor the credentials of object storage, only the tenant credential; which wrangler features work is in the [compatibility scope](compat.md).

**The internal tool** (for operations and tests): `coworkerd-apiserver tool <init|apply|upsert|remove|show|compile|secret|drain> ...`
writes the object store directly with the deploy identity, which it takes from the environment variables `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` (it has no option for them; the image's entry point sets them from `deploy.json`). Under compose it is `docker compose run --rm tool upsert --manifest /work/manifest.json`: it reads a
manifest (`docker/examples/hello/manifest.json`) and the code directory `<workerId>/<versionId>/<main module>`; `contentHash` is the main module's SHA-256.
Without `--tenant` it acts on the **`default` tenant** (the Worker names in the manifest are names within the tenant, and the full name is `default/<name>`); the platform's tenants go through `cowctl`.
It writes each tenant's manifest with the same protocol as the control plane and likewise asks a node
for a trial load before deploying. A batch publishes one tenant revision after all required
trials succeed. `upsert` replaces the routes of the Workers it activates. `apply` also takes
unlisted Workers offline and retains their versions, secrets and namespace registrations.

For an ordinary tenant's `*` routes, set `COWORKERD_CONFIG` to the API server configuration
when running the tool directly. The endpoint and bucket must match the tool's target.
The image uses the same configuration defaults for both commands. If you supply a custom
configuration, mount it and set `COWORKERD_CONFIG` for both services. Without a configuration
file the binary cannot authorize an ordinary tenant's `*` routes. Held hostnames and the
system tenant do not need this path permission.

Only `tool init` creates the marker. See [fresh setup for 0.7](#fresh-setup-for-07).

### Tenant state and routes in 0.7

Check a tenant in this order.

1. Verify the registration `tenant-ids/acme` and check for `tenant-ids/acme.deleted`.
2. List `tenants/acme/manifest/` to the end. Read the highest ten-digit revision, then
   list later names. Follow any higher revision and repeat until none is newer.
3. Check `tenant-ids/acme.deleted` again after the final listing. The mark overrides every
   revision, including a delayed write that appeared after deletion. A `deleting` revision
   already stops service before the permanent mark exists.

Definitions, package directories and module or asset bytes live under
`tenants/acme/definitions/`, `tenants/acme/packages/` and
`tenants/acme/modules/` respectively. Even a single-file Worker uses tenant storage. Never fall
back to a shared hash directory or another tenant's copy.

For quota checks, use `counts.workers` in tenant details. The 0.7 contract counts every name
in the manifest, even one with no active version. Removing the last secret leaves the count
unchanged if the name remains. A node's list of active versions answers a different question.

- A credential belongs to its tenant and key id together. The control plane reads
  `credentials/acme/<key id>` and its `.revoked` mark by name and verifies the active tenant.
  A key with the same suffix for another tenant is independent. Invalid or revoked credentials
  give 401, insufficient scope gives 403 and inability to verify storage gives 503.
- Resume interrupted deletion through the control plane. The registration and mark survive
  directory cleanup. Never reuse the id. An unreferenced content report alone gives no authority
  to delete a hash.
- Only the internal tool changes the manifest of `default`. Administrators can read its record
  and usage. It cannot be deleted or issued tenant credentials.

**Choosing the host.** The default host `*` is a routing convention. It cannot be registered
as a hostname. If `shop.example` belongs to `acme`, only `acme` can match there. A route miss
is final. For an unclaimed hostname the node considers only the tenant in the first path
segment and `default`. Check both exact host and `*` routes. A prefix of `/acme` matches
`/acme/orders` but misses `/acme-corp`. The longest matching prefix wins, then an exact host
over `*`, then `default` for an equal match. For instance, on an unclaimed `public.example`,
the system route `public.example/acme` beats the tenant's `*/acme`.

With `control.pathRouting` set to `false` the writers reject an ordinary tenant's default-host
path in a route change or activation, even when submitted unchanged. Nodes keep serving stored
routes across eviction and restart. To withdraw a route, remove it explicitly.

## 7. Ports and networks

| Port | Used by | Under compose |
| --- | --- | --- |
| 8930 | Ingress: user requests and the management endpoints | Published locally as `18080` (`18081`, `18082`) |
| 8934 | Peer: sessions between nodes, which carry every call between them (the CONNECT that opens each is signed with the cluster key); from the control plane and the tool, trial loads during deployment and the reads of each node's state and logs (with the management token) | Only on the internal network (`node-N-peer`) |
| 8940 | Control plane: `cowctl`'s API `/v1` (with credentials) | Published locally as `18090` |
| 8333 | Object storage, S3 | Only on the internal network |

compose has two networks: `backend` (internal, without a gateway: object storage, the nodes' peer listeners, the control plane, the initialization and tool containers; the host cannot reach it) and
`frontend` (the nodes and the control plane: their published ports, and the nodes' egress). All containers run as a non-root user (uid 10001).

On bare metal: the ingress is for users and the front load balancer; the control plane only for the platform's own systems and `cowctl`; the peer port only between the nodes and from the control plane and the operations tool; object storage not exposed.
Each of these channels has credentials: peer connections are signed with the cluster key (section 12),
object storage requests are signed and each node has an identity of its own that writes its own membership / usage and shared Durable Object prefixes ("Object storage identities" in section 4); the management endpoints use the management token, the control plane the admin and tenant credentials. Network isolation still has to be done -- apart from the credentials, tenant code itself cannot reach
these ports either (section 11).

## 8. Management endpoints and the token

| Path | Purpose | Token |
| --- | --- | --- |
| `GET /__coworkerd/ready` | Readiness (503 while draining, and while an ordinary process slot is not ready -- the quarantine shards, where trial loads and suspect tenants run, do not count, and `state` shows them under `readiness`; load balancers take the node out on it) | Not needed |
| `GET /__coworkerd/probe` | Liveness (200 as long as the process is there) | Not needed |
| `GET /__coworkerd/state` | State: `nodeId`, members (`membership`), the object store (`storage`: its create-if-absent measurement, the clock check and `appliedTenantsRevision`, which is null: follow a deployment as "Checking a tenant deployment in 0.7" below describes), tenants (`tenants`), per-tenant usage (`usage`), processes (including the quarantine shards, per-tenant suspects and durable admission counts), deployment, version (`version`), effective configuration (`configuration`), the Durable Object shards it holds, its takeovers, releases and refusals and its owner cache (`durableShards`), the objects' log -- the confirmation latency, what is not confirmed and not sealed, the segments and uploads, the peers, the rebuilds, this machine's files, the writers of an earlier registration of this process it still waits for (`writersEnding`), the alarms it has to fire, the namespaces it holds objects of and what each tenant's objects hold (`durableLog`) --, counters; on both the ingress and the peer port | Needed |
| `state.host` | First-touch diagnostics: whether enabled/available, completed and skipped rounds, total MiB, counts of chunks at least 20/100 ms, the maximum chunk's wall and system CPU, last stall time, last result/error and balloon features | Needed |
| `state.memory.daemon` | Daemon RSS/PSS/anonymous/swap and `anonHugeBytes` (Linux smaps; macOS RSS), glibc allocator in-use/free/mmap bytes, and retained container entries/payload bytes (including the log drainer's index counts); unavailable measurements are `null` | Needed |
| `state.peerConnections`, `state.forwardingPeerConnections` | Outbound peer sessions per peer: the control loop's session state and counters (`peerConnections`), and the forwarding loops' per-peer totals (`forwardingPeerConnections`: counts of `connected` and `connecting` loops, `connectAttempts`, `successfulConnections` and `disconnects`, published by each loop without blocking it) | Needed |
| `GET /__coworkerd/logs?worker=<tenant>/<worker>` | A Worker's recent log lines on this node, what `/v1`'s logs gather (on both the ingress and the peer port) | Needed |
| `GET /__coworkerd/deployment`, `/placement?workers=`, `/process-placement?workers=` | The deployment view, placement | Needed |
| `POST /__coworkerd/drain`, `GET /__coworkerd/drain` | Start exiting (like SIGTERM), see the drain's progress | Needed |
| `POST /__coworkerd/trial-load` | Trial load (used by the deployment tool; on both the ingress and the peer port) | Needed |
| `POST /__coworkerd/reload` | For tests and the file backend | Needed |

A node needs a token (`management.token` or `COWORKERD_MANAGEMENT_TOKEN`) and refuses to start without one; everything under `/__coworkerd/` except `ready` and `probe` needs
`Authorization: Bearer <token>`, otherwise 401; each refusal is logged as a line `[management] {"event":"unauthorized",...}` (without the token).
A development node whose configuration says `management.allowWithoutToken: true` starts without one, and its endpoints are then open -- on the ingress too, so whoever reaches it can read the state and any Worker's log lines, drain and trial-load --, which its startup log says. The deployment tool and `tool drain` read the environment variable `COWORKERD_MANAGEMENT_TOKEN`
(or `--token`, but others can see command line arguments; prefer the environment variable).

Changing the token: edit `.env` (or the environment file), then start the nodes and the control plane again one by one with the new value -- each daemon reads the token from its environment only when it starts; the internal tool uses the new token. While a node's token differs from the control plane's, the control plane's trial loads, state and log reads to that node are refused with 401 -- a trial load then moves on to another node, and a deployment fails, with `503 TRIAL_UNAVAILABLE` naming `HTTP 401: the node requires the management token`, only when no node takes it --, so do not leave them apart for long. Changing the admin credential likewise: edit it and restart the control plane; tenant credentials are replaced through `cowctl credential` (issue a new one, revoke the old one), without restarts.

### Checking a tenant deployment in 0.7

**Check publication first.** Keep the tenant revision and both strings in the returned `change`.
For example, a successful write for `acme` might return these fields.

```json
{"revision":"42","change":{"writer":"0123456789abcdef","sequence":"9007199254740993"}}
```

Ask the control plane about that exact writer and sequence. Preserve the digits even when a
value exceeds the range of exactly representable JavaScript integers.

```http
GET /v1/tenants/acme/deployment?writer=0123456789abcdef&sequence=9007199254740993
```

A tenant sees `confirmed` and `unconfirmed` counts. Only an administrator also sees
`confirmedNodes` and `unconfirmedNodes`. Wait for `complete: true`. If membership is unknown,
even two zero counts cannot establish completion. A cold node can confirm without loading
`acme`. A wait timeout leaves the published change in place. The 0.7 `cowctl` wait budget
is 15 seconds unless skipped with `--no-wait`. For example, if a refresh stalls for 20 seconds
after publication, the wait can time out with one node unconfirmed. Query the same position
again once the node has caught up.

For `503 DEPLOYMENT_OUTCOME_UNKNOWN`, the write may have committed. Read the tenant's current
state before deciding whether to retry. When the reply includes `tenantId` and `attemptedRevision`,
another writer may have won that revision.
There is no confirmed `change` to wait for. Never replay the edit automatically.
See [how to republish an existing tenant revision](../control-plane-api.md#deployment-confirmation-in-07).

**If a node stays unconfirmed**, check its current epoch and heartbeat, drain state and summary
age. A draining node cannot confirm. During a membership outage all last known nodes count as
unconfirmed. The epoch registration and `members/<nodeId>/<epoch>.summary` carry no `format`
field. Check the required identity fields. In the summary, `storage.appliedTenantsRevision`
is null. Read `deployment.progress` in the [member summary](../cluster-state.md#3-membership).

On a bucket-backed node, `GET /__coworkerd/drain` reports null for both `deployment.revisionAtStart`
and `deployment.revisionNow`. The two generation fields track local changes to the installed catalog.
Use the tenant's writer and sequence to check publication across nodes.

- `coverage: "loaded"` limits the counts to this node. Neither `digest` nor the tenant revision
  establishes progress. `through` must include the writer at or beyond the requested sequence.
  `writersCut` still permits using a position that is present.
- A pending first read or refresh for this tenant blocks confirmation. With `pendingCut: true`
  the 256 KiB summary omitted part of the list, so that node cannot confirm any tenant.
  A missing or stale summary also leaves the node unconfirmed. For example, when 256 tenants
  await refresh, 255 ids of 63 bytes plus `default` fit with 245,206 other
  summary bytes. One more byte cuts the list.

**Inspect one node** with the management token. `GET /__coworkerd/deployment` reports poll
health under `deployment` through `watchConnected`, `watchLastError` and `pollFailures`.
For a tenant, use `GET /__coworkerd/state` instead. In its `deployment` object check
`residentTenants` and `failedRefreshes` together. A failed refresh can leave the last verified
view serving. The full view lists up to 256 active Workers under `activeVersions` and
`activeVersionDetails`. Three resident tenants with 100, 100 and 57 active Workers reach
257 within the default quotas. With `activeVersionsTruncated` true, the last Worker is
absent from those maps even though it is active.

Nodes start with `default` resident and load ordinary tenants on demand. If storage fails,
a verified resident can still serve while a cold tenant, hostname or required policy lookup
gets `503 STORAGE_UNAVAILABLE` before dispatch. For `MISS_LIMIT` respect `Retry-After`.
For `CACHE_FULL`, inspect the following fields in the state endpoint’s `deployment` object.

- `tenantCacheBytes` and `tenantCacheResidentCount` include `default`, installed tenants and
  withdrawn views awaiting a successful refresh. The charge estimates retained manifest data,
  definitions, hostname proofs and indexes, with a 4096-byte floor per tenant. A Worker with
  many static files uses the separate package directory cache. In-flight reads, snapshots held
  by requests after eviction and Worker isolates require additional memory.
- `tenantCachePinnedBytes` and `tenantCachePinnedCount` show the subset protected from eviction,
  including `default` and tenants with active shard ownership or placement pins. A tenant with
  several pins counts once. Leave room above this subset for cold reads and growing revisions.
  If `tenantCacheMaxBytes` is too small to fit even one required revision alongside other pins,
  increase `desiredState.tenantCacheMaxBytes` within the node’s memory budget or redistribute load.
- `tenantCacheEvictions` counts removals in least-recently-used order. `tenantCacheRefusals`
  counts capacity refusals, including concurrent lookup limits. Increasing the resident budget
  leaves the per-window miss allowance and concurrency limits unchanged. A gap recheck
  reads at most 16 resident tenants concurrently, separately from foreground loads.
- `manifestCache` shows `enabled`, `hits`, `misses`, notices `replayed` at startup
  and `resets`. On a short restart the node invalidates only changed manifests before
  reusing other rows. After half the configured retention period without coverage,
  the node discards the rows and fills them on demand. Replay uses bounded batches
  with no total entry limit. Completed reads renew the startup timeout.
  A cache failure leaves the object store as the source for cold reads.

See
[tenant admission errors](errors.md#1a-tenant-catalog-admission-in-07) and
[deployment confirmation](../control-plane-api.md#deployment-confirmation-in-07).

## 9. Upgrades and draining

**Shared change sequence.** The rolling instructions for previous releases
do not cover the change from per-writer sequences. Follow the
[coordinated upgrade and rollback steps](#upgrading-an-existing-bucket).

Before restarting a 0.7.2 node, [check for an unfinished usage write](usage-recovery.md).

**From 0.6.4 to 0.7.0.** Export any usage you need from the existing cluster first. There is no
in-place upgrade or conversion of a 0.6 bucket: a 0.7.0 node or control plane refuses a bucket that
holds a 0.6 marker. Keep the 0.6.4 cluster's bucket and node directories as they are, and start 0.7.0
by [fresh setup](#fresh-setup-for-07) on a new bucket with new node directories. Tenants, credentials,
secrets and deployments are created again through the new control plane. Discard provisional
integration buckets before switching to a released format.

**From 0.7.0 to 0.7.1** keep the bucket and the node directories, and restart the nodes one at a time by the
procedure below. A node directory in which 0.7.1 has recorded settlement reason 4 in the local owner recovery
journal ([durable data format, section 7](../durable-data-format.md#7-local-files)) cannot be started by 0.7.0
again: 0.7.0 stops at startup with `coworkerd failed: expected rest.empty() && registered <= 1 && basis <= 3 &&
bool(settled) == bool(basis)`. Start such a directory with 0.7.1. The inter-node generation is unchanged
and the new fields of calls between nodes are additions, but a cluster with nodes of both versions at once was not run.

**From 0.7.4 to 0.7.16, to 0.7.17:** upgrade in place, one node at a time: [the steps](#from-074-to-0716-to-0717).

**From 0.7.17 to 0.7.18:** stop every node, control plane and tool, replace them all, start them again:
[the coordinated steps](#upgrading-an-existing-bucket) and the [0.7.18 release notes](../releases/0.7.18.md#upgrade-from-0717).
A cluster on 0.7.4 to 0.7.16 goes to 0.7.17 first.

**From 0.7.19 to 0.7.20:** upgrade in place, one node at a time, by the procedure below, the control plane last. The node and its
kernel change together: replace the complete `bin` directory. See the [0.7.20 release notes](../releases/0.7.20.md#upgrade-from-0719).

**From 0.7.18 to 0.7.19:** the same way. See the [0.7.19 release notes](../releases/0.7.19.md#upgrade-from-0718).

**From 0.7.3 to 0.7.4** upgrade in place, one node at a time: [the steps](#from-073-to-074).

**From 0.7.2 to 0.7.3** keep the bucket and the node directories, and upgrade one node at a time. Databases that are
written often and have many small files need between some minutes and more than an hour after the upgrade until they answer.
The other databases work meanwhile, and no data is lost. The release notes say
[how to estimate the time](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/releases/0.7.3-full.md#how-long-will-it-take).

Upgrade before a database has 65,536 small files: 0.7.2 then stops uploading it and can no longer open it
([#949](https://github.com/coworkerd/coworkerd/issues/949)). A database that is written all the time gets there in about
23 days. An object that goes idle between its uses gets there in 8 to 15 days with one use every 11 to 20 seconds. The
release notes have
[a command that counts the files](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/releases/0.7.3-full.md#before-you-start), in step 3 there.
0.7.3 can open a database with up to 262,144 small files. The first open reads
[every file once](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/releases/0.7.3-full.md#how-long-databases-need-to-open).

1. **Check `membership.livenessGraceMs`** on every node. It must be more than `membership.heartbeatIntervalMs` plus
   2,150 ms, or the 0.7.3 node refuses to start and names the smallest accepted value. The defaults are fine. If you
   have to raise it, raise it on every node and on the control plane before the upgrade.
2. **Replace the whole package on a node, not single files.** The image holds everything. On bare metal, the node, its
   execution kernel, the launcher and the system call allowlist belong together. A 0.7.2 node cannot run Durable
   Objects on the 0.7.3 kernel, and a 0.7.3 node on the 0.7.2 kernel never writes a snapshot.
3. **Upgrade node by node** by the procedure below, and wait for readiness each time. Then upgrade the control plane
   (`docker compose up -d apiserver`).
4. **Upgrade every node, and do not start 0.7.2 on this bucket again.** Nodes of both versions accept each other: the
   inter-node generation is still 3. But a partner that still runs 0.7.2 can refuse to read a database past 65,536 files,
   and the database then stays closed. And a 0.7.2 node removes files that a merge or a snapshot replaced. 0.7.3 keeps
   them ([#987](https://github.com/coworkerd/coworkerd/issues/987)).
   This happens when a 0.7.2 node takes a database over from a 0.7.3 node. A node keeps its databases until it stops
   or is lost, so an upgrade that goes from node to node without a pause avoids it.

The 0.7.3 release notes say [how much room the first merges and snapshots need in the
bucket](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/releases/0.7.3-full.md#how-much-room-the-bucket-needs) and [what to watch
afterwards](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/releases/0.7.3-full.md#watch-these-after-the-upgrade).

**From 0.7.0 or 0.7.1 to 0.7.3.** There is no in-place upgrade. 0.7.2 and 0.7.3 use bucket format 2: they do not read a
bucket or a node data directory created by 0.7.0 or 0.7.1, and 0.7.0 and 0.7.1 do not read theirs. Data kept in 0.7.0
or 0.7.1 does not carry over: tenants, credentials, secrets and deployments are created again through the new
control plane.

1. **Stop the cluster**: every node and the control plane. With Compose, `docker compose --profile cluster down`.
2. **Create a new bucket, or take an empty one, and a new data directory for every node.** 0.7.3 does not use the
   old bucket and directories; keep them only to go back to the old version. With the bundled Compose files,
   `docker compose --profile cluster down -v` removes the bundled store's bucket, the node directories and the
   `secrets` volume, so the next start generates new credentials. Remove the volumes of nodes added with a Compose
   file of their own as well.
3. **Apply the storage policy of 0.7.3** (section 4, "Object storage identities" and
   [tenant storage permissions](#tenant-storage-permissions-in-07)). A node's identity lists and writes
   `alarm-wake/*`, where 0.7.1 granted `alarm-wake/by-owner/*`. Compose's `secrets` step applies the policy at
   every start. On a store of your own, check it with `coworkerd check storage` before admitting nodes.
4. **Start 0.7.3.** With Compose, run `docker compose up -d --wait` (`--profile cluster` for three nodes) in the
   `docker/` directory of the 0.7.3 package: `init` sets the new bucket up. On bare metal, set the new bucket up by
   [fresh setup](#fresh-setup-for-07), then start the control plane and the nodes.
5. **Deploy the Workers again**: create the tenants and their credentials, put the secrets and deploy each Worker
   ([quickstart](quickstart.md), sections 2 and 3).

A node started on a data directory of 0.7.0 or 0.7.1, with a new bucket, stops at startup and leaves the directory
unchanged:

```text
coworkerd failed: expected n == static_cast<ssize_t>(saved.size()) && saved == id; node data directory belongs to another cluster
```

A node started against a bucket of 0.7.0 or 0.7.1 stops with the first line below, the control plane with the
second. With the Compose volumes of 0.7.0 or 0.7.1 kept, `init` stops before any node starts, and
`docker compose logs init` shows `missing, changed or incompatible storage check bucket`.

```text
coworkerd failed: expected this->proposed.format == FORMAT && sameCluster(this->proposed, this->local) && this->local.role == MemberFeatures::NODE && !this->local.memberId.empty(); unbound node
coworkerd-apiserver failed: expected !error && !stopped; cannot join control bucket
```

**Rolling from 0.7.2 to 0.7.3.** Keep track of every node that can own a database,
including nodes that are offline. Upgrade those nodes before letting them return.
A 0.7.3 owner waits to start automatic merges and snapshots until its current member list
shows that every live node with durable processes keeps covered files. This includes
draining nodes. A node that has seen an older owner also waits ten minutes from its last
sighting. Each new sighting restarts the ten minutes. The wait survives re-registration
in the same process. A fresh process that has never seen an older owner has no such wait.
Small logs continue to upload up to the existing limit of 65,536 selected logs plus
exclusions per database. Explicit operations such as a restore can still run.

Check `durableLog.compactionWait` in the node state. An empty string means there is no
compatibility hold. After the last older owner leaves, the field gives the estimated end
of the wait in Unix milliseconds. When an older owner first blocks compaction, the node
logs `publication-compaction-paused` immediately. If an owner returns during the wait, the state
names it immediately, but the next warning can take up to ten minutes. If only the member
list is missing, incomplete or stale, the hold appears in state immediately and the node
warns after one continuous minute. Warnings repeat every ten minutes.
After a warning, the node logs `publication-compaction-resumed` when it can proceed.
A failed or incomplete member scan holds compaction. A stalled scan does too once the last
good scan is a listing interval plus one TTL old.

After a crash, a heartbeat expires when its age at the store exceeds TTL plus grace (25 s
by default). Allow for the next successful listing (normally every 5 s), the ten-minute
wait from the last sighting and the next regular upload pass (30 s). Store outages and
membership recovery can delay this. An eligible database that stays open can start on that
pass even with no writes or reads, subject to staging capacity.

**Do not restart the last 0.7.2 node on 0.7.2.** The ten minutes apply only to nodes that
were already running 0.7.3 and saw the last older owner before it left. The last node you
upgrade, or the only node in a single-node cluster, can start merging within seconds of
opening a database. Rolling back to 0.7.2 after a merge or snapshot can remove the
covered originals and lose history needed for a point-in-time restore. If you are unsure,
stop before upgrading the last node and observe the others first.

When a node detects a returning older owner, it stops starting automatic merges and
snapshots. Work already in progress can finish, and published files remain.

**Within 0.7.2 to 0.7.17, and within 0.7.18, 0.7.19 and 0.7.20,** nodes restart and are replaced one at a time by the procedure below. A node that logs
`inter-node-generation-mismatch` at startup waits for incompatible members to leave or their heartbeats
to expire; `membership.interNodeGeneration` and `membership.generationMismatches` in the state endpoint
show it. Use the node and execution kernel from the same release. The node records a private protocol mismatch as `protocol-mismatch` and retires the incompatible process.
Peer protocol revisions 1 and 2 refuse each other before dispatch. Stateless placement can try a different node on the same revision. A Durable Object whose shard owner has the other revision is unavailable from that node until the upgrade restores compatible peers.

- **One node exits** when it receives `SIGTERM` (including `docker compose stop` and `systemctl stop`), `SIGINT`, or an authenticated drain request such as `coworkerd-apiserver tool drain --server http://<ingress> --wait`.
  Each starts maintenance. Readiness turns 503 and the node announces its exit. Other nodes stop placing calls on it at their next membership listing.
  Within `drainTimeoutMs` it waits for calls to finish, closes workerd and publishes outstanding Durable Object writes. A successor can take over each released shard immediately.
  If the lease or time runs out, successors use the normal recovery procedure for unreleased shards. The node writes usage, removes its heartbeat and drain marker, and exits. Its node ID remains reusable.
  A second SIGTERM exits immediately. Compose allows 45 seconds (`stop_grace_period`).
- **Upgrading nodes** uses the same maintenance procedure. Do it when neither the nodes nor the object store are busy, and [count the replaced processes](#count-the-replaced-processes) before each next node. Set `COWORKERD_VERSION` to the new version and pull the image (`docker compose pull node-1`), run `docker compose up -d node-1` to recreate one node, and wait for readiness before continuing to the next.
  Shards can move during the upgrade. This release offers no operator command for protected restart or permanent retirement.
  Remove the node from load balancing before stopping it. A single node has an outage.
  Ordinary WebSockets close and clients must reconnect. Route fresh work to healthy nodes.
  Retry a refused operation only when safe. A disconnect or `RESULT_UNCERTAIN` after dispatch
  can mean a committed write. Reconcile the result before issuing another write.
- Stop the node before changing its kernel, launcher or syscall allowlists. Install the complete
  package together and start the node on its original data directory. Confirm readiness and
  active membership before proceeding. To roll back, repeat with the complete previous release.
- **Version**: `coworkerd --version` (`coworkerd-apiserver --version` in the same format) prints the version, product source revision, full workerd fork commit and launcher SHA-256. The release JSON record includes the matching kernel archive tag and digest. The state endpoint reports the fork commit as `version.workerdCommit`.

### From 0.7.4 to 0.7.16, to 0.7.17

**Before starting 0.7.17**, remove the `rotation` block and all `COWORKERD_ROTATION_*` variables.
Retire scripts that call `coworkerd-apiserver tool rotate` (exit 2) or the authenticated
`POST /__coworkerd/rotate` and `GET /__coworkerd/rotation` endpoints (HTTP 410).
Keep the old package and configuration. If you set an explicit process memory budget, keep it
within the old per-process share for rollback. [Sizing and rollback](../releases/0.7.17.md)
includes examples.

Check Workers that catch `RangeError` from `WebAssembly.Memory.grow()`. With the fixed
process ceiling, an attempt to exceed the Worker's memory limit can end the invocation
with `503 MEMORY_LIMIT_EXCEEDED` before the fallback runs. See the
[Wasm upgrade note](../releases/0.7.17.md#upgrade-from-0716).

Keep the bucket and the node directories. Upgrade one node at a time, then the control plane. The format of the bucket and the
calls between nodes stay the same, so nodes of both versions work together during the upgrade.

**Since 0.7.13 files are removed from the bucket.** The owner of a database removes what a merge or a snapshot has replaced, also what
0.7.3 to 0.7.12 have left. For a D1 database it keeps seven days. What is removed is gone. If you want to keep the old files,
copy the bucket before the upgrade, with all nodes stopped. A node needs the permission to delete below `do/` and `alarm-wake/`.
The [permissions in section 3](#tenant-storage-permissions-in-07) include it. Without it the files stay, and the node logs
`removal-failed`. If you come from 0.7.13 or later, this does not concern you.

**Coming from 0.7.6 or older:** a node uses up to 5 GiB of its disk for code and static files, in `cache/` of its stack
directory, on the same disk as the databases. If the disk has less to spare, set `storage.cacheMaxBytes` before you start the
new version. A 0.7.6 node that you go back to does not use the directory.

The steps are those [from 0.7.3 to 0.7.4](#from-073-to-074). Read there what a stop of a node does to its objects, why neither
the nodes nor the object store should be busy, and the four conditions before you stop the next node. The commands with a
version in them are here.

**A node of 0.7.11 or later hands its shards over within seconds at a stop, also thousands of them. An older one does not.**
If you come from 0.7.10 or older, the nodes that stop during this upgrade are still the older ones, so what follows applies
once more. From 0.7.11 on the stops are short.

**On a cluster that has been in use for some time, writes can wait again after each node comes back,** up to 20 seconds in our
test, as long as the other nodes run a version before 0.7.12. It depends on how many files a node keeps about its databases.
Count them on every node:

```bash
sudo ls -U /var/lib/coworkerd/owner-records | wc -l
docker compose exec node-1 ls -U /var/lib/coworkerd/owner-records | wc -l        # with Compose
```

On a new cluster with some hundred files it does not show. The 20 seconds were with 47,000 on one node. With many thousands,
pause all requests to the cluster until the last node runs 0.7.17. No confirmed write is lost either way. If you come from 0.7.12 or later, this does not concern you.

**While a node of 0.7.10 or older stops, its objects and databases cannot be written until it has handed their shards over.** It does that
one after another, for at most `drainTimeoutMs`, 30 seconds by default. In our test one shard took about half a second, with
0.7.4 and with 0.7.5, where the store answered a request in 2 to 3 ms. The slower the store, the fewer shards are handed
over: in an earlier test with a slower store a node handed over 11 of 26 in the 30 seconds.

In our test a node with 52 shards stopped after 24.5 seconds, two nodes with 88 and 94 shards after the full 30 seconds.
At those two, 6 to 31 seconds passed for each object and database between the first write that failed and the next one
that was confirmed. A write to a Durable Object is refused with `DO_SHARD_WAITING` meanwhile and is not carried out. If
a Worker does not catch the error that D1 throws, its request ends with `RESULT_UNCERTAIN`, like [every request whose
Worker lets an error out](durable-objects.md#6-limits-and-quotas). In our test these were 98 of 2,500 writes, and none
of them had been carried out. No confirmed write was missing.

**With about a hundred shards or more on a node, or a store that is far away, pause all requests to the cluster before
you stop it.** It does not help to let the load balancer leave out only this node, because requests for its objects
still arrive at the others. Shards that are left at the limit wait until another node takes them over. In earlier tests
that took minutes, and with many waiting clients it did not end before the traffic was paused
([#1020](https://github.com/coworkerd/coworkerd/issues/1020), [how to do
it](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/releases/0.7.3-full.md#every-stop-of-a-node-takes-its-objects-away-for-a-time)).
A node reads `drainTimeoutMs` only at its start, so a higher value does not help the stop that you need to set it.

**If objects or databases take no writes for more than a minute, do not stop half way.** Objects answer `DO_SHARD_WAITING`
or `STORAGE_UNAVAILABLE` then, and requests that write to a D1 database end with `RESULT_UNCERTAIN`. A node of 0.7.4 can
have got into this state before the upgrade, when the store was away or its machine stood still for some seconds. It does
not end by itself ([#1136](https://github.com/coworkerd/coworkerd/issues/1136)). Up to 0.7.6 it can also concern a
single object whose process ended in the middle of a commit ([#1143](https://github.com/coworkerd/coworkerd/issues/1143)). Only the node that owns the shards logs it.
On each node:

```bash
sudo journalctl -u coworkerd --since "-2 min" | grep -c -e "changing shard partners" -e "cannot install the selected database"
docker compose logs --since 2m node-1 | grep -c -e "changing shard partners" -e "cannot install the selected database"        # with Compose
```

Upgrade the node with a number that is not 0 next, also when the four conditions are not all true because of these shards.
In our tests the writes came back 13 to 43 seconds after the restart began. These lines can stand in the log for a
moment in any upgrade. They matter when they go on.

**Under systemd:**

1. **Lay the new files beside the old ones** on every node. On arm64 the package ends in `arm64`:

   ```bash
   tar -xzf coworkerd-0.7.17-linux-amd64.tar.gz
   sudo rm -rf /opt/coworkerd/bin.new
   sudo cp -a coworkerd-0.7.17-linux-amd64/bin /opt/coworkerd/bin.new
   sudo chown -R root:root /opt/coworkerd/bin.new
   ```

2. **Move the `bin.before` of the last upgrade away.** Otherwise the exchange stops and changes nothing. If there is none, go
   on:

   ```bash
   /opt/coworkerd/bin.before/coworkerd --version | head -n 1        # the version before 0.7.4
   sudo mv -T /opt/coworkerd/bin.before /opt/coworkerd/bin.older
   ```

3. **Upgrade the nodes** with steps 2 to 4 of [Nodes under systemd](#nodes-under-systemd), unchanged. Where a message says
   `Go back to 0.7.3`, it means 0.7.4 here.
4. **Upgrade the control plane after the last node.** If it runs with Compose, see step 4 under
   "With Compose". On the machine of a node, restart it as in step 5 there. On a machine of its own, do steps 1 and 2 here,
   and then:

   ```bash
   sudo sh -c '
     cd /opt/coworkerd || exit 1
     [ -d bin ] || { echo "STOPPED, nothing changed: there is no bin. An exchange was interrupted. Go back to the version before."; exit 1; }
     [ -d bin.new ] || { echo "STOPPED, nothing changed: there is no bin.new. Exchanged already, or step 1 is missing. If $1 does not run: systemctl reset-failed $1; systemctl start $1"; exit 1; }
     [ ! -e bin.before ] || { echo "STOPPED, nothing changed: there is a bin.before already."; exit 1; }
     systemctl stop $1 && mv -T bin bin.before && mv -T bin.new bin &&
       { systemctl reset-failed $1 2>/dev/null; systemctl start $1; } && echo "exchanged, $1 started"
   ' sh coworkerd-apiserver
   curl http://127.0.0.1:8940/__coworkerd/ready        # repeat it until it prints {"ready":true}
   ```

5. **Look at the versions** with step 6 there. Every line has to say 0.7.17.

**With Compose,** in the directory of your installation:

1. **Print the state of all nodes** with step 2 of [Nodes with Compose](#nodes-with-compose).
2. **Upgrade one node.** Set `COWORKERD_VERSION=0.7.17` in `.env`. Save the log, load the image and look at what Compose would
   do:

   ```bash
   n=node-1
   docker compose logs --no-color ${n:?} > ${n:?}-$(date +%Y%m%d-%H%M%S).log
   docker compose pull ${n:?}
   docker compose --dry-run up -d ${n:?}
   ```

   Go on only if the line of the container `storage` says `Running`:

   ```bash
   docker compose up -d ${n:?}
   ```

3. **Repeat the command of step 1 until the four conditions are true.** Then do step 2 with `n=node-2` in its first line, wait
   again, and do it with `n=node-3`.
4. **Upgrade the control plane after the last node:**

   ```bash
   docker compose pull apiserver
   docker compose --dry-run up -d apiserver
   ```

   Go on only if the line of the container `storage` says `Running`:

   ```bash
   docker compose up -d apiserver
   docker compose ps apiserver        # repeat it until it says (healthy)
   ```

5. **Look at the versions** with step 6 of [Nodes with Compose](#nodes-with-compose). Every line has to say 0.7.17 and end with
   `ok`.

**From 0.7.4 there is no switch for the whole of the behavior that came with 0.7.5.** `durableObjects.partnerGrants: false` in
the configuration file of a node only makes this node, as a partner, check every write in the store before it takes it, as
in 0.7.4 ([how a partner checks a write](durable-objects.md#how-a-partner-checks-a-write)). With Compose this needs a
configuration file of your own (`COWORKERD_CONFIG`). What a node keeps in memory about owners, namespaces and host names has no
setting.

**In the first minutes after the upgrade from 0.7.10 or older the nodes tidy up.** Every shard that was ever used and that nobody
uses now loses its old entries in the bucket, once. In a test with 1,400 such shards that was about 120,000 requests to the
store in two and a half minutes, beside the normal work. It needs no action.

**If you come from 0.7.11 or older,** the nodes go on asking the store by the clock until the control plane is upgraded too.

**Going back to 0.7.16, 0.7.15, 0.7.14, 0.7.13 or 0.7.12** works like the upgrade, one node at a time, with that version in the commands. 0.7.13 and
0.7.12 can refuse a database that 0.7.14 and later open, see the [0.7.14 release notes](https://github.com/coworkerd/coworkerd/blob/v0.7.17/docs/releases/0.7.14.md).

**There is no way back to 0.7.8 or older.** Do not start such a version on the directory of a node that has run 0.7.9 or later.
It can refuse to start, with `gap in local owner history` or another error about its records, or start and not open some
databases. If it happened, stop it and start 0.7.17 on the same directory again. If you need to be sure first, try 0.7.17 on a
test cluster.

### From 0.7.3 to 0.7.4

**Do not upgrade yet if your nodes reach the internet through a NAT64 translator with a /64 prefix inside
`64:ff9b:1::/48`,** or with a /96 prefix there whose fifth or sixth group is not zero, such as `64:ff9b:1:a:b:c::/96`.
0.7.4 refuses public addresses there that 0.7.3 let pass, with some prefixes all of them, also for `fetch()`. The usual
prefix `64:ff9b::/96` is not concerned.

Keep the bucket and the node directories. Upgrade one node at a time, then the control plane. The format of the bucket and
the calls between nodes do not change, so nodes of both versions can be in one cluster during the upgrade. That is what the
code of both versions says. What was measured stands on the
[release page](https://github.com/coworkerd/coworkerd/releases/tag/v0.7.4).

Every stop of a node takes its objects away until another node has their shards. The 0.7.3 guide says [how long that
took and what to do when a stop gets stuck](https://github.com/coworkerd/coworkerd/blob/v0.7.3/docs/releases/0.7.3-full.md#every-stop-of-a-node-takes-its-objects-away-for-a-time).

**A write that ended with an uncertain result or without an answer may have been stored.** Requests to the objects of a node
fail while it is replaced, writes too. In one upgrade under heavy load, 4,478 of 8,452 writes without a confirmation were in
fact there. So make such writes safe to repeat, for example with an idempotency key. Reading first is not enough, because
the write can still arrive after the read. A refusal with `dispatched: false` was not started and may be tried again at once
([error codes](errors.md)).

**Upgrade when neither the nodes nor the object store are busy.** Look at the CPU of both first. This holds for every rolling
restart, not only for this version. When writes are confirmed too slowly, a node can replace the process of all its Durable
Objects again and again, about every 25 seconds ([#1001](https://github.com/coworkerd/coworkerd/issues/1001)). 0.7.3 does the
same. In two equal upgrades on quiet machines this did not happen, and more than 95 % of the writes were confirmed again in
the first minute after the last node was replaced. On a machine that was full with other work, the writes came back only when
the traffic stopped, after 14 minutes. Stopping the write traffic for a minute ends it. How far one would have to lower it,
nobody has measured. [Below](#count-the-replaced-processes) is how to see it.

**Check the present configuration with 0.7.4 before you stop anything.** 0.7.4 does not start with a wrong entry in the list
of cluster addresses. On 0.7.3 that is `egress.clusterAddresses` in the configuration file. The image writes the file itself
and puts `COWORKERD_CONTROL_ADDRESS` there. The variable `COWORKERD_EGRESS_CLUSTER_ADDRESSES` is new in 0.7.4. [How to write
an entry](#the-clusters-own-addresses) is in section 11.

**Two kinds of entries worked in 0.7.3 and stop the start of 0.7.4,** so they can stop a cluster that worked well:

- **A host with a wrong port:** `node2.example:89340`, `node2.example:` or `10.0.0.5:`. 0.7.3 used the host and ignored the
  port.
- **A name whose last part is a number:** `storage.01` or `rack.7:9000`, which is possible in a hosts file. List its address
  instead.

A range such as `10.0.0.1-10.0.0.9`, an incomplete address such as `10.0.0`, and `https://NAME` stop the start too. They
protected nothing in 0.7.3. The check of step 1 finds all of them before anything is stopped.

Step 1 does this while the node goes on running. The check opens no port, takes no lock and leaves the node's directory
alone. In the bucket it writes one small object below `members/<nodeId>/probe/` and removes it again. The last line has to
end with `"ok":true`. If it does not, the line with `"ok":false` gives the reason. For a bad entry it is:

```text
[check] {"check":"egress","ok":false,"reason":"the entry \"node2.example:89340\" of egress.clusterAddresses or COWORKERD_EGRESS_CLUSTER_ADDRESSES is not valid: \"89340\" is no port from 1 to 65535; write the host alone or HOST:PORT: node2.example"}
```

It names one entry at a time, so run the check again after each correction. The end of the line depends on the entry:

| Entry | The end of the line |
| --- | --- |
| `node2.example:89340` | `"89340" is no port from 1 to 65535; write the host alone or HOST:PORT: node2.example` |
| `node2.example:`, `10.0.0.5:` | `"" is no port from 1 to 65535; write the host alone or HOST:PORT:` and the host |
| `storage.01`, `rack.7:9000`, `10.0.0.1-10.0.0.9`, `10.0.0` | `it is neither an address nor a name; write every address as an entry of its own, or a network such as 10.0.0.0/24` |
| `https://cp.example.com` | `it is a URL; write the host alone: cp.example.com` |
| `10.1.0.0/33` | `it is no network; write ADDRESS/BITS, such as 10.0.0.0/24` |

**Before you stop the next node,** all four conditions have to be true:

- The node that you just started is a member and answers.
- Every node that stays, also the one that you just started, has been up for at least one minute.
- `shortfalls` is 0 on every node.
- The sum of the shards over all nodes is back near its value before the stop.

Then [count the replaced processes](#count-the-replaced-processes).

The command that prints the state says `no state from` a node that is down or still starting, or when the token is wrong. If
that lasts longer than a minute, look at the end of the log of that node: `sudo journalctl -u coworkerd -n 20`, or
`docker compose logs --tail 20 node-1`.

**A node under systemd that stays `failed`:** with a mistake in its configuration it fails five times quickly, and then
systemd does not start it any more (`Start request repeated too quickly`). Correct the file, then:

```bash
sudo systemctl reset-failed coworkerd
sudo systemctl start coworkerd
```

#### Count the replaced processes

Do this on every node before you stop the next one, in every rolling restart. The command counts how often the node has
replaced the process of its Durable Objects in the last two minutes because an object was stuck. That happens when a write is
confirmed too slowly. A node of 0.7.10 or later does not do this any more, so the count is for the nodes that still run an
older version. A deployment can cause it once too, when an object does not let go of its old version, so do not deploy
meanwhile.

Under systemd, on the machine of each node:

```bash
sudo journalctl -u coworkerd --since "2 minutes ago" | grep -c '"event":"start".*"reason":"object-definition-drain"'
```

With Compose:

```bash
for n in node-1 node-2 node-3; do
  echo "$n $(docker compose logs --no-color --since 2m $n | grep -c '"event":"start".*"reason":"object-definition-drain"')"
done
```

- **0 or 1** is fine. Go on.
- **2 or more:** count again after a minute. If the number does not fall, **stop here and do not replace the next node.** Stop
  the write traffic for a minute. In our test it ended at once. The number covers two minutes, so it falls a little later. Go
  on when it is 0 or 1 on every node.

In a rolling upgrade without trouble there were none at all. In the one that got stuck there were about five in two minutes on
each busy node. No confirmed write was lost there.

#### Nodes under systemd

1. **Check the configuration of every node.** Lay the new files beside the old ones and run the check of the new version with
   the environment of the unit. On arm64 the package ends in `arm64`:

   ```bash
   tar -xzf coworkerd-0.7.4-linux-amd64.tar.gz
   sudo rm -rf /opt/coworkerd/bin.new
   sudo cp -a coworkerd-0.7.4-linux-amd64/bin /opt/coworkerd/bin.new
   sudo chown -R root:root /opt/coworkerd/bin.new
   sudo systemd-run --quiet --pipe --wait --collect --uid=coworkerd --gid=coworkerd \
     -p EnvironmentFile=/etc/coworkerd/env sh -c \
     'exec /opt/coworkerd/bin.new/coworkerd check --config /etc/coworkerd/config.json 2>/dev/null' | grep '^\[check\]'
   ```

   If your unit sets variables with `Environment=`, add each with `-p Environment=NAME=VALUE`. If `sandbox.mode` is
   `launcher` and your host needs the AppArmor profile of section 4, the line `sandbox` can fail here, because the profile
   names the launcher in `bin`. The other lines still count.
2. **Print the state of all nodes** and write down the sum of the shards. Put in the address of each node,
   and your port if you changed it:

   ```bash
   TOKEN=$(sudo sed -n 's/^COWORKERD_MANAGEMENT_TOKEN=//p' /etc/coworkerd/env)
   for a in NODE-1:8930 NODE-2:8930 NODE-3:8930; do
     curl -s -m 5 -H @- http://$a/__coworkerd/state <<< "Authorization: Bearer $TOKEN" \
       | python3 -c 'import json,sys,time; s=json.load(sys.stdin); print(s["nodeId"], "| up", int(time.time()-s["server"]["startedAtUnixMs"]/1000), "s | members", len(s["membership"]["members"]), "| shards", s["durableShards"]["held"]["count"], "| shortfalls", len(s["durableLog"]["data"]["shortfalls"]))' 2>/dev/null \
       || echo "no state from $a"
   done
   ```

3. **Upgrade one node.** This stops it, exchanges the whole `bin` and starts it. The node, its kernel, the launcher and the
   system call allowlist belong together. The old files stay in `bin.before`:

   ```bash
   sudo sh -c '
     cd /opt/coworkerd || exit 1
     [ -d bin ] || { echo "STOPPED, nothing changed: there is no bin. An exchange was interrupted. Go back to 0.7.3."; exit 1; }
     [ -d bin.new ] || { echo "STOPPED, nothing changed: there is no bin.new. Exchanged already, or step 1 is missing. If $1 does not run: systemctl reset-failed $1; systemctl start $1"; exit 1; }
     [ ! -e bin.before ] || { echo "STOPPED, nothing changed: there is a bin.before already."; exit 1; }
     systemctl stop $1 && mv -T bin bin.before && mv -T bin.new bin &&
       { systemctl reset-failed $1 2>/dev/null; systemctl start $1; } && echo "exchanged, $1 started"
   ' sh coworkerd
   curl http://127.0.0.1:8930/__coworkerd/ready        # repeat it until it prints ready
   ```

   The line `exchanged, coworkerd started` only says that systemd started the program. The node is up when the next command
   prints `ready`. **If the node does not start, do not repeat this block. Go back as described [below](#going-back-to-073).** If a
   `bin.before` is left from an earlier upgrade, look at it with `/opt/coworkerd/bin.before/coworkerd --version` and move it
   away first.
4. **Repeat the command of step 2 until the four conditions are true.** Then go on with the next node.
5. **Upgrade the control plane after the last node.** If it runs with Compose, see step 5 there. The unit is
   `coworkerd-apiserver` here, as in section 4. If yours has another name, put it in.
   - **On the machine of a node,** its files are new already, but the old program goes on running until you restart it:

     ```bash
     sudo systemctl reset-failed coworkerd-apiserver
     sudo systemctl restart coworkerd-apiserver
     ```

   - **On a machine of its own,** exchange `bin` there. On arm64 the package ends in `arm64`:

     ```bash
     tar -xzf coworkerd-0.7.4-linux-amd64.tar.gz
     sudo rm -rf /opt/coworkerd/bin.new
     sudo cp -a coworkerd-0.7.4-linux-amd64/bin /opt/coworkerd/bin.new
     sudo chown -R root:root /opt/coworkerd/bin.new
     sudo sh -c '
       cd /opt/coworkerd || exit 1
       [ -d bin ] || { echo "STOPPED, nothing changed: there is no bin. An exchange was interrupted. Go back to 0.7.3."; exit 1; }
       [ -d bin.new ] || { echo "STOPPED, nothing changed: there is no bin.new. Exchanged already, or step 1 is missing. If $1 does not run: systemctl reset-failed $1; systemctl start $1"; exit 1; }
       [ ! -e bin.before ] || { echo "STOPPED, nothing changed: there is a bin.before already."; exit 1; }
       systemctl stop $1 && mv -T bin bin.before && mv -T bin.new bin &&
         { systemctl reset-failed $1 2>/dev/null; systemctl start $1; } && echo "exchanged, $1 started"
     ' sh coworkerd-apiserver
     curl http://127.0.0.1:8940/__coworkerd/ready        # repeat it until it prints {"ready":true}
     ```

6. **Make sure that every node runs 0.7.4:**

   ```bash
   TOKEN=$(sudo sed -n 's/^COWORKERD_MANAGEMENT_TOKEN=//p' /etc/coworkerd/env)
   for a in NODE-1:8930 NODE-2:8930 NODE-3:8930; do
     curl -s -m 5 -H @- http://$a/__coworkerd/state <<< "Authorization: Bearer $TOKEN" \
       | python3 -c 'import json,sys; s=json.load(sys.stdin); v=s["version"]; print(s["nodeId"], "| version", v["server"], "| source", v["source"])' 2>/dev/null \
       || echo "no state from $a"
   done
   ```

   On the machine of the control plane, the version of the program that really runs:

   ```bash
   sudo -u coworkerd /proc/$(systemctl show -p MainPID --value coworkerd-apiserver)/exe --version | head -n 2
   ```

#### Nodes with Compose

Stand in the directory of your installation, with your `.env` in it, not in the directory of the new package. Leave the
Compose file as it is. Put your ports into the commands if you changed them.

1. **Check the configuration of every node** with the new image, while the nodes run. This changes nothing in `.env`, and
   Docker loads the new image if it is not there yet. Compose also prints lines about a container that it makes for the check
   and removes again:

   ```bash
   for n in node-1 node-2 node-3; do
     COWORKERD_VERSION=0.7.4 docker compose run --rm --no-deps -T $n sh -c '
       export COWORKERD_MANAGEMENT_TOKEN=${COWORKERD_MANAGEMENT_TOKEN:-$(cat /var/lib/coworkerd-secrets/management-token)}
       exec coworkerd check --config ${COWORKERD_CONFIG:-/var/lib/coworkerd/config.json} 2>/dev/null' </dev/null | grep '^\[check\]'
   done
   ```

2. **Print the state of all nodes** and write down the sum of the shards:

   ```bash
   TOKEN=$(docker compose run --rm tool token </dev/null)
   for p in 18080 18081 18082; do
     curl -s -m 5 -H @- http://127.0.0.1:$p/__coworkerd/state <<< "Authorization: Bearer $TOKEN" \
       | python3 -c 'import json,sys,time; s=json.load(sys.stdin); print(s["nodeId"], "| up", int(time.time()-s["server"]["startedAtUnixMs"]/1000), "s | members", len(s["membership"]["members"]), "| shards", s["durableShards"]["held"]["count"], "| shortfalls", len(s["durableLog"]["data"]["shortfalls"]))' 2>/dev/null \
       || echo "no state from port $p"
   done
   ```

3. **Upgrade one node.** Set `COWORKERD_VERSION=0.7.4` in `.env`. If you have no `.env`, make one with this one line. Save
   the log, which goes away with the old container, load the image and look at what Compose would do:

   ```bash
   docker compose logs --no-color node-1 > node-1-before-0.7.4.log
   docker compose pull node-1
   docker compose --dry-run up -d node-1
   ```

   Go on only if the line of the container `storage` says `Running`. If it says `Recreate` or `Creating`, you are in the
   wrong directory. `Recreate` for `secrets`, `init` and the node itself is right: their volumes stay. Always name the node:

   ```bash
   docker compose up -d node-1
   ```

4. **Repeat the command of step 2 until the four conditions are true.** Then the same for `node-2`:

   ```bash
   docker compose logs --no-color node-2 > node-2-before-0.7.4.log
   docker compose pull node-2
   docker compose --dry-run up -d node-2
   ```

   Go on only if the line of the container `storage` says `Running`:

   ```bash
   docker compose up -d node-2
   ```

   Wait for the four conditions again. Then `node-3`:

   ```bash
   docker compose logs --no-color node-3 > node-3-before-0.7.4.log
   docker compose pull node-3
   docker compose --dry-run up -d node-3
   ```

   Go on only if the line of the container `storage` says `Running`:

   ```bash
   docker compose up -d node-3
   ```

   And wait for the four conditions once more.
5. **Upgrade the control plane after the last node.** Set `COWORKERD_VERSION=0.7.4` in `.env` if it is not there yet. The
   first command loads the image, which is not there yet if your nodes run under systemd. Go on after the second only if the
   line of `storage` says `Running`:

   ```bash
   docker compose pull apiserver
   docker compose --dry-run up -d apiserver
   docker compose up -d apiserver
   docker compose ps apiserver        # repeat it until it says (healthy)
   ```

6. **Make sure that every node runs 0.7.4.** Every line has to end with `ok`:

   ```bash
   NEW=$(docker compose run --rm tool version </dev/null | sed -n 's/^source //p')
   for n in node-1 node-2 node-3; do
     docker compose exec -T $n coworkerd --version </dev/null \
       | awk -v n=$n -v new="$NEW" 'NR==1{v=$2} NR==2{print n, "| version", v, "| source", $2, ($2==new ? "| ok" : "| <== NOT the version that your .env names")}'
   done
   ```

   And the control plane:

   ```bash
   docker compose exec -T apiserver coworkerd-apiserver --version </dev/null | head -n 2
   ```

#### Opening TCP ports

**Do this only when every node and the control plane run 0.7.4 or later.** Until then a connection works on the upgraded nodes and
fails on the others. 0.7.3 does not start, neither the node nor the control plane, when its configuration file has one of
the new `egress.tcp...` settings. The error is `Unknown field; field.getName() = tcpPrivatePorts`, with the name of the
setting. [Outbound TCP](#outbound-tcp) in section 11 says what to list first.

Check the new settings before you restart the first node, with the command below. The line `egress` shows both port lists, or
what is wrong with them. It does not show the list of cluster addresses.

- **Under systemd,** add the settings to `/etc/coworkerd/config.json` on every node, for example
  `"egress": {"tcpPrivatePorts": ["5432"]}`. If there is an `egress` block, add them to it. Check them on each
  node:

  ```bash
  sudo systemd-run --quiet --pipe --wait --collect --uid=coworkerd --gid=coworkerd \
    -p EnvironmentFile=/etc/coworkerd/env sh -c \
    'exec /opt/coworkerd/bin/coworkerd check --config /etc/coworkerd/config.json 2>/dev/null' | grep '^\[check\]'
  ```

  Then restart one node at a time, with the four conditions between two nodes:

  ```bash
  sudo systemctl reset-failed coworkerd
  sudo systemctl restart coworkerd
  # Repeat this one until it prints a line. It reads only the log since this start:
  sudo journalctl _SYSTEMD_INVOCATION_ID=$(systemctl show -p InvocationID --value coworkerd) | grep '\[egress\].*"event":"ready"'
  ```

- **With Compose,** your own Compose file has to pass the variables on. Add these lines to `x-node-environment`, and to the
  file of a node that you added yourself. Indent them like the lines beside them:

  ```yaml
    COWORKERD_EGRESS_TCP_PUBLIC_PORTS: ${COWORKERD_EGRESS_TCP_PUBLIC_PORTS:-}
    COWORKERD_EGRESS_TCP_PRIVATE_PORTS: ${COWORKERD_EGRESS_TCP_PRIVATE_PORTS:-}
    COWORKERD_EGRESS_CLUSTER_ADDRESSES: ${COWORKERD_EGRESS_CLUSTER_ADDRESSES:-}
  ```

  Set the variables in `.env`, and check them:

  ```bash
  for n in node-1 node-2 node-3; do
    docker compose run --rm --no-deps -T $n sh -c '
      export COWORKERD_MANAGEMENT_TOKEN=${COWORKERD_MANAGEMENT_TOKEN:-$(cat /var/lib/coworkerd-secrets/management-token)}
      exec coworkerd check --config ${COWORKERD_CONFIG:-/var/lib/coworkerd/config.json} 2>/dev/null' </dev/null | grep '^\[check\]'
  done
  ```

  Then recreate one node at a time, with the four conditions between two nodes. First `node-1`:

  ```bash
  docker compose up -d node-1
  # Repeat this one until it prints a line:
  docker compose logs --no-color node-1 | grep '\[egress\].*"event":"ready"'
  ```

  Then `node-2`:

  ```bash
  docker compose up -d node-2
  # Repeat this one until it prints a line:
  docker compose logs --no-color node-2 | grep '\[egress\].*"event":"ready"'
  ```

  Then `node-3`:

  ```bash
  docker compose up -d node-3
  # Repeat this one until it prints a line:
  docker compose logs --no-color node-3 | grep '\[egress\].*"event":"ready"'
  ```

  The first command has to say `Recreated` for the node. If it says `Running`, the lines are missing or in the wrong place.

**This line of the log shows what the node really uses,** for example `"tcpPrivatePorts":"5432"`. `clusterRanges` is the
number of addresses and networks in your list of cluster addresses. Names are not in this number.

**A private port also needs the grant of the tenant.** The grant opens more than this port: `fetch()` of the tenant then
reaches private addresses on every port, and public ones too, also with `egress.defaultPolicy` set to `deny`. Note which
tenants you give it to. The administrator gives it, here with the credential in `~/.cowctl/admin` as in the
[quickstart](quickstart.md):

```bash
COWCTL_TOKEN=$(cat ~/.cowctl/admin) cowctl tenant update TENANT --private-network
```

#### Going back to 0.7.3

**First correct the configuration files** of the nodes and of the control plane. 0.7.3 does not start otherwise:

- Remove every `egress.tcp...` setting, from both.
- In `egress.clusterAddresses` of a node, write an IPv6 address without brackets and port: `fd00::5` in place of
  `[fd00::5]:8934`.

**The environment variables can stay, but 0.7.3 does not read them.** Addresses that stand only in
`COWORKERD_EGRESS_CLUSTER_ADDRESSES` are not protected there: put them into `egress.clusterAddresses` of the file. With
Compose and no configuration file of your own (`COWORKERD_CONFIG`), 0.7.3 has no place for them, so this protection does not
exist there.

**Take back a grant that you gave only for a TCP port.** It stays after you go back, and on 0.7.3 it still opens private
addresses for `fetch()`:

```bash
COWCTL_TOKEN=$(cat ~/.cowctl/admin) cowctl tenant update TENANT --no-private-network
```

New calls are refused within seconds. Calls, WebSockets and Durable Objects that are already running keep the grant for
`fetch()` until their node restarts, which the next steps do.

A node refuses `connect()` again as soon as it runs 0.7.3. Go one node at a time, with the four conditions between two nodes,
then the control plane.

**Under systemd** the old files are in `bin.before`.

1. **Check the configuration of every node with 0.7.3.** This shows whether something is left that 0.7.3 does not take. The
   last line has to end with `"ok":true`:

   ```bash
   sudo systemd-run --quiet --pipe --wait --collect --uid=coworkerd --gid=coworkerd \
     -p EnvironmentFile=/etc/coworkerd/env sh -c \
     'exec /opt/coworkerd/bin.before/coworkerd check --config /etc/coworkerd/config.json 2>/dev/null' | grep '^\[check\]'
   ```

2. **Put the old files back on one node.** This also puts right an exchange that was interrupted:

   ```bash
   sudo sh -c '
     cd /opt/coworkerd || exit 1
     [ -d bin.before ] || { echo "STOPPED, nothing changed: there is no bin.before. If $1 does not run: systemctl reset-failed $1; systemctl start $1"; exit 1; }
     systemctl stop $1 && { [ ! -d bin ] || { rm -rf bin.new && mv -T bin bin.new; }; } && mv -T bin.before bin &&
       { systemctl reset-failed $1 2>/dev/null; systemctl start $1; } && echo "the old files are back, $1 started"
   ' sh coworkerd
   curl http://127.0.0.1:8930/__coworkerd/ready        # repeat it until it prints ready
   ```

   Wait for the four conditions, then do the same on the next node.
3. **The control plane after the last node.** On the machine of a node, its files went back with those of the node:

   ```bash
   sudo systemctl reset-failed coworkerd-apiserver
   sudo systemctl restart coworkerd-apiserver
   ```

   On a machine of its own:

   ```bash
   sudo sh -c '
     cd /opt/coworkerd || exit 1
     [ -d bin.before ] || { echo "STOPPED, nothing changed: there is no bin.before. If $1 does not run: systemctl reset-failed $1; systemctl start $1"; exit 1; }
     systemctl stop $1 && { [ ! -d bin ] || { rm -rf bin.new && mv -T bin bin.new; }; } && mv -T bin.before bin &&
       { systemctl reset-failed $1 2>/dev/null; systemctl start $1; } && echo "the old files are back, $1 started"
   ' sh coworkerd-apiserver
   curl http://127.0.0.1:8940/__coworkerd/ready        # repeat it until it prints {"ready":true}
   ```

**With Compose,** in the directory of your installation:

1. **Check the configuration of every node with 0.7.3.** The last line of each node has to end with `"ok":true`:

   ```bash
   for n in node-1 node-2 node-3; do
     COWORKERD_VERSION=0.7.3 docker compose run --rm --no-deps -T $n sh -c '
       export COWORKERD_MANAGEMENT_TOKEN=${COWORKERD_MANAGEMENT_TOKEN:-$(cat /var/lib/coworkerd-secrets/management-token)}
       exec coworkerd check --config ${COWORKERD_CONFIG:-/var/lib/coworkerd/config.json} 2>/dev/null' </dev/null | grep '^\[check\]'
   done
   ```

2. **Go back with one node.** Set `COWORKERD_VERSION=0.7.3` in `.env`. The log goes to a file of another name, so that it does
   not replace the one from before the upgrade:

   ```bash
   docker compose logs --no-color node-1 > node-1-0.7.4.log
   docker compose --dry-run up -d node-1
   ```

   Go on only if the line of the container `storage` says `Running`:

   ```bash
   docker compose up -d node-1
   ```

   Wait for the four conditions. Then `node-2`:

   ```bash
   docker compose logs --no-color node-2 > node-2-0.7.4.log
   docker compose --dry-run up -d node-2
   ```

   Go on only if the line of the container `storage` says `Running`:

   ```bash
   docker compose up -d node-2
   ```

   Wait for the four conditions. Then `node-3`:

   ```bash
   docker compose logs --no-color node-3 > node-3-0.7.4.log
   docker compose --dry-run up -d node-3
   ```

   Go on only if the line of the container `storage` says `Running`:

   ```bash
   docker compose up -d node-3
   ```

3. **The control plane after the last node.** Go on after the first command only if the line of `storage` says `Running`:

   ```bash
   docker compose --dry-run up -d apiserver
   docker compose up -d apiserver
   docker compose ps apiserver        # repeat it until it says (healthy)
   ```

**At the end,** the commands of step 6 of the upgrade show the versions here too, unchanged.

### Recovery limits

What a takeover waits for, what a restarted node may reuse and what it rebuilds are in
[Durable Object storage in 0.7](#durable-object-storage-in-07).

## 10. Troubleshooting

**Light requests intermittently get `CPU_LIMIT_EXCEEDED`, probes are overdue, or node logs have gaps.** Read
`GET /__coworkerd/state` with the management token and inspect `host`, then run `coworkerd check host 3072` on the
same guest. Match `host.lastStallAtUnixMs` and `[host-check]`'s `observedAtUnixMs` to the affected requests. A slow
chunk's `systemMs` close to its `wallMs` is consistent with the host first-touch stalls we measured; a long wall time
with little CPU can instead be a scheduling or explicit process pause. These measurements identify evidence, not a
universal diagnosis. Check the host's reclaim/reservation policy with its operator (section 1); do not solve this by
raising tenants' CPU limits. The periodic check uses its own process, releases each sample, and skips a round under node memory pressure. It logs its first outcome even when disabled, and later only rounds with chunks at least 20 ms.

For a tenant that exhausts memory, the process may be ended by the watchdog or may crash itself with a V8 OOM.
`[process-kill]` and `[process-memory-crash]` can identify the same culprit; both carry the full `inFlight` list,
including other tenants' affected calls. An empty list is `[]`; `dispatched` distinguishes calls already sent.


| Symptom | Cause and remedy |
| --- | --- |
| `up --wait` reports `init` failed | `docker compose logs init`: object storage did not pass the self-check within two minutes (for example a full disk, this machine's clock against the store's `Date`, or a bucket of 0.7.0 or 0.7.1, section 9), or the cluster's marker could not be written. Preserve the volumes while investigating. For 0.7 follow [setup recovery](#fresh-setup-for-07) |
| The control plane refuses to start with `set control.adminCredential or COWORKERD_ADMIN_CREDENTIAL` | No admin credential: compose's `secrets` step generates it; on bare metal see "The control plane" in section 4 |
| `cowctl` reports `UNAUTHORIZED` / `FORBIDDEN` | The credential is wrong, revoked or expired / its scope is not enough (a tenant credential acts only on its own tenant; `tenant` (except reading its own record), `credential create` and `credential list`, `node` and `usage --all` need the admin credential), see [error codes](errors.md) |
| A node or the control plane refuses to start on its bucket | The bucket has no `cluster/bucket` yet, holds a 0.6 marker, belongs to another cluster, or was created by 0.7.0 or 0.7.1 (bucket format 1: `unbound node`, `cannot join control bucket`): compose's `init` writes the marker; on bare metal follow [fresh setup](#fresh-setup-for-07). A bucket of 0.6, 0.7.0 or 0.7.1 needs a new bucket (section 9) |
| A node refuses to start: `node data directory belongs to another cluster` | The node's data directory was made for another cluster, for example by 0.7.0 or 0.7.1. Give the node a new, empty directory (section 9); the old one is left unchanged |
| A running node drains with `durable-root-changed` and exits with code 3 | Two full reads confirmed a change to a recognized Durable Object format after startup. This check also applies to nodes using store-backed deployment with Durable Objects disabled. Restart with a node release that supports the bucket's current format. Nodes recheck on the membership heartbeat interval and before taking ownership or publishing recovery history. If the marker cannot be read, those operations can be retried after the store recovers. |
| A node refuses to start: `old-format Durable Object files without a format marker` | Use a new local data directory. An empty `<stack>/do/` is initialized automatically; existing unmarked files are never migrated or removed. |
| `init`'s contract line or `check storage` reports `"conditionalPutAtomic":false` | The store's create-if-absent does not hold under concurrency (observed on SeaweedFS 3.97). Use a verified store, such as the pinned 4.48. Otherwise serialize every desired-state write externally, including concurrent requests to a single API server, maintenance and tools. Durable Objects are unavailable |
| The storage check fails at `concurrency` | Inspect `concurrency.errors` for the create or read-back phase and its HTTP status, S3 code or request category. Even a round with one winner per key can have failed requests |
| A node refuses to start: `membership refuses to start: clock skew` | This machine's clock is more than `membership.clockSkewToleranceMs` (2 s) from the store's `Date`; the reason says by how much and which store. Install NTP |
| `DO_OWNER_EXPIRED` while readiness is green | The node lost its storage-backed membership lease. Restore storage readability and writes (including free space); nodes re-register automatically. If the owner lost its lease, the successor opens the shard only after the partners of the last term have finished it (or a release or permanent retirement removes that need); until then requests get `503 DO_SHARD_WAITING` and the node's state endpoint names the missing partners. See [Durable Object storage in 0.7](#durable-object-storage-in-07) |
| A node refuses to start: `membership.livenessGraceMs must be greater than membership.heartbeatIntervalMs + 2150 ms` | Since 0.7.3 the minimum grace is the heartbeat interval plus 2,151 ms. For an interval of 1,000 ms the message gives 3,151 ms as the minimum. The defaults (15 s, 5 s, 10 s) are fine. Before upgrading, raise the grace (or shorten the interval) on every node and on the control plane to the same values -- all nodes and the control plane use one TTL, interval and grace -- then upgrade. The control plane is not refused (it holds no lease). The value is never changed for you |
| A node refuses to start: `the entry "..." of egress.clusterAddresses or COWORKERD_EGRESS_CLUSTER_ADDRESSES is not valid` | Since 0.7.4 a wrong entry stops the start: a host with a wrong port, a name whose last part is a number, a URL, a range, an incomplete address. The end of the message says what to write instead. `coworkerd check --config FILE` shows it without starting the node |
| A node under systemd stays `failed` after you corrected its configuration: `Start request repeated too quickly` | systemd gives up after five quick failures: `sudo systemctl reset-failed coworkerd`, then `sudo systemctl start coworkerd` |
| A node refuses to start: `membership nodeId conflict` | Another process holds this `nodeId`: its heartbeat was written again while this one waited. Stop one of them; a node that finds its id taken while it runs exits with 3 |
| A node refuses to start: `no management token: ...` | Set `COWORKERD_MANAGEMENT_TOKEN` (or `management.token`); compose's `secrets` step generates one. Only a development node may run without, with `management.allowWithoutToken: true` (section 8) |
| A node or the control plane refuses to start: `0.4 has no etcd: ...` | A configuration from 0.3.x: see "Upgrading from 0.3.x" in section 9 |
| A node or the control plane refuses to start: `... secrets key ...` | `secrets.keyFile` (or `COWORKERD_SECRETS_KEY_FILE`) is not set or not readable, the file has group or other permissions (it must be readable by its owner only, for example mode 0600), or it is not `{"key":"<64 lowercase hexadecimal characters>"}` |
| The internal tool reports `HTTP 401: the node requires the management token` (a deployment's trial load) or `the Server did not start draining (HTTP 401): it requires the management token` (`tool drain`) | The internal tool has no token, or another one than the node's: set `COWORKERD_MANAGEMENT_TOKEN` to the nodes' token (compose's `tool` reads the one `secrets` generated by itself) |
| Deployment reports `trial load ... failed` | The new version cannot be loaded; the reason is in the error (cleaned: no secret values or paths); the pointer was not switched |
| A request gets 503 `RESULT_UNCERTAIN` | The call was dispatched and did not finish with an answer: the Worker failed while executing (for example it threw), its workerd process exited, the connection to the node running it broke, or the drain deadline cut it. The reason is cleaned, and the node logs nothing fuller (a call that ran on another node gets a `[server] RESULT_UNCERTAIN:` line with the same text); what the Worker printed is in `cowctl logs` |
| Startup reports `stack directory's path is too long` | The stack directory's path is too long for a Unix socket: use a shorter path |
| Startup reports `another Server runs in this stack` | Another node already runs in the same stack directory |
| The log has `[sandbox] {"event":"warning",...}` | `sandbox.mode` is `auto` and the launcher's startup check failed, so workerd runs without the sandbox; `reason` says which step, as `<step>: <error>: <errno text>` (for example `unshare: unshare(0x5c020000): Operation not permitted`). The same prefix with `sandbox.syscalls.mode is ...` (or `sandbox.syscalls.steady.mode is ...`) means only that system call table could not be installed, every other layer in effect, and `cannot resolve the workerd executable's libraries` that a start kept the previous list; see "Sandbox" in section 4 |
| Startup reports `sandbox.mode is launcher, and the launcher cannot set up ...` | As above, refused in `launcher` mode |
| The launcher's line has `"step":"id-maps"` and `"error":"cannot open /proc/self/setgroups"`, or the `[sandbox]` reason starts with `id-maps: cannot open /proc/self/setgroups` | The user namespace was created without capabilities in it. On Ubuntu 24.04 (`sysctl kernel.apparmor_restrict_unprivileged_userns` is 1) load the launcher's AppArmor profile or lift the restriction, see "AppArmor restrictions" in section 4, then run the launcher's check there again |
| A process's `lastExitCategory` in the state endpoint is `launch-failed` | The launcher failed before handing over to workerd (`lastLaunchFailure.reason`, with the matching `[coworkerd-launcher]` line in `workerd.log`); retried with the usual backoff |
| The log has `[syscall-observed] {...}` | In observe mode a call is outside the allowlist; see "What to do about an observation" in section 4; the process's behaviour is not affected |
| A process's `lastExitCategory` in the state endpoint is `syscall-denied` | In enforce mode the process made a call outside the allowlist and the filter killed it (`processes.sandbox.syscalls.recentDenials` has the record, and the kernel log a seccomp audit record with `sig=31`); the slot restarts with the usual backoff. With the published tables, restore startup `observe` and steady-state `off`. For locally generated tables, see the observation and allowlist checks in section 4 |
| A startup failure reason contains `allowlist ... was generated for workerd ...` | The allowlist and this machine's workerd are not a pair (workerd was replaced without the allowlist, or the other way round). Generate it again as in section 4, or take both files from the same release package |
| `fetch` throws `EGRESS_DENIED: <rule>` / `EGRESS_FAILED: <category>` | The outgoing request was refused by policy or could not connect, see section 11 and section 4 of the [error codes](errors.md); the node log's `[egress]` lines have the destination and the reason |
| The log has `[peer-auth] {...,"event":"refused",...}` and cross-node calls get `PEER_UNAVAILABLE` | The peer connection is unsigned or its signature is not accepted: `reason` `unknown-key` (the two key files differ; a rotation is not finished), `expired` (the two clocks differ by more than 30 seconds: install NTP), `missing` (the other side has no cluster key configured), `bad-signature` (the same key id with another secret: the two files differ in a secret), `wrong-target`, `malformed`, `replayed` or `replay-cache-full`. See section 12 |
| The object store answers `403 AccessDenied` to a node | The node's identity is not allowed what it did -- its policy ("Object storage identities" in section 4); a node writing another node's objects is refused by design |
| A 0.7 tenant change stays unconfirmed | Check the writer position and pending tenants in the [member summary](#checking-a-tenant-deployment-in-07). A wait timeout alone is no reason to repeat a write. |
| `cowctl` or `/v1` answers `503 STORAGE_UNAVAILABLE` | The control plane cannot reach the object store: a write can fail before or after committing its manifest revision (inspect state before repeating a non-idempotent operation); reads need the store as well; the nodes keep serving the tenants they already hold ([checking a tenant deployment](#checking-a-tenant-deployment-in-07)) |

## 11. Egress: tenant code reaching the network

Tenant code's `fetch()` does not connect to the network from workerd itself -- with the sandbox active the workerd processes have no network interfaces ("Sandbox" in section 4), and without it they reach the network only through this egress configuration -- but goes to **the egress service of the node it runs on**
(`<stack directory>/run/egress.sock`): the node checks the destination against the policy, resolves names itself, opens the connection itself (it also does the TLS of HTTPS, verified against the system's root certificates),
counts the bytes, and hands the answer back. When refused or unable to connect, `fetch` throws `EGRESS_DENIED: <rule>` or `EGRESS_FAILED: <category>` (section 4 of the [error codes](errors.md)).
The egress service strips connection headers and `x-coworkerd-egress*`, sets `Host` to the destination, and regenerates WebSocket handshake headers (preserving the subprotocol); it adds no tenant-identifying header; redirects are followed by `fetch` and each hop is checked again; HTTP, HTTPS and WebSocket are supported. Raw TCP connections have [rules of their own](#outbound-tcp).

**Refusals no rule can open**: loopback, link-local, the clouds' metadata addresses (169.254.169.254 and others), `0.0.0.0`, reserved and multicast addresses, and **the cluster's own addresses** --
all of this node's interface addresses, the advertised address of every node in the membership table, the object storage endpoint, and those listed in `egress.clusterAddresses` (load balancers and others the node cannot see itself),
on any port. Private addresses are also refused on ports 8930 and 8934, the default ports of the nodes, for a tenant with the grant too (`EGRESS_DENIED: cluster`).
[The cluster's own addresses](#the-clusters-own-addresses) below says what you have to list yourself.

**The default policy** (`egress.defaultPolicy`) applies to physical network requests. `public` allows
public addresses on `egress.publicPorts` (80 and 443 by default); `deny` allows none. An administrator-set
`egress.privateNetwork` grant in the tenant record also allows private destinations and other public ports,
but never the unconditional refusals above.

**Tenant outbound Workers** are attached through the administrator API or CLI, not the node configuration.
The selected Worker can answer a request without network access, refuse it with an ordinary HTTP response,
or forward it through the node's physical destination checks. The attachment applies to ordinary Workers'
and Durable Objects' global `fetch()`, including WebSockets. Service Bindings and other existing binding
channels retain their own dispatch. The [outbound policy example](../../examples/outbound-allowlist/README.md)
contains a deployable exact-origin policy and parameter file.

```sh
cowctl tenant update customer --outbound-worker platform/outbound-allowlist --outbound-params-file params.json
cowctl tenant get customer
```

These commands require the administrator credential. Parameters replace the entire attachment and become
that policy call's environment values; repeat `--outbound-worker` when replacing them. Tenant credentials
can see whether an attachment exists but cannot change it or inspect its parameters. Use
`--private-network` on the **policy tenant** only when its controlled Workers need the extra network grant.
Clearing the attachment with `--no-outbound` restores direct node policy; it does not disable all egress.
An unavailable attached Worker fails closed instead of falling back to direct networking.

**Migration from node lists.** A configuration containing `egress.tenants` is rejected, even when its value
is an empty list or null. Translate allow/deny decisions into the outbound policy's code/parameters,
move its secrets to the policy Worker, set the required grants and attachments, and remove the legacy key.
The old per-tenant concurrency/rate overrides have no direct replacement: keep the node-wide limits or
implement application policy. The diagnostic names the replacement rather than silently dropping rules.

Upgrade every control-plane writer first, with tenant mutations paused during replacement. Old writers
silently drop these new record fields when rewriting a tenant, and old nodes ignore attachments. For an
upgrade straight from the old release, use a maintenance window: withdraw old serving nodes, translate the
configuration and records, and do not resume customer work until every new node has observed the required
tenant revision. A mixed old/new serving fleet cannot enforce the policy safely. Rollback also pauses
mutations: remove the new fields using the new control plane, restore the old node rules, then restore old
writers/nodes. See [the migration and compatibility contract](../egress-and-auth.md#10-tenant-outbound-workers).

A hostname allowlist in Worker code is not a replacement for DNS-pinned address classification. With a
private-network grant, an allowed name may resolve to a private address. Keep `clusterAddresses` complete
and use an external network boundary if the application requires narrower address guarantees.

**Names are resolved on the node**: **every** address a resolution yields has to pass the check, and connections go only to the checked addresses; a result is reused for at most `egress.dnsCacheMs` (10 seconds by default; the system resolver
reports no TTL, so this is the bound), so after a name is pointed at an internal address the next resolution is refused, and requests within the reuse period still go only to the addresses checked back then.

A tenant looks up at most 8 names at a time on a node, `fetch()` and TCP together, and all tenants together at most 32. More lookups wait. The names of the cluster itself are not counted there.
In the state, `egress.dns` has the running lookups (`resolverThreads`), the tenants that have lookups running or waiting (`resolverTenants`), and how often a lookup had to wait (`resolverWaits`).

Each node can limit a tenant's outgoing requests in flight (`egress.concurrency`) and request starts per second
(`egress.requestsPerSecond`, a token bucket). Both default to `0`. Set either to a positive value to enable
that limit on its own. Each tenant has its own counters under those node-wide values; no per-tenant
configuration override remains. Keep explicit values of `32` and `100` to retain the previous defaults.
Exceeding a limit returns `EGRESS_DENIED: concurrency-limit` or `EGRESS_DENIED: rate-limit` for that tenant.
Each request has a timeout (`egress.timeoutMs`, until the response headers arrive and between body reads).
A body that pauses for longer fails, also one without a `Content-Length`. Before 0.7.4 such a body was cut there and looked complete.
The bytes of request and response bodies (for WebSocket, the bytes of the messages) count into the tenant's usage: the state endpoint's `egress.tenants.<tenant>` has `requestBytes`, `responseBytes` and their sum
`egressBytes` (the same bytes count hourly into the tenant's usage rows, the egress bytes of `cowctl usage`), plus `requests`, `allowed`, `denied` (by rule), `failed` (by category) and `inFlight`.
Each request has a line `[egress] {...}` in the node log (not counted against the tenant's log quota), except that limit refusals are logged at most once a second per tenant, with the count of the lines left out; the state endpoint's `egress.cluster` lists the single addresses currently treated as the cluster's own (the first 64) and counts the CIDR ranges.

**HTTPS certificates**: the node verifies destinations against the system's root certificates (the image has `ca-certificates` installed); add an internal CA with `egress.caFile` (PEM, several certificates allowed).
To turn egress off: set `egress.mode` to `off` (or `COWORKERD_EGRESS_MODE=off`), and tenant code's `fetch` and `connect()` fail.

### The cluster's own addresses

**List by hand what a node cannot know,** in `egress.clusterAddresses` or `COWORKERD_EGRESS_CLUSTER_ADDRESSES`, and the same
on every node:

- load balancers, NAT addresses, further addresses of a node, and ports that the host publishes on its own address
- further private addresses of the object store
- the address of a new control plane, before you add it
- the whole prefix of a NAT64 translator of your own, such as `2001:db8:64::/96`. Tenants then reach nothing through that
  translator, public addresses included.
- every address of every node, if the nodes listen on other ports than 8930 and 8934. A node then logs an `[egress]` line
  with `"event":"warning"` when it starts

List addresses. A listed network also cuts off a database in it, so list a network only if tenants have no target there.

**How to write an entry:** an address, a network such as `10.1.0.0/16`, `HOST[:PORT]`, or `[ADDRESS]:PORT` for IPv6. A wrong
entry stops the start. Easy to miss:

- **An IPv6 address with a port needs brackets:** `[fd00::5]:8934`. Without them, `fd00::5:8934` is another address, and the
  node takes it without a word.
- `10.0.0.1-10` is taken for a name. Write every address as an entry of its own.
- A name whose last part is a number, such as `storage.01`, is refused. List its address.
- An entry in the DNS64 form, `64:ff9b::a.b.c.d`, does not cover the IPv4 address itself. List that one.

**Names:**

- **Do not list a name that resolves to shared public addresses,** such as a CDN or the host name of a public object store.
  Tenants' connections to the same addresses are then refused. The node looks a name up every 5 seconds, and open raw
  connections to a new address of it are reset.
- A name that does not resolve closes raw TCP ([below](#outbound-tcp)). This includes a configured control-plane name.

**The port between the nodes:** raw TCP to it is refused for every tenant and at every address. So do not set it to a common
port such as 443.

### Outbound TCP

`connect()` from `cloudflare:sockets`, `node:net` and `node:tls` go through the same egress service. The node checks the
address, connects and passes the bytes on. **No port is open by default.** [Outbound TCP](outbound-tcp.md) has an example
with PostgreSQL.

1. **List the [cluster's own addresses](#the-clusters-own-addresses) first,** those that a node cannot find by itself. If a
   public port is open and the list has no public address, the node logs a warning when it starts.
2. **Open the ports,** with the two variables or with the settings of the same meaning in section 5:

   ```sh
   COWORKERD_EGRESS_TCP_PUBLIC_PORTS=5432,9000-9100
   COWORKERD_EGRESS_TCP_PRIVATE_PORTS=5432,6379
   ```

   The public list holds for every tenant. The private list holds for tenants with the `privateNetwork` grant. The grant
   alone opens no TCP port. Port 25 stays closed. With `egress.defaultPolicy` set to `deny`, no public port is open. The port
   between the nodes (8934 by default) stays closed at every address, and the port of their ingress at every private one.
3. **Set the same lists on every node,** and restart the nodes one at a time. If the lists differ, a connection works on
   one node and fails on another.

An empty variable changes nothing. A variable or a setting that cannot be read stops the start, and the error names it.
`coworkerd check --config FILE` prints both lists. A running node shows them in its state and in the `[egress]` line with
`"event":"ready"`.

**Limits.** `egress.tcpConcurrency` and `egress.tcpConnectsPerSecond` hold for each tenant on each node. All connections of
a node together take at most a quarter of its descriptors and of its memory for requests. `egress.timeoutMs` bounds the
lookup of the name and the connecting. One `connect()`, also a refused one, counts as one subrequest. The bytes of both
directions count into the tenant's usage as egress bytes.

**Names of the cluster have to resolve.** While a node cannot resolve one, the address of a target could be the one of that
name. So the node refuses raw TCP with `EGRESS_DENIED: cluster-name-unresolved`, for every tenant:

- **A name with a port:** on every port that the cluster uses. If your object store uses port 443, that is every raw
  connection to 443.
- **A name without a port that has not resolved since the node started:** every raw connection.

`fetch()` goes on, and open connections stay open. The node logs an `[egress]` line with `"event":"cluster-name"`, the name
and `"resolved":false`. `tcpPortsRefused` has the ports, or `"all"` and then also the `source` of the name. When the name
resolves again, there is one more line. In the state, `egress.cluster.unresolvedNames` counts these names, and
`egress.cluster.tcpClosedBy` lists those that close everything. The image expects the control plane at `apiserver:8940`: if
yours has another name, set `COWORKERD_CONTROL_ADDRESS`.

**Open connections are judged again.** When a node learns that the tenant is deleted, that its grant is withdrawn, that an
outbound Worker is attached, or that the target has become an address of the cluster, it ends the connection, and the
target sees a reset. `rule` in the log is then `tenant-deleted`, `grant-withdrawn`, `outbound-worker` or `cluster`. For
`fetch()` a call that is already running keeps the grant: [take it back and restart the
nodes](outbound-tcp.md#take-the-grant-back).

**Certificates for TLS** are the same as for HTTPS. When it starts, the node logs an `[egress]` line with
`"event":"trust-roots"` and their number, and a warning if there are none.

**In the state of a node** (`GET /__coworkerd/state`), `egress.tcp` has:

| Field | Meaning |
| --- | --- |
| `publicPorts`, `privatePorts` | The lists in effect, such as `"5432,9000-9100"`. `""` means that no port is open |
| `idleMs`, `concurrency`, `connectsPerSecond` | The settings in effect |
| `connections` | The connections of the node now, with those that are being opened or ended |
| `unknownSources` | Calls refused because they did not come from a running Worker process of this node |
| `tenants.<tenant>.connects`, `opened` | How many connections the tenant asked for, and how many were made |
| `tenants.<tenant>.open`, `maxOpen` | How many count against `tcpConcurrency` now, and the most so far |
| `tenants.<tenant>.refused` | Connections that were refused or failed, by reason |
| `tenants.<tenant>.ended` | Connections that have ended, by reason. `closed` is a normal end, `reset` a reset by the target, `cut` a script that did not close, `idle` the idle time |
| `tenants.<tenant>.requestBytes`, `responseBytes` | Bytes to the target, and bytes from it |
| `tenants.<tenant>.suppressedLines` | Refusals by a limit since the last log line for one. The node logs at most one a second for each tenant |

Every connection leaves one `[egress]` line with `"kind":"tcp"` when it is refused or has ended. `rule` says why, and is
`null` after a normal end.

## 12. The cluster key and the other credentials

**The cluster key** (peer calls between nodes): each node signs the peer connections it opens (HMAC-SHA256 over a timestamp, a nonce, the target node, the method, the path and the body's hash);
the peer listener opens a peer session -- the Cap'n Proto CONNECT that carries every call between nodes -- only with a valid signature, a time within a 30-second window and an unused nonce, answers the rest with 401 and logs a line `[peer-auth] {...,"event":"refused",...,"reason":...}`; its HTTP paths (trial loads, state, logs) take the management token instead;
the state endpoint's `peerAuth` has the key ids, the accepted count per key and the refused count per reason. The key file (readable by its owner only -- for example owned by coworkerd with mode 0600 --, otherwise the node refuses to start):

```json
{"keys": [{"id": "k2", "secret": "<64 hexadecimal characters>"}, {"id": "k1", "secret": "..."}]}
```

The first key signs; both are accepted. The node checks the file every second and reads it again when it changed (when it cannot read it, it keeps using the old one and logs a line `reload-failed`); when the signing key changes, later new connections use the new key;
once a key is removed from the file, the sessions established with it are closed after 30 seconds. All nodes' clocks have to agree within 30 seconds (NTP).

**Rotation** (three steps; each step done on all nodes before the next; calls are not interrupted):

| Step | compose | Bare metal (each node's key file) |
| --- | --- | --- |
| 1. Add the new key as the second | `docker compose run --rm secrets rotate-cluster-key add` | `{"keys":[old,new]}` |
| 2. Make the new key the first (start signing with it) | `docker compose run --rm secrets rotate-cluster-key promote` | `{"keys":[new,old]}` |
| 3. Remove the old key | `docker compose run --rm secrets rotate-cluster-key retire` | `{"keys":[new]}` |

To generate a key: `openssl rand -hex 32`. compose's `secrets` distributes the new file into each node's directory at every step (replaced atomically), and the nodes read it within a second.

**The secrets key** cannot be replaced on a running cluster: a value sealed with one key does not open with another, and a node that cannot open a value treats the secret as missing, so the Workers that declare it are not served until the value is set again.
Keep `secrets-key.json` with the other credentials of the cluster; under compose it is in the `secrets` volume.

**Object storage**: requests are always signed; the deploy identity is only for the control plane and the operations tool, and each node has an identity of its own that writes its own membership / usage and shared Durable Object prefixes (compose's directory layout does exactly that; writing another node's objects with a node's identity gets 403).

Alarm markers are auxiliary: a denied marker prefix is reported as `markerAccessDenied`, while alarm hints continue to publish and adopted alarms continue to run. Update the node identity with the List/Write actions above. The node probes once per 30 seconds and resumes the marker layer after permission is restored. Compose secrets compares the full action string and rewrites changed hotload files; the storage watcher applies those changes.
