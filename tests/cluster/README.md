# Cluster integration tests

Build the daemons from the checkout, then run the suite from the repository root. The suite uses the shipped
Dockerfile and Compose topology with three nodes, an API server and the pinned SeaweedFS object store. Each run
gets a new Compose project, volumes, credentials and loopback ports. The runner deletes its containers, volumes,
network, image tag and temporary projects when it exits.

`ingress-placement-hop-limit` adds a fourth node to verify that three ordinary capacity refusals
exhaust the default budget while the fourth node can still serve the same Worker.

## Requirements and commands

Use Linux x86-64 or arm64 with [Docker Engine 28 or later and Docker Compose](../../docs/guide/install.md),
Node.js 22.5 or later, Python 3.9 or later and the daemon build tools. The Docker client must be able to build
images and run containers on the local engine. The first run needs access to the public build and package
repositories to download dependencies and base images.

For a clean Ubuntu 24.04 system with Node.js and Docker already installed:

```sh
sudo apt-get update
sudo apt-get install -y --no-install-recommends \
  clang-19 libstdc++-14-dev cmake ninja-build libssl-dev git curl ca-certificates python3
export CC=clang-19 CXX=clang++-19 CMAKE_BUILD_PARALLEL_LEVEL=4
npm ci --prefix cli --registry=https://registry.npmjs.org
kernel="${KERNEL_DIR:-$(python3 scripts/fetch-kernel.py)}"
bash scripts/build.sh -DCOWORKERD_TEST_WORKERD="$kernel/workerd"
cmake --build build --target coworkerd-platform-test
bash scripts/with-launcher-sandbox.sh node tests/cluster/run.mjs "$kernel"
```

The commands fetch the architecture's pinned kernel by default. To use a kernel you built, set `KERNEL_DIR` to
the directory containing `workerd`, `coworkerd-threaded` and the two `allowlist/coworkerd-syscalls-*.txt` files.
See [building the kernel from source](../../CONTRIBUTING.md#building-the-kernel-from-source).
The suite includes a launcher case. On a host that restricts unprivileged user namespaces, the wrapper above
installs and removes its temporary AppArmor profile; use it for a shard or a single launcher case too.
For a single case, pass its name after the kernel directory:

```sh
node tests/cluster/run.mjs "$kernel" durable-takeover
node tests/cluster/run.mjs --help
```

### First deployment on a fresh bucket

The CI suite runs `first-smoke` in a fresh project with the packaged init command and one node.
Run it by name with `node tests/cluster/run.mjs "$kernel" first-smoke`. It creates
`smoke`, issues a credential, then sends one authenticated upload of a plain Worker with path routing.
Both clients run inside the private relay. Compose passes the archive and credential through
the upload process environment. Upload, trial, ingress and storage share one event clock.
The first staging attempt must follow authentication and active tenant verification. A lost
create reply needs matching read-back or a verified absence before retrying identical bytes.
After confirming the revision the writer must recheck each new code object
and confirm the change for revision two before answering the upload.

Once one node confirms the position, the case restarts only that node, keeping its directory.
The full resident list must gain `smoke` on the first GET. Only reads completed between
that GET and its response headers count. Definitions, packages and modules must match
their complete content hashes. The `First smoke` JSON line records the upload digest,
position, scoped keys, event boundaries and cold response without credentials.
Each repetition starts a new project.

One node with the runner's two CPUs makes one confirmation and one cold process sufficient.
A stalled upload or GET fails after 30 seconds. A lagging change gets 15 seconds including
200 ms polling intervals. Compose has 90 seconds to restart the node, then the usual
30-second readiness wait covers the new process and watch. The small fixture records fit
the trial client's 1 MiB inspection budget. Larger records cannot establish evidence.
Excess polling or retries that exceed 2,048 events, or an encoded event target over 1 KiB,
fail the trace before the runner's 4 MiB output limit.

### Running shards

The runner reports every case, its elapsed time, and the total with cluster setup and teardown. A failed case,
setup or teardown exits nonzero. [Linux pull-request CI](../../.github/workflows/ci.yml) assigns each shard
to a separate Ubuntu runner. All shards use the same daemons and verified kernel from the Linux build.
Each shard runs its projects sequentially. Cases that share a Compose project stay in their original order
on the same shard.
The required Linux check passes when the Linux build, unit tests and every shard pass.

```sh
node tests/cluster/run.mjs --list
node tests/cluster/run.mjs --list --shard 1/6
bash scripts/with-launcher-sandbox.sh node tests/cluster/run.mjs "$kernel" --shard 1/6
```

Each case that holds peer acknowledgements starts a fresh Compose project. Durable slots run the threaded server in every project.
Set `COWORKERD_CLUSTER_BIN_DIR` to use daemons and a launcher from a different build directory.
For release verification, set `COWORKERD_CLUSTER_RELEASE_IMAGE` to the locally loaded release image and
`COWORKERD_CLUSTER_COWCTL` to the unpacked package's `bin/cowctl`. Projects with test hooks derive an image
from the loaded image using `coworkerd-platform-test` from `COWORKERD_CLUSTER_BIN_DIR`.

### Case logs

The runner reads each node's and the API server's Compose output and new lines in each
node's log directory. In each Compose project it takes a baseline before the first case
and reads again after each case returns or throws. The next case starts at the previous
end time and file offsets, so it includes late output between cases. The reader uses the
existing Node image with read-only mounts, follows rotations even when a node is stopped
and leaves a partial line for the next read. It skips Worker history and PID files.

CI shards with `COWORKERD_CLUSTER_LOG_FILE` set fail a case on a missing source, a collection
error or an unexpected KJ `error` or `fatal` diagnostic. Both `[log-dropped]` and the
`[do-log]` event `lines-dropped` count as collection errors. A `[do-log]` line without a valid
JSON object is a `malformed-do-log` finding. The reader keeps the source and original line
and continues scanning the remaining lines and nodes.

The shards also fail on unexpected `[do-log]` events `task-failed`, `delivery-failed`,
`object-operation-failed`, `usage-failed`, `usage-publish-failed`, `disk-usage-failed`
and `database-preview-failed`. The one foreground outcome,
`object-operation-failed` with `step=request`, records a 5xx response that the case checks.
The runner counts these separately per case. A throwing case keeps its original error.
Other runs, including named cases, kernel and release runs, print findings and gaps for
review without changing the case result.

[Log exceptions](log-allow.json) name an open issue, one case, a whole message pattern and
the maximum observed count for that case. Each extra occurrence fails the case.
The source distinguishes node output, API output and runtime files. Only instance numbers,
epochs, rotation suffixes, build paths, product line numbers and stack addresses are normalized.

Set `COWORKERD_CLUSTER_LOG_FILE` to write a JSON Lines file with the selection followed by one
record per case, including time and file boundaries, matches and gaps. A rerun replaces only
that shard's report. The required Linux job checks the complete set of shard selections, unused entries and
open issues with `node tests/cluster/merge-case-logs.mjs case-logs`. To repeat that step, place
the downloaded files in `case-logs/` and set `GITHUB_REPOSITORY=coworkerd/coworkerd` with
an authenticated GitHub CLI.

### Bucket census

Each project has a storage relay on the backend network. It forwards the signed requests
to SeaweedFS on a separate internal network. It records successful object PUTs and completed
multipart uploads, including overwrites and keys deleted before teardown. A request belongs
to the case active when the relay received it, even if the reply arrives later. Startup counts
toward the first case, shutdown toward the last. This identifies the observation window for
background work that outlives a case. Storage faults still target the store itself.

After stopping the nodes and API server, the runner drains the relay and lists every page
of the bucket. A final key missing from the write record fails the check. The last step
reports each undocumented key and its writing cases and exits unsuccessfully if any were
found. The relay uses the signing access key to identify a node or the API server. The
native storage check and initialization use those same identities. JS fixtures that borrow
either identity set an unsigned marker in `storage/s3-request.mjs` which the relay strips.
Marked and unknown writers count as fixtures. Their writes still undergo layout checks.

A named run or shard reports coverage by pattern, writer and case. Set
`COWORKERD_CLUSTER_CENSUS_FILE` to save that report as JSON. Only the required Linux job
enforces coverage across all shards. Each successful shard replaces its own report on
a partial rerun. The full set is still required. Run `node tests/cluster/merge-census.mjs census`
with the reports in `census/`, `GITHUB_REPOSITORY` set and an authenticated `gh`.
A pattern without a node or API server write fails with its source documents unless
`bucket-exceptions.txt` lists the exact pattern and one open issue number (`#123`) on a
line. Delete the entry when a daemon writes the pattern or the layout removes it.
The merge rejects obsolete, duplicate and closed exceptions. Two patterns always require
node writes in their own cases: `log1-` in `publication-merges` and `snapshot-` in
`publication-snapshots`. The `publication-short-bursts` and `publication-steady-writes` cases must each
write their own snapshot. The latter writes one object continuously at the default 30-second interval
and checks for a snapshot within two intervals of crossing the byte threshold.
Neither its snapshot nor one from point-in-time restore can stand in for
`publication-snapshots` in the merged check. Each lifetime case also checks its own project:
its nodes must write every documented `do/` kind, including keys removed before teardown.
Other projects and fixture writes cannot fill a gap in that case.

The [bucket layout](../../docs/bucket-format.md#4-layout) and [database layout](../../docs/durable-data-format.md#2-layout)
use fenced `bucket-keys` listings. Give each full key its own line, with at least two spaces
before any explanation. In the [cluster state table](../../docs/cluster-state.md#2-the-layout-and-who-writes-it),
place `<!-- bucket-keys -->` above the table and put each full key in backticks in the first column,
separated by commas. Link to other layouts for directories. Identical patterns count once.
Use a named field for an established spelling or specify a width, such as `<term:8>` for
eight lowercase hexadecimal digits or `<epoch:10 decimal>` for a positive counter padded to ten decimal digits.
An unknown field fails the check.

### Regular project

`durable-threaded-database-release` runs just after `ingress-placement-default`, before the other
database cases. It uses the default peer settings and checks the pinned executable and the SQL
dispatch for its own tenant and namespace. `durable-takeover` runs last because it kills the owner.
Selecting the release case by name still starts a fresh project for that case alone.

Custom runners can request at most one shard per project.

### Node.js module guide

`node-module-guide` reads the builtin import list from the compatibility guide and compares it with
imports in one Worker, deployed successively on the legacy and new registries. It tries both the
documented names and the runtime's `module.builtinModules`, plus the known mandatory-prefix names
that inventory omits, so a missing documented import and an importable builtin missing from the
guide both fail. It also checks `import.meta.url` and the
CommonJS default exports returned by `createRequire()` through every ingress, and the documented
synchronous error from `child_process.spawn()`.

### Maximum WebSocket messages

`websocket-maximum-message-local`, `websocket-maximum-message-forwarded`,
`websocket-maximum-message-home-peer` and `websocket-maximum-message-two-peers` check
32 MiB text and binary deliveries to an active Durable Object and again after its socket parks.
The tests verify the actual ordinary and Durable execution nodes, every text chunk, the binary
SHA-256, normal closing, and released frame reservations. Each case sends four messages with
one outstanding at a time. The forwarded and two-peers cases share one project. Each records
the refusal counter on every node before deployment and checks that it stays unchanged.
Parked socket and reserved byte counts must return to zero.

Each node has a two-CPU quota and a 4 GiB container memory bound. The message, isolate, mailbox and node frame
limits keep their defaults. The node derives each child memory allowance from its container
budget and process count; the test reports that allowance. A smaller node can refuse a legal-size
message when its process auxiliary-memory reservation has insufficient headroom. The 4 GiB
test bound is not a minimum system requirement or a promise of delivery under memory pressure.

### Local WebSocket placement and tenant logs

`websocket-local-placement` and `tenant-log-delivery` share a single-node project in that order.
Placement needs fresh close counters. It rotates the sole ordinary process, waits for the WebSocket
counts to return to zero and checks that the replacement serves requests.

Log delivery uses a different tenant. For the delayed call, the test checks that the log row's
`processId` matches the value recorded before the call. Only the bounded and cancelled calls
check that the process generation and PID stay the same. The CPU termination count must stay
the same for the bounded call and increase by one for the cancelled call.

Log delivery runs last because its proxy replaces the node's source socket. If placement fails,
the runner records the failure and tears down the project before starting log delivery in a
fresh one. Selecting either case by name runs only that case.

### Busy WebSocket handoff

All twelve cases below run in the default suite:

- `websocket-parked-busy-local`, `websocket-parked-busy-forwarded`,
  `websocket-parked-busy-home-peer`, and `websocket-parked-busy-two-peers` cover the four routes.
- `websocket-parked-busy-local-long` and `websocket-parked-busy-home-peer-long` hold the write for
  35 seconds, beyond the upgrade request's 30-second drain limit.
- `websocket-parked-busy-local-park` parks the home during deferral and waits for adoption before commitment.
- `websocket-parked-busy-local-client`, `websocket-parked-busy-local-object`,
  `websocket-parked-busy-home-peer-client`, and `websocket-parked-busy-home-peer-object` close from
  either end during deferral; `websocket-parked-busy-two-peers-lost-leg` loses the forwarded ingress.

Forwarded and two-peers share a project in that order. They use different tenants and read
handoff counters on node-2 and node-3 respectively. Both use node-2 as the home. Each checks
that all five gate files are absent before starting and after cleanup. After a normal close,
each checks that socket and frame charges return to zero while the home hold is pending.
Cleanup then requires a 204 response from the home's `/release`, even after a failed check.
If forwarded fails, the runner records the failure and closes that project. Only successful
teardown allows two-peers to run once in a fresh project. A teardown error, including an
image removal error after the containers stop, ends the run. Local and home-peer variants reuse their route's
tenant and require fresh counters. Lost-leg also stops the ingress node.

The project's lifecycle scratch directory is mounted writable for these cases and permits writes
from the container UID (10001), which may differ from the host runner UID. When the node holds an actual relay write
at `hold-socket-handoff-write`, it writes `socket-handoff-write-held` and removes
`hold-socket-handoff-ack` in the same event-loop turn. The harness observes that marker; it does not
query a node log or release the acknowledgement within the two-second proof window. Both original
proofs match before that window ends, while the write remains held past it.

The successful handoff cases check the deferred disposition, unrelated-request progress, commitment
at a quiet boundary, and ordered numbered messages sent while the gate is released. Close/lost-leg
cases check the terminal disposition and waiter cleanup instead of commitment. All cases check the
original close code and reason where applicable, one home terminal event, and released socket/frame charges.

### Object storage compatibility

Download the [Coworkerd release](https://github.com/coworkerd/coworkerd/releases/tag/v0.6.0), verify its
`SHA256SUMS`, unpack the product archive and load the supplied image as in the [quickstart](../../docs/guide/quickstart.md).
Run either backend from the repository root with Node.js 22.5 or newer and Docker Compose with `subpath`
and `!override` support.

```sh
node tests/cluster/storage-acceptance.mjs "$COWORKERD_PACKAGE" rustfs build/storage/rustfs.json
node tests/cluster/storage-acceptance.mjs "$COWORKERD_PACKAGE" seaweedfs build/storage/seaweedfs.json
```

The suite uses the release's three nodes, control plane, examples and `cowctl`. It checks the storage contract,
the packaged quickstart, tenant isolation and index convergence across a control-plane restart, SQL atomicity,
Coworkerd owner loss and recovery, and WAL peer acknowledgements. The direct S3 checks cover scoped identities,
unsigned and presigned reads, list and read after write, and one acknowledged winner per contended key. For
both backends, the main compatibility fixture runs the packaged init probe directly against the gateway and
requires zero unattributed create errors. The separate peer-ack fixture saves a redacted relay trace. RustFS uses four gateways with separate volumes
on one Docker Engine. Each Coworkerd node and the control plane uses a distinct gateway during quickstart.
All four participate in direct S3 rounds and read back the acknowledged value. The suite keeps the store on its project network
and discards the project, volumes and test credentials on exit. Its compatibility scope is normal S3 operations
and recovery of Coworkerd processes. See [#190](https://github.com/coworkerd/coworkerd/issues/190) for distributed
RustFS fault qualification.

Manually dispatch **Object storage acceptance** with `scope=compatibility` for a normal-path run, or select
`scope=both` to include the paired latency baseline. Each backend runs in turn
on the same dedicated Linux job, with the same image, data, request schedule, client and product limits. The
aggregate store limit is 2 CPUs and 3 GiB for either backend. RustFS divides it among four gateways. For each
conditional request pattern, the client warms up once, then starts eight rounds six seconds apart through a
single endpoint. Each round has an independent timer anchored to the group start. Evidence includes the planned
window, timer wake-up, each PUT's dispatch, Agent queue admission, socket assignment, new TCP connection, request
handoff, HTTP outcome, headers and
completion. It also records the end of the immediate primary LIST/GET checks and rechecks acknowledged results
at all gateways after the timed schedule. CI checks sampling validity and storage correctness. An expired timer
leaves a window row with zero dispatches and fails sampling. Unexpected HTTP outcomes or inconsistent read-back fail
correctness. The job summary reports the six-second completion target separately with valid sample and window counts.
Late replies and late verification remain target failures in the report and artifact alongside all attempted writes.
The timed PUTs use a separate connection pool without an active-socket limit. Any detected Agent queue invalidates
sampling. HTTP timings describe what the client observed. Both stores receive the same offered work at each width.
Create-if-absent reports separate 2-writer and 16-writer results, with an independent-key control at each width.
Start times for deployment and graceful takeover are the CLI invocation and Compose stop request, respectively. Output retains
the CLI, trial-load and convergence times and the first recovered read and successor epoch. Use the workflow's
`first_backend` input to reverse the order for a repeat.

The release results include the SeaweedFS shared-key create rounds that exceeded the six-second completion target.
They retain all HTTP responses and the window counts. [Coworkerd 0.6.0 object storage acceptance](../../docs/object-storage-acceptance.md)

### Bucket fill

`bucket-fill.mjs` fills one object store with the names of the 0.7 bucket format and reports where the store
stops being usable ([#564](https://github.com/coworkerd/coworkerd/issues/564)). It needs Node.js 22.5 or newer and
Docker or Podman; it starts the store, a client on the store's network and a helper that reads the store's disk.

```sh
node tests/cluster/bucket-fill.mjs --store seaweedfs --series databases --out build/fill
node tests/cluster/bucket-fill.mjs --store rustfs --series tenants --out build/fill --engine podman --sizes 10000,100000
```

The `databases` series writes 100,000, 1,000,000 and 3,000,000 databases into one namespace, one per object,
each with one snapshot, one merged log, three small logs and one cut marker of 300 bytes.
All six files sit directly in the database directory. Their names start with `snapshot-`, `log1-`, `log0-`
or `cut-`. At each size it times creating one more database, listing one database
(first page), deleting one database by listing its prefix and deleting each file, and the first page of
`objects/`. The `tenants` series writes 1,000,000 and 3,000,000 tenants with `tenant-ids/<id>`,
`tenants/<id>/manifest/<revision>`, and a `.deleted` mark beside every tenth flat
entry. It times a GET of a flat entry, deleting one tenant's directory by prefix, and pages of 1,000 flat
entries. Each timed step sends one request at a time, up to `--samples` times. The page step has a limit of its
own: it reads up to `--pages` pages, and only pages of exactly 1,000 entries are samples, so it can have more or
fewer samples than the other steps. The report gives the median, the maximum and the number of samples, also
when that is 0. Every sample leaves the store with the names it had: the extra database is deleted again and a
deleted unit is written again. A unit is deleted only after its listing shows exactly its names, and the extra
database only goes into an empty prefix; other names are never overwritten or deleted (section 1 of
`docs/durable-data-format.md`), and the series stops there. If a refusal interrupts such a change, the names are
written or deleted again and the report says whether that worked; a name whose own request in the change got no
reply is reported as uncertain instead, since that request can still arrive. At each size the report also gives
the fill rate, the store's memory, and the bytes and inodes its file system gained.

A series stops when a step's median exceeds ten times its median at the first size; when the store refuses a
request (a write refused with 429, 5xx or no reply is sent again up to five times first), and the report says
whether a timed request or a check around it was refused; when it answers wrongly (a unit that does not list
exactly its names before or after a timed step, a name in the prefix of the extra database before its creation,
a name still listed after its deletion, other bytes read back, a repeated or missing continuation token, names
out of byte order, or a complete listing of the flat prefix with another count); when the next chunk would take
the store's file system below the run's reserve of 2 GiB and 200,000 inodes; or at `--deadline-minutes`, after
which no fill write starts, also within a unit or as a retry, no size is measured, and no sample or page of the
probe starts (a sample in progress ends, leaving the names it had). A size with incomplete units is not
measured. Every reason found is reported; a refused write reports the complete units, the objects written in
incomplete ones, and whether the store's file system was full (no room for one more unit: the runner's limit) or
below the reserve. A name listed again after its deletion that the fill wrote with a request that got no reply
is reported apart, as an uncertain write and not as a store failure: such a request can still arrive. After more
than 5,000 fill writes without a reply the series stops before measuring the size, since such a name can then no
longer be told from a store error. The fill runs in chunks of `--chunk` units (the first one of at most 1,000,
to learn the pace and the bytes per unit)
with `--concurrency` requests in flight. A run claims the `--out` directory by linking a complete `report.json`
into it, and a second run given a directory that holds a report stops; `report.md` and `report.json` are
replaced whole after every chunk, so a reader never finds them partly written and a stopped run keeps what it
measured. SeaweedFS runs with the bundled entrypoint and server flags of
`docker/docker-compose.yml` (without the gRPC certificates); RustFS runs as one server with one drive, with the
image of the storage acceptance run. The store starts on an empty data directory and an empty bucket, and the
run refuses anything else. The containers, network and volumes are removed at the end unless `--keep` is given;
`--data` puts the store's files in an empty host directory (a path with a slash) or an existing, empty volume
instead.

The full series writes up to 18 million objects. Run it on a dedicated runner with the manual **Bucket fill**
workflow, one dispatch per store and series. A separate job first checks the product key builders against
[the fill fixture](../fixtures/bucket-fill-keys.txt) at the dispatched commit. Only if both CTests pass does
the measurement job start. It checks the JS names against the same fixture before filling the store.

The measurement job removes preinstalled toolchains, gives the store an XFS file system of its own in a
file on the runner's largest file system (XFS allocates inodes as files are created),
stops the fill at 300 minutes and uploads `report.md`, `report.json`, the fill log and the runner's details.

```sh
gh workflow run bucket-fill.yml -R coworkerd/coworkerd --ref main -f store=rustfs -f series=databases
```

The stateless placement-receipt and thread-rotation cases use the kernel's
`//src/workerd/threaded:coworkerd-threaded-ordinary-test` binary. Set
`COWORKERD_CLUSTER_ORDINARY_TEST_BINARY` to that binary and select
`stateless-placement-receipt` or `stateless-thread-rotation` explicitly. The
fixtures use a local join barrier and small injected resource decisions.

The kernel archive build runs two launcher cases against the freshly generated system call tables. Both use the
[sandbox Compose configuration](../../docker/docker-compose.sandbox.yml) and verify readiness of ordinary,
quarantine and durable processes. Each serves a Worker, a Durable Object and a database query. The first uses the
default startup `observe` and steady-state `off` settings and requires zero observations. The second installs both
tables in `enforce` and requires zero denials and process exits. Run them explicitly on a host prepared for the
launcher when checking an unpublished archive. The startup and request snapshots include each node's memory
protection key probe so the result also records whether that path was available.

```sh
bash scripts/with-launcher-sandbox.sh node tests/cluster/run.mjs "$kernel" syscalls-observe
bash scripts/with-launcher-sandbox.sh node tests/cluster/run.mjs "$kernel" syscalls-enforce
```

To observe memory and threads as an evaluated ordinary copy changes owners:

```sh
node tests/cluster/thread-turnover-measure.mjs "$kernel" build/threads.jsonl
```

It runs on a Linux Docker host and records both process `/proc` samples and the child's copy-owner start counter.
The turnover arm uses short owner linger. The control makes the same calls with an owner that stays attached.
Use the individual samples when comparing small changes in RSS. The `threads` scope of the
`Durable acceptance measurement` workflow can run this fixture on a hosted runner.

To measure the transport cost of 10,000 idle, open HTTP requests across two execution nodes:

```sh
node tests/cluster/run.mjs "$kernel" live-request-lease-capacity
```

The Linux CI shards also run the capacity case. A named run needs a Linux Docker host that can sustain 5,000
concurrent invocations on each execution node. The case verifies both the forwarded and executing counts, then
compares peer RPC messages per second and Linux main-thread CPU before and during the held requests. Both sample
windows start after request setup traffic settles.

### Expected failures with threaded durable storage

The list is empty. The runner requires every case to pass.

### Threaded admission refusal

`durable-threaded-admission-refusal` holds the single resident object slot busy on one owner and uses a one-event database
mailbox on another. It checks Worker and object calls through fetch and RPC, plus public HTTP SQL and the D1
binding. The child records the refusals without dispatching the writes. Closing the held invocation lets admission retire the idle tree. Once capacity returns, each caller
retries once and the stored counter or row confirms one write per retry. The object slot also
stays occupied while a timer and an unawaited scheduler promise finish their writes.
The case checks that both stored values survive subsequent admission retirement and reopen.
It then holds peer WAL acknowledgements for a write issued after the response. The oldest
resident object has no running event and keeps its slot until confirmation. Admission then
retires it and a reopen verifies the committed value. The case requires zero
`admissionWalTimeouts`.

`durable-threaded-copy-reservation-refusal` consumes a one-shot marker at the cold-copy reservation step
after mailbox admission. Fetch, RPC, public SQL, and D1 `run()` and `exec()` each confirm that the write
did not start and that one retry applies it once. A Durable Object exception after writing and a SQL
constraint failure retain their ordinary error results. After Worker packaging, the SQL preparation
advances the idle clock and observes zero resident roots and homes before reopening the database.
Only the subsequent one-root, one-home state supplies the retirement baseline. Advancing the clock
again must retire exactly that root; the clock never steps backward, and preparation's retirement
cannot be counted again when packaging finishes near the normal idle deadline.

`durable-threaded-process-selection-refusal` explicitly retires the preparation database before each
object phase in its single-home fixture. The held object response must still refuse a competing SQL
write before dispatch; cancellation restores capacity, and a single retry performs the write once.
The completed-response phase still checks retained attempt accounting while new events reuse the home.

### Threaded object residency

Run the acceptance fixture in residency mode with a verified kernel that reports
`objectSqliteConnections`. It probes 4,096 ordinary roots with bounded concurrency and
checks the resident count and open SQLite count in the same publication from one child.
The JSONL records each resident copy's V8 heap, external bytes and instance ID, plus SQLite
reservations, process limits, reset counters and refused probes. The run requires every
copy to retain its instance and all tree and isolate reset counts to stay at zero.
Use `--sequential` to run only the sequential seed and reopen passes. The hosted idle job runs both
workloads in separate clusters and uploads `idle.jsonl` and `idle-residency.jsonl`.
The sequential report includes the cumulative `admissionWalTimeouts` and the change in each
5,000-call seed or reopen pass.

```sh
node tests/cluster/durable-idle-measure.mjs "$kernel" build/durable-residency.jsonl --residency
```

### Threaded unconfirmed close recovery

```sh
node tests/cluster/run.mjs "$kernel" durable-threaded-unconfirmed-close
```

The fixture supplies an unconfirmed-close lifecycle count for one threaded generation while both
replication peers hold a write's acknowledgements. It checks the pre-execution refusal during drain,
releases the acknowledgements, and observes the old process exit before the successor starts and reads
the confirmed value. It prints the elapsed time from setting the report to the first successful read and
the times recorded by the rotation supervisor. The old report stays in place. The fixture also leaves
a second report queued behind another rotation while the reported process exits. Once the queue
advances, the node skips the stale request and the ready replacement keeps serving.

### Threaded durable home capacity

The driver starts one durable process with the default home policy. It gives Workers of
different tenants one object apiece, keeps each accepted object busy through a tracked
background operation, and reads it periodically to check that its copy stays resident.
It records the admitted and refused counts in the first batch with a capacity refusal,
the pre-execution refusal replies and the exhausted resource.

```sh
node tests/cluster/durable-home-capacity-measure.mjs "$kernel" build/worker-homes.jsonl
```

### Single-node waiting calls

The fixture enables ingress placement and sends ordinary stateless Worker requests to a private
HTTP upstream that waits two seconds per request. The default plan runs fixed batches of 8, 16
and 24 and checks that all requests wait at once and return the correct reply.

```sh
node tests/cluster/waiting-call-capacity.mjs "$kernel" build/waiting-call-baseline.jsonl
```

Use a new output path for each run. Custom batches record refusals and partial overlap. Add
`--expect-full` to require every request in a custom batch to overlap and succeed. `--ramp-ms`
spreads each batch's offers over a fixed interval. `--wait-ms` sets the upstream hold duration.
The fixture records the native budget and the measured process state. Use the repository's verified release kernel.

The JSONL includes per-call offers, replies and upstream hold intervals, sampled node occupancy and
refusals, and per-process RSS, threads and open descriptors. The client and upstream run in separate
containers on a private network. Cgroup samples record their resource limits and events separately
from the node. Use the actual peak and its duration to judge overlap. Offers and sampled in-flight
counts can differ from the exact upstream timeline. The fixture removes its disposable cluster
and sidecars. Its node container defaults to a 16 GiB memory cap and a 40,000-task cap. Set
`--node-memory-gib` and `--node-tasks` to repeat the readings with explicit container budgets.

Run `node tests/cluster/run.mjs "$kernel" egress-limits` to check a private HTTP upstream under the
default egress settings, a concurrency limit on its own and a request rate limit on its own.

### Stateless Worker ingress placement

```sh
node tests/cluster/run.mjs "$kernel" ingress-placement-default
node tests/cluster/run.mjs "$kernel" ingress-placement
```

Each case sends one ordinary HTTP request through each node to the same stateless Worker. The Worker
returns its execution node as `{ nodeId: request.cf.nodeId }` in the response body. The runner prints
the execution node for each ingress. The default fixture serves each call on the receiving node.

To enable placement on all nodes for a new fixture, pass
`configureNode: () => ({ ingressPlacement: true })` to `Cluster`. The enabled smoke case also sets
`placement: { homeProbability: 1 }` so that all three requests go to the current Worker home,
including two requests forwarded to a peer. Later cases can choose their own placement settings
and use the same response field to see where each request ran.

Run `ingress-placement-saturation` and `ingress-placement-all-busy` through the same runner
to test deterministic readings at the node CPU threshold. These cases check that an
ordinary request skips busy nodes and executes once on the idle candidate, that a lost peer
open stops placement, and that explicit soft refusals can be revisited. The four-node all-busy case
checks that fallback rotates equal-health candidates and spreads sleeping roots across the three nodes from the
first pass. The `ingress-placement-unrelated-streams` case checks
that a second tenant's 24 idle response streams do not steer the hot Worker's overflow
away from their peer.

The separate [hot Worker placement measurement](../../docs/hot-worker-placement.md) uses ordinary
ingress near twice the measured single-isolate rate and compares another tenant's light-request p99
with adjacent quiet windows. Its driver runs on demand on a quiet test machine.

The same driver measures [one Worker above three-node capacity](../../docs/hot-worker-overload.md).
The `overload` mode calibrates the live cluster before and after the fixed-rate control and
overload windows. It records client replies through drain, per-node root slots, and placement counters.
The placement and overload modes score after each participating execution node has returned 550
validated warm-up replies from the compute Worker. A pinned calibration warms the home alone.

The `sustained` mode keeps the same Worker busy for ten minutes and counts validated replies per
minute by execution node. It uses 24 closed-loop lanes on one node with placement disabled and
72 lanes through a three-node ingress. The sustained readings start after six calls so the score
captures the change in rate. Run the two fixtures serially on a quiet host.

```sh
node tests/cluster/hot-worker-placement.mjs sustained "$PWD" "$kernel" build/hot-worker-node.jsonl 150000000 --one-node
node tests/cluster/hot-worker-placement.mjs sustained "$PWD" "$kernel" build/hot-worker-ingress.jsonl 150000000
```

### Threaded SQL deadline and disconnect

Run `node tests/cluster/run.mjs "$kernel" threaded-sql-deadline` with the matching Linux
kernel and release daemons. The case times HTTP and D1 statements and batches on its threaded owner,
including writes with a connected client. It checks the complete reply on a half-closed HTTP
connection and terminates an active HTTP writer with a TCP reset. Reads already queued behind
the interrupted writes must return the earlier confirmed value, with no additional SQLite opens.

### Long SQL isolation

Run this measurement on a dedicated Linux machine after finishing any builds and other load tests.
Use the verified kernel pin and the matching release daemons.

```sh
node tests/cluster/long-sql-isolation.mjs "$kernel" "$PWD/long-sql-isolation.jsonl"
```

The [manual GitHub Actions workflow](../../.github/workflows/long-sql-isolation-measure.yml) uses a
dedicated Ubuntu runner for the selected architecture. Set `ref` to the branch you want to measure.

```sh
gh workflow run long-sql-isolation-measure.yml --ref "$ref" -f architecture=linux-x86_64
gh workflow run long-sql-isolation-measure.yml --ref "$ref" -f architecture=linux-arm64
```

Each run uploads the JSONL report, measurement log and runner details.

The driver provisions a fresh single-node Compose cluster and uses `cowctl` to deploy the object
probe. On the Compose frontend network it offers 40 requests/s per probe in alternating quiet
and busy windows, three per condition. The same warm-up precedes each 30-second window.
Two probe paths read seeded rows through HTTP SQL on different databases.
One belongs to the tenant running the long statement and one belongs to a second tenant. The
third path calls a Worker Durable Object. Each busy window runs one SQL batch with a single
statement that reaches the wall deadline. A follow-up query checks that the batch rolled back.

The JSONL report includes client CPU and scheduling samples, owner dispatch records, durable thread
CPU samples, process identity, and WAL confirmation counters. The driver checks that each busy
probe completed during the statement and that all four targets ran in the same durable process
generation. It measures latency from the planned send time. Missed offers and errors rank above
successful requests, and extra misses or errors in the busy window fail the comparison. Each busy
window is compared with its adjacent quiet windows against the 5 ms gate in the
[design](../../docs/threaded-durable-processes.md#final-acceptance-gates).

### Threaded SQL default mailbox

Run `node tests/cluster/run.mjs "$kernel" threaded-sql-default-mailbox` on Linux x86-64 or arm64
with the matching kernel and release daemons. The three-node Compose fixture
enables threaded database placement on one owner. It uses the compiled mailbox limits, the default
process in-flight limit, and ordinary request deadlines. The case warms one database, launches 128
concurrent HTTP SQL requests through the control plane, and then launches 128 concurrent requests
to a Worker on a peer node. Its D1 binding routes all 128 calls to the same database owner. Each
request reads one seeded row by primary key. The case starts each burst with idle node admission
counters and requires all replies to contain the row, with the original threaded process generation
and no admission overloads.

A Linux ARM64 run with the Worker on the database owner served 121 of 128 D1 requests.
The other seven hit the historical 128-call root ceiling, which counted both Worker roots
and active database calls on that node. Running the Worker on a peer gives its roots a
separate node admission budget. [Maintainer decision](https://github.com/coworkerd/coworkerd/issues/91#issuecomment-7183434485)

### Threaded SQLite memory limit

For an ordinary-object latency and CPU comparison, use
`node tests/cluster/durable-object-sql-heap-measure.mjs "$baseline" "$candidate"`. The driver
uses the same daemon build at 100 requests per second in alternating kernel order and records
read and write latency, request counts and durable child CPU ticks. It verifies the actor
instance and every increment acknowledged by the output gate.

Run `node tests/cluster/run.mjs "$kernel" threaded-sql-memory-limit` with the matching Linux
binaries. The threaded owner uses a 1 MiB SQLite heap budget. The case checks repeated queries
below and above the budget, HTTP and D1 rollback, the confirmed `exec()` prefix, and recovery
on the same SQLite connection after sort, value size and reply size errors. It also forces a
WAL checkpoint and checks the child logs for allocator scope and accounting errors.

### Threaded SQL and CLI parity

Run `node tests/cluster/run.mjs "$kernel" threaded-sql-cli-parity` to run `sql-atomicity` with the
release daemon on all three threaded nodes. The case applies a `cowctl d1` migration,
imports a small SQL file, and restores both a SQL export and a published bookmark into new databases. It compares
the schema, migration ledger and confirmed rows, then writes through a D1 binding and reads the result through the
CLI. Owner dispatch records verify that the SQL calls reached the platform database in a threaded process.

### Threaded SQL limits

`threaded-sql-transaction-limit` sets the peer buffer on the threaded owner to allow a 254-frame
SQL transaction including the record envelope and RPC headroom. It
checks peer confirmation at the limit, HTTP 422 one frame over the limit, D1 batch rollback and the
confirmed `exec()` prefix. A follow-up write and read run on the same open database.

`threaded-sql-spill-limit` configures a threaded owner with 4 MiB per database and 5 MiB per
process. With a committed WAL already larger than the database budget it checks ordinary and
SQLite-initiated rollback, HTTP 507, D1 batch rollback and the confirmed `exec()` prefix. It inspects the live sort file under the durable storage directory
with the launcher off, then checks that a second database meets the process limit while the first
sort is open. It verifies both databases stay open and the spill charge returns to zero.

### Database placement across builds

`durable-threaded-database-admission` uses three homes on a threaded owner. SQL fills the homes and
refreshes the first database. A new database displaces the least recently used eligible one while a
third database waits for write confirmation with another query queued behind it. The case reopens the
displaced database and reads its previously confirmed row. It then holds all three homes busy and
checks the capacity refusal and recovery. A test fixture holds the final reservation past the
one-second deadline so the case also verifies that the refusal is counted and the home is reusable.
During that final probe, two WAL-blocked writes protect the other homes. There is exactly one
eligible victim, so the retirement count does not depend on retries choosing a second idle database.

`durable-threaded-database-admission-mixed` configures four homes and runs a serial SQL scan while
tenant objects from six definitions compete for the released homes in the same process.

The database placement case checks HTTP SQL and D1 in both directions, batch rollback, two
same-tenant databases in separate isolate copies of the same process generation before and after
idle release, and acknowledged writes recovered at a later shard epoch after either owner is killed.
The database release case checks public SQL on the release daemon with the default durable backend.

To measure idle WebSocket memory on fresh clusters:

```sh
node tests/cluster/websocket-memory.mjs "$kernel" local 3072
node tests/cluster/websocket-memory.mjs "$kernel" forwarded 3072
```

The probe sets the ingress ceiling to the requested sample size and raises the native process's in-flight limit
to accommodate all its invocation channels. It verifies the ingress and execution relay counts. It compares
median Linux `smaps_rollup` RSS with 32 and 3,072 idle connections to the same Worker and reports the delta per
added connection for the daemon and ordinary workerd process on each measured node.

### Threaded WebSocket message memory

Run the fixed local checks with cgroup v2. The first measures a bounded workload. The second
checks that a 3 MiB payload reaches the handler with the default descriptor mailbox and frame
budget; the payload is not part of the mailbox's 2 MiB descriptor allowance.

```sh
node tests/cluster/websocket-frame-memory.mjs "$kernel"
node tests/cluster/websocket-frame-memory.mjs "$kernel" --default-mailbox
node tests/cluster/websocket-frame-memory.mjs "$kernel" --maximum-message
```

The maximum-message mode uses the same eight connections and four pairs, with 32 MiB messages,
the default 128 MiB frame reservation and a 4 GiB node cgroup. All modes keep the mailbox default.

The measurement opens eight hibernatable connections from one tenant on `node-1`. The fixture
sends one 512 KiB binary message per connection, two at a time, with a 2 MiB node reservation
limit. A pong on each of the first two connections confirms that ingress processed the first
fragment. The reservation remains zero at that point. The existing adoption gate then holds both
complete messages with exactly 2 MiB reserved. When the gate opens, the handler acknowledges
the length and selected bytes of each message. Each wave returns the reservation to zero. The
node container has two CPUs, a 512 MiB memory limit and zero swap. It runs one ordinary and one
durable workerd child, with 32 in-flight places and no quarantine children.

RSS samples come from `smaps_rollup` for the same daemon and child PIDs throughout the run. The
sampler sleeps 5 ms between readings in the delivery check. The gated intervals use the maximum
of five samples each. The release interval ends with the last handler acknowledgement. Short
handoff transients may fall between samples. The container's `memory.peak` includes its processes,
file cache and other cgroup charges. It is measured separately from process RSS, which includes
resident shared pages. The client, control plane, storage and other containers are outside these
readings. The reservation accounts for message bytes after the managed relay receives them.

The following are historical 0.6.0 readings, before shared native sessions. Three fresh ARM64
Docker Desktop runs on an Apple M4 used Linux 6.12.76, the release daemon from
`4b8aa8f` and the verified `ad2ece2dcdd8` kernel series. All values are MiB.

| Run | Daemon, parked baseline | Daemon, first fragments | Daemon, reservation held | Daemon, gate release to acknowledgements | Daemon, drained | Daemon, sampled peak | Container peak |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 29.98 | 30.49 | 31.08 | 31.54 | 30.75 | 31.76 | 51.39 |
| 2 | 30.00 | 30.56 | 31.20 | 31.46 | 30.77 | 31.90 | 52.48 |
| 3 | 29.97 | 30.48 | 31.11 | 31.20 | 30.71 | 32.04 | 51.00 |

The ordinary child peaked at 55.55–56.73 MiB and the durable child at 54.29–54.41 MiB. All
24 messages were acknowledged with no refusal, process change or cgroup OOM kill. The independent
`durable-threaded-socket-frame-budget` case checks code 1013 and credit return at an eight-byte limit.

With the default 128 MiB node reservation and default home mailbox, a single 3 MiB message reached
home admission and was refused with `1013 Durable Object socket wake refused`. The durable child's
overload counter increased by one, the node frame-budget refusal count stayed at zero, and the
reservation returned to zero. Daemon RSS went from 29.84 to 32.42 MiB and the container peaked at
53.13 MiB. A separate 32 MiB pilot through the Worker's forwarded upgrade hit a Cap’n Proto traversal
limit in ordinary workerd before the managed handoff. These observations apply to that historical
pair, not the current shared-session mailbox. The current `--default-mailbox` check expects delivery
of the 3 MiB message, and the [maximum-message cases](#maximum-websocket-messages) check 32 MiB
text and binary delivery separately.

The [database home benchmark](../../docs/database-home-benchmark.md) compares the published Object and native
kernels through stateless Worker bindings. Its driver starts a single-node cluster for each side and records
latency, throughput, CPU time, live database counts and idle memory.

### Database throughput and CPU attribution

For the node main-thread stack profile, bare KJ HTTP comparison and in-flight
call measurement on the same four one-Worker paths, see the
[main-thread report and reproduction commands](../../docs/node-main-thread-profile.md).

The throughput mode of the database home benchmark runs the load generator inside the Compose frontend
network. It uses one node, one ordinary workerd process and one threaded durable child. Each trial starts
with a fresh cluster. Run the trial on an otherwise quiet Linux machine with the build tools above.
The [Linux throughput report](../../docs/database-throughput.md) records the exact product revisions and raw runs.

Build the current Object product to measure current throughput. The two products from
[the original comparison](../../docs/database-home-benchmark.md) use the archived driver
that prepared their Worker fixture. Their daemons and kernel pins come from their own checkouts.

```sh
# Run from the checkout containing this benchmark. Use absolute paths for the product checkouts.
object_main=$PWD
git fetch origin refs/pull/59/head
git worktree add --detach ../object-84 3cd208d51ebe78d1c19c7e7e7ec7e85cbf29e2dd
git worktree add --detach ../native-84 e88acea9a3630c67388dbccdd994b4d843a953eb
git worktree add --detach ../database-benchmark-driver 6f0c75fa55447c1a519a45de4a6d4a018f24254b
archived_driver=$(cd ../database-benchmark-driver && pwd)

measure() {
  local driver=$1 side=$2 checkout=$3 report=$4 kernel
  (cd "$checkout" && bash scripts/build.sh) || return
  kernel=$(cd "$checkout" && python3 scripts/fetch-kernel.py) || return
  COWORKERD_CLUSTER_BIN_DIR="$checkout/build" node "$driver/tests/cluster/database-home-benchmark.mjs" \
    "$side" "$checkout" "$kernel" "$report" --throughput
}

measure "$object_main" object "$object_main" "$PWD/throughput-object-main.jsonl"
measure "$archived_driver" object "$(cd ../object-84 && pwd)" "$PWD/throughput-object-84.jsonl"
measure "$archived_driver" native "$(cd ../native-84 && pwd)" "$PWD/throughput-native-84.jsonl"
```

Finish builds and other CPU or I/O work before starting a timed trial. Use `--throughput-smoke` in place of
`--throughput` for a short run through every cell. Each report needs a new filename. For hosted runs, repeat the
matrix on independent instances and preserve all the JSONL recordings. Record the runner label, CPU model and
vCPU count, memory, and any known competing load.

Each client keeps a connection available and issues one call at a time. A window warms its own route for
1.5 seconds, measures for 10 seconds and includes the final in-flight replies. One database gets 1, 8 or 32
clients through one Worker. Eight databases each have a separate Worker and get 8 or 32 clients in total,
divided equally. The benchmark allows 16 homes and gives each mailbox 64 events and 1 MiB to accommodate
the offered concurrency. It raises the node placement limits to 512 root and 1,024 nested invocations
and the process in-flight limit to 512 to give requests time to retire after their HTTP replies. The
report counts warm-up failures separately and requires all timed requests and all warm-up inserts to
succeed. The one-Worker controls return the same small body either directly or through a no-op Durable
Object. A read selects a seeded primary-key row. An insert changes one row and waits for local WAL confirmation
with zero configured remote peers. The driver verifies the confirmation counters and each affected table.

The `throughput-window` records include successful replies per second, latency percentiles, failures, Linux CPU
ticks for the four processes and their main and busiest threads, and aggregate Linux CPU activity including
background processes. A process or thread at 100% uses one logical CPU. Compare the host's busy cores with its
total logical CPUs, and check I/O wait, steal time, CPU pressure and any cgroup CPU limit when interpreting a
plateau. The diagnostic output and per-window verification counts follow the same report.

Set `COWORKERD_BENCHMARK_THREADED_SQL=1` to measure reads and inserts through the product's
threaded database mapping. The benchmark also supports archived builds that use the placement
test executable. The client uses D1 bindings and checks that each seeded
database has its own threaded home before measuring. To compare kernel builds, run both
`object --throughput` trials in one job with the same product checkout and binaries and
a fresh stack and report for each kernel. Point `COWORKERD_BENCHMARK_KERNEL_CHECKOUT` at
the product checkout with the tested kernel source pin when it differs from the product checkout.

### Threaded SQL process memory

`node tests/cluster/run.mjs "$KERNEL_DIR" threaded-sql-process-memory` exercises the
threaded database mapping with a 112 MiB configured process budget. It checks that three open
databases reserve 3 MiB of SQLite heap. An atomic batch exceeding shared headroom rolls back and
returns retryable HTTP 503 `OVERLOADED`. The same child serves the confirmed row and accepts the
query after idle retirement returns the reservations. The separate `threaded-sql-memory-limit` case
checks HTTP 422 `SQL_MEMORY_LIMIT_EXCEEDED` at the database cap.

### Fatal attribution with the test kernel

In the imported Linux kernel checkout, build the separate shared-cage test executable and run the focused
kernel test. Then pass the test executable to the cluster runner from the product checkout.

```sh
(cd workerd && bazel build --config=release //src/workerd/threaded:coworkerd-threaded-fatal-test \
  '//src/workerd/threaded:threaded-server-test@' && \
  bazel test --config=release //src/workerd/threaded:fatal-attribution-test@ \
    //src/workerd/threaded:fatal-attribution-scope-test@)
for title in 'fatal record identifies' "the isolate's registered V8 fatal" \
    'the ordinary role registers the process-wide'; do
  line=$(grep -n -F "KJ_TEST(\"$title" workerd/src/workerd/threaded/threaded-server-test.c++ | cut -d: -f1)
  workerd/bazel-bin/src/workerd/threaded/threaded-server-test@ --filter="threaded-server-test.c++:$line"
done
COWORKERD_CLUSTER_FATAL_TEST_BINARY="$PWD/workerd/bazel-bin/src/workerd/threaded/coworkerd-threaded-fatal-test" \
  node tests/cluster/run.mjs "$kernel" fatal-attribution
```

The fixture mounts a read-only controller directory into one node. The controller selects the process and
Worker before issuing a normal HTTP call. The synthetic event hook exists only in the test executable. The first confirmed
exit is an API check that V8 reports through the isolate's fatal handler, so the case also fails when another
handler replaces the kernel's; the node logs V8's own location and message for it. The last one fails the same check
while the Worker loads cold in a new quarantine process, after its top level ran, where only the load's own scope
names the Worker.

To measure concurrent recovery on a fresh three-node cluster with default membership and rebuild settings:

```sh
node tests/cluster/recovery.mjs "$kernel" 200 loss
node tests/cluster/recovery.mjs "$kernel" 1000 loss
node tests/cluster/recovery.mjs "$kernel" 200 restart
```

The fixture writes distinct values to objects on 16 shards owned by one node. It kills that node and reads
back every confirmed value. The restart mode starts the same container on its original volume immediately
after the kill. Output includes the time from the kill request to detection or restart readiness, first,
median and last successful reads, and samples of lease and recovery counters. The 200-object loss case
requires all reads within 55 seconds of detection. To time an earlier build without that assertion, set
`COWORKERD_RECOVERY_MEASURE_BASELINE=1` and point `COWORKERD_CLUSTER_BIN_DIR` at its Linux binaries.

### Database first access and node loss

Build the daemons and launcher as above. Run each workload in its own quiet measurement window and
save the output. Each command starts a fresh cluster.

```sh
node tests/cluster/database-first-access.mjs "$kernel" cold | tee cold.log
node tests/cluster/database-first-access.mjs "$kernel" loss 100 | tee loss-100.log
node tests/cluster/database-first-access.mjs "$kernel" loss 500 | tee loss-500.log
node tests/cluster/database-first-access.mjs "$kernel" loss 1000 | tee loss-1000.log
node tests/cluster/database-first-access.mjs "$kernel" loss 2000 | tee loss-2000.log
```

The cold probe sends one `SELECT 1` to each of 200 untouched D1 databases serially, then sends
200 queries at once to a second untouched set. It uses one node and sends SQL to the peer endpoint
used by the control plane. The node times root writer installation from preparation to process
registration. The probe records the distribution and samples active and queued file jobs.

The loss probe seeds one confirmed row in each database on one owner. Every database has its own
namespace and shard. The probe selects namespaces that default placement assigns to the original node
and then evenly to the two survivors. It sends `SIGKILL`, waits for both survivors to detect the
lost owner, and issues all reads. The 1,000- and 2,000-database workloads start 100 clients every
20 ms. The probe retries at 250 ms after unsuccessful responses. It checks every saved value and
root installation on its expected successor. The probe records additional installs and the durable process
generation and exit count at each end of the run, along with watchdog details, installation times,
and the durable log, shard, and membership clients' object-store counters. Read times start at the kill
request. Percentiles use nearest rank. The loss probe requires zero extra rebuilds and zero durable process
exits. At 2,000 databases it requires the first read within 40 seconds and the last within 100 seconds of
detection. Set `COWORKERD_RECOVERY_MEASURE_BASELINE=1` to collect these observations on an earlier build.

The pre-change measurement used `c5e8524` with a timing-only patch that logs the wait from requesting
an epoch metadata permit until it is granted. Apply the patch in a separate baseline checkout. The
driver sums the two source-epoch waits for each database in the 500-database run. Those waits
can overlap the missing-owner deadline, and databases wait concurrently across the two survivors.

```sh
baseline="$PWD/../coworkerd-db-first-access-baseline"
git worktree add --detach "$baseline" c5e8524
git -C "$baseline" apply "$PWD/tests/cluster/database-epoch-gate-baseline.patch"
(cd "$baseline" && bash scripts/build.sh && cmake --build build --target coworkerd-launcher)
COWORKERD_RECOVERY_MEASURE_BASELINE=1 COWORKERD_CLUSTER_BIN_DIR="$baseline/build" \
  node tests/cluster/database-first-access.mjs "$kernel" loss 500 | tee baseline-loss-500.log
COWORKERD_CLUSTER_BIN_DIR="$baseline/build" \
  node tests/cluster/database-first-access.mjs "$kernel" cold | tee baseline-cold.log
```

The original first-access runs used the same ARM64 Docker Desktop VM (Apple M4 host, 10 CPUs and 7.75 GiB
assigned to the VM), SeaweedFS 4.48, default durable settings, release builds with Clang 19.1.7,
and the pinned [ARM64 kernel archive](https://github.com/coworkerd/coworkerd/releases/tag/kernel-v1.20261114.1-3aa588b669ff-run-45491272877-1).
The progressive-recovery runs and the `5e8ae88` takeover baseline used the same setup with the
[current pinned archive at that revision](https://github.com/coworkerd/coworkerd/releases/tag/kernel-v1.20261114.1-f3e7281d2642-run-45616161948-1).
The client ran on the host through Docker's loopback port forwarding. See the per-window VM pressure
and client load samples in the output. The [0.6.4 installation guide](https://github.com/coworkerd/coworkerd/blob/v0.6.4/docs/guide/install.md#database-recovery-after-a-node-loss)
lists the recovery results.

## Measured time and resources

A fresh GitHub-hosted Ubuntu 24.04 x86-64 runner with 4 vCPUs, 15.3 GiB RAM, Docker Engine 28.0.4 and Compose
2.38.2 passed all six cases in 149.6 seconds, including image build, cluster startup and teardown. Building the
daemons from a fresh checkout took another 2 minutes 30 seconds. The complete Linux CI job, including package
installation and the unit tests, took about 8 minutes.

The five running containers used about 586 MiB combined in the sample just after cluster startup. The `build/`
tree, including the unpacked kernel and test binaries, occupied 470 MiB. Allow additional disk for the kernel
archive, Docker images and temporary volumes. These are observed values from the
[hosted run](https://github.com/coworkerd/coworkerd/actions/runs/44911045714/job/136866725293#step:14:15).

## Failure diagnostics

For a failed case, `build/cluster-diagnostics/<project>/<case>/` keeps the failure report, Compose status
and logs, and each node's workerd logs after teardown. HTTP status checks and JSON parse failures include
the response body in the failure report. A failed `cowctl deploy` also retains its stderr
phase markers in `failure.txt`, including when the harness terminates it at the 60-second
command limit. The last marker distinguishes state lookup, project conversion, archive
assembly, version submission, node convergence and temporary file cleanup. Version submission
includes waiting for the HTTP response, so that marker alone cannot distinguish the control
plane's publication, trial load and manifest operations. Set `COWCTL_DEPLOY_PROGRESS=1`
to enable the same markers in a standalone run.

Launcher cases also keep `kernel-seccomp.log`. On the Linux Docker host it records seccomp audit lines
since the cluster started, including the kernel's syscall number and audit architecture when available.
The file records when a log source was inaccessible. Compare its timestamps with the denials in
`compose.log`. Audit PIDs are host PIDs.

On the hosted kernel archive job, download `cluster-failure-<arch>-<attempt>` from the workflow run to
get those files and the cluster runner's combined output in `cluster.log`.

When that job fails after the kernel itself was built, `kernel-unverified-<arch>-<attempt>` holds the
two kernel binaries for local development. They passed the kernel's own tests and no product check, are
kept for three days and are never published. Restore the executable bit after the download.

The same binaries can run every cluster shard of a product commit before an archive exists. Dispatch
`cluster-count.yml` from the default branch with `source_commit`, the `kernel_run` id of that failed kernel
build and, when it was re-run, `kernel_attempt`. Each shard job ends with a `COUNT` line: how many of its
cases passed, failed, ended the runner or did not run. When one case ends the runner before its totals, the
cases it did not reach run one at a time. It is a count and gates nothing. The launcher cases fail there by
design, because the syscall tables come only with a published archive.

## Cases

| Case | Product behavior whose regression fails the case |
| --- | --- |
| `deployment` | A new Worker version never reaches one of the three nodes, or an ingress continues to serve the previous version. |
| `websocket-admission` | The fixture starts with a soft descriptor limit of 1,024 and sets one ingress to two places. Two tenants fill it, and a third upgrade gets a retryable `503 WEBSOCKET_NODE_CAPACITY` before dispatch. A clean close, disconnect after upgrade and a declined handshake release places. A FIN during a pending upgrade returns its place promptly. Ordinary HTTP and another ingress keep serving. |
| `live-request-lease` | A fully connected HTTP client receives the complete 120-second stream, including results from a Service Binding, a nested Durable Object and a retained RPC target. Total measured tenant CPU stays under 150 ms. |
| `disconnected-request-lease` | A reset cancels foreground work when no `waitUntil` is registered, notifies `request.signal` before headers, and cancels a response body after headers. Registered work can still make a child call inside the single drain window. No work can produce a write after the cutoff. |
| `graceful-close-request-lease` | A FIN on a silent request with complete headers triggers `request.signal` promptly. Registered work can write inside the shared drain and is canceled at its cutoff. |
| `response-drain-request-lease` | The streamed body reaches EOF while root and child background work remain live. Both can write near the deadline and both settle at the same ingress cutoff. |
| `bounded-child-request-leases` | Three batches release their HTTP, JavaScript RPC, and Durable Object leases across nodes while the root stays live. Each batch also covers a thrown RPC, a canceled response and a fixture failure before dispatch. |
| `peer-partition-request-lease` | A paused peer with an open TCP connection produces `RESULT_UNCERTAIN` within the watchdog window. The resumed callee releases its old call and cannot write. |
| `silent-request-lease` | A client isolated at the network layer is released by the configured TCP keepalive. |
| `actor-request-lease`, `threaded-actor-request-lease` | An object timer between events can fetch and start a fresh object call tree. The first variant includes a D1 call. A callback taken over by a newer event uses that event's lease. |
| `threaded-alarm-wall-time` | The threaded dispatcher ends and retries an alarm at the test-shortened wall limit. |
| `sql-atomicity` | A successful SQL batch loses a write, or a write from a failed batch is visible after the duplicate-key error. |
| `cpu-isolation` | A CPU-bound Worker escapes the CPU watchdog, returns an error other than `503 CPU_LIMIT_EXCEEDED`, or makes another Worker in the same process wait for it. |
| `process-replacement` | Killing an ordinary workerd process marks a tenant without evidence, leaves its slot unavailable, or prevents the replacement from serving the next Worker request. |
| `fatal-attribution` (test kernel) | A confirmed fatal exit fails to route the tenant's next call to quarantine, a peer fails to apply the suspect mark, a repeat exit affects the ordinary process, an unrelated tenant fails to recover, shared-cage exhaustion marks the last allocator, an exit through V8's own API check or one during the load stays unattributed, or V8's diagnostic is missing. |
| `log-quota` | A node keeps too many log lines per second, discards another tenant's lines, keeps an older line over the tenant's byte budget, or returns a shortened line without `truncated: true`. |
| `tenant-log-delivery` | A stateless Worker's last `waitUntil()` log survives a delayed POST. An unanswered POST closes within the response drain limit, and a CPU abort releases another in-flight POST on the same process generation. |
| `durable-cache-preview` | Four databases on three nodes exceed a small disk limit. Match pressure reports to the writes, check that their local files remain and read back the values. Actual reclamation and recovery after removal remain open in #952. |
| `durable-peer-ack` | An HTTP reply and a JS RPC result wait while both replication peers hold positive append acknowledgements. After the acknowledgements are released, each write completes and reads back its value. A separate object serves reads during the hold. |
| `durable-drain-traffic` | Issue a read and a write every 500 ms through the third node across five stops and returns of a non-owner partner. Check every first response, a pair while offline, the exact counter, an admitted call on the draining node, lease removal and the unchanged term. The named-only `durable-drain-traffic-50ms` project runs the same checks every 50 ms through the Durable acceptance measurement workflow (`scope: drain-50ms`). Automatic shard coverage awaits the confirmation-rate work in #983 and #985. |
| `durable-drain-finish` | In the isolated project, kill the owner after a partner announces drain. Require a takeover and a confirmed increment while that partner still drains. |
| `durable-rolling-release` | Stop each node for maintenance while another node serves the same object. Count and print retries, up to three per request explicitly refused before execution. Check the owner's release, the successor and the absence of a takeover mark. |
| `durable-change-partners` | Stop and restart a partner. Count and print retries under the same rule as rolling release. Check a continuation by the same owner and registration, the same live object instance and the same cut. |
| `durable-continuation` | Change partners while a hibernatable WebSocket is parked and answering auto-responses. Wake the same socket and check its attachment. Add an ordinary WebSocket and change partners twice under facet reads and writes. Check both instance IDs, both connections, the owner registration and all cuts. Count retries as in rolling release. |
| `durable-sole-return` | Write while alone, kill the owner, bring back both peers and check for refusals and an unchanged chain. The returned owner continues the term and reads only the original value. |
| `durable-retained-facet-return` | Kill the only node before its facet log reaches the bucket. Check continuation of the old term and the last confirmed root and facet values on restart. |
| `durable-retained-facet-departure` | Stop the restarted node before any object request. Check release and publication of the old facet log while stopped, then read both values after another start. |
| `durable-deleted-facet-return` | Delete a facet, kill the only node and restart. Check the root value, the permanent mark and an empty database at a new number when reusing the name. |
| `writer-facet-deletion-return` | Hold the permanent facet mark's reply and kill the only node before it can settle the local stream. Restart on the same volume and check continuation, the sibling, a fresh number for the reused name and no writes to the deleted database. |
| `writer-facet-select` | Hold a cold facet listing past the SELECT budget with no partners. Check a neighbor, a joined retry, deletion and clear, then recovery after killing the node during the open and after installation. |
| `durable-old-directory` | Start a separate node process with the cluster binding of a format-1 directory and check the refusal and unchanged binding. |
| `durable-store-pause-lease-return`, `durable-store-pause-lease-return-short`, `durable-owner-pause-lease-return-short`, `durable-store-pause-lease-return-single-node`, `durable-store-pause-lease-return-websocket` | The object store, or only the shard owner's node, is paused for twice the time after which a member is removed, with the node defaults and with short membership settings. Every paused node registers a new epoch in the same process. Every node must then serve the object written before the pause again without a restart, keep serving it, and accept a new write that every node reads. The single-node case runs the same checks on one node, where the owner's term has no partners. In the WebSocket case a client holds a hibernating WebSocket to the object across the pause; afterwards no node still waits for writers of the earlier registration, and a new WebSocket reaches the object. |
| `durable-takeover` | After the owner is killed during concurrent writes, another live node must take ownership in a later epoch and recover every write for which the client received a complete success response. Writes without such a response may survive or be lost. The case detects premature acknowledgements that lead to lost writes in the run. It measures neither a recovery deadline nor survival after multiple node losses. |
| `durable-slow-holder` | After owner loss a TCP relay holds a live partner's finish replies. The successor reports one of two answers and the missing partner, refuses reads across a full membership loss window, then opens the same candidate and reads the confirmed value when replies resume. |
| `durable-threaded-rotation-recovery` | HTTP and RPC replies on a threaded owner wait for peer acknowledgements while another home serves a read. Rotation waits for a gated write, and clean rotation, a cut WAL socket, and rotation of a stopped child must reopen confirmed data. A due alarm survives its owner's drain and fires on a successor. The restarted threaded node then confirms a write as a peer and recovers it in a later ownership epoch. |
| `durable-threaded-database-alarm` | Two shard owners each clear a real alarm on `SqlDatabase`. After the owner's durable process rotates, the database still reads its saved SQL row, holds no alarm and receives no further dispatches for it. The test executable supplies the setup and observation requests. |
| `durable-threaded-database-accounting` | Public SQL on two shard owners is attributed to the same database Worker in admitted executions, dispatch logs and native metering. A non-database platform object on the threaded owner uses the same tenant's platform Worker. |
| `durable-threaded-takeover` | The owner-loss workload runs on three threaded nodes, with positive peer acknowledgements held at the moment of owner loss. Every fully acknowledged write must survive takeover. |
| `durable-platform-definition` | A separate node executable installs fixture definitions for two tenants. Ordinary bindings reach the shard owner's build across two builds. Copy tokens show warm reuse within a tenant and isolation across tenants. A platform object runs an alarm, reopens after idle release, and recovers every acknowledged SQL write after owner loss. |
| `durable-threaded-fence` | A paused old owner has positive acknowledgements withheld until a live node acquires a higher shard epoch. Releasing the acknowledgements before the confirmation deadline must never return success to that old owner's write. The old owner drops the fenced term. The successor reads the earlier confirmed value and the second write flushed by both partners. |
| `durable-threaded-alarm-retry` | With a 16 ms initial delay in the test daemon, a handler throws before rescheduling at least eight times. Deploying the repair lets the same alarm fire through the real kernel with `retryCount` 6 and clears the extended retry. |
| `durable-threaded-alarm-fence` | A nonretrying abort clears its schedule, and a constructor exception consumes retries with backoff. When both partners flush an alarm clear and hold their replies through takeover, the old owner cannot return success. The successor recovers both that clear and a previously confirmed clear. An untouched schedule on the same shard fires exactly once, and a rescheduled alarm does not fire at its old time. |
| `durable-threaded-object-sqlite-heap` | A 1 MiB fixture rolls back synchronous and asynchronous SQL transactions, including a caught refusal followed by a KV write. A single refused write preserves the object for a later write. A rollback of earlier writes or pending alarm changes fails the response and preserves confirmed storage. The fixture checks two idle trims on an open ordinary WebSocket, then opens objects one at a time to measure 256 simultaneously open connections. It checks idle and close credits and confirmation for an object with a retained cursor. |
| `durable-threaded-object-sqlite-process-memory` | A live ArrayBuffer consumes shared process headroom. A larger SQL allocation rolls back with a retryable `OVERLOADED` exception and the original connection still serves a read. |
| `durable-threaded-migration` | An open stream stays on its original version until the drain expires. A request still waiting for headers receives `DO_CODE_UPDATED` with an uncertain result and its confirmed write occurs once. The old RPC capability and WebSockets close, including a parked facet socket whose startup options are discarded across the definition change. The renamed class keeps its namespace, ID and confirmed storage and handles an alarm due during the drain. Class deletion removes the namespace from admission. |
| `durable-threaded-hibernation` | Two root connections and a nested facet connection park together and answer ping and automatic replies with zero actor sessions. The facet parks again after a root-only residency, then receives its frames in order and reaches the original bindings. An HTTP reopen verifies constructor-visible socket state. The case also checks startup option limits, unforwarded upgrades, facet abort and deletion, and fencing after a shard takeover. |
| `durable-threaded-socket-frame-budget` | With an eight-byte budget, a four-byte message uses all reserved bytes while its parked socket waits for adoption. A second socket receives `1013` and its object receives the close event. When adoption resumes, the first delivery returns the reservation and a subsequent binary message round-trips unchanged. |
| `durable-threaded-retirement` | A controllable home clock drives the ordinary socket deadline and the pending-work cutoff while a hibernatable transport survives with its attachment. The case exercises the HTTP-upgrade requirement, a send queued before the 101 response, a mutation during parking, and timeouts before and after park and adopt transfers. It also tests a reset while parked, a reset while attached, and a slow write before and during a park refusal. |

Tests deploy code with `cowctl` and observe the product through ingress HTTP, `/v1` and documented management
endpoints. The fixture disables stateless ingress forwarding so the CPU and process tests exercise the receiving
node's single ordinary slot. Docker delivers the two `SIGKILL` faults. The owner-loss case runs last. It sends
unique write IDs to one Durable Object through a surviving node, with up to 16 concurrent requests. The test
requests the owner kill after the first 16 successes while writes are still pending. It drains the outstanding
requests, reports the number of successes out of all writes sent, and checks the recovered IDs after the regular
membership expiry and recovery intervals.
