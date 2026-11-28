# Patches

Coworkerd runs upstream [workerd](https://github.com/cloudflare/workerd) with a thin series of patches.

| Path | What it is |
| --- | --- |
| `workerd/UPSTREAM` | The upstream tag and commit the series applies to (`v1.20261114.1`, `3d3093c8`) |
| `workerd/series` | The order of the patches |
| `workerd/0001-native-binding.patch` ... | One patch per file; the header of each states its purpose |
| `kj-http-abort.diff` | A change to Cap'n Proto's KJ that `CMakeLists.txt` applies when it builds the daemons: KJ's HTTP entity writers honor `abortWrite()`, so a response that fails midway ends with an error instead of looking complete |
| `capnp-http-upload.diff` | The node's HTTP-over-Cap'n Proto adapter can own a borrowed body through upload acknowledgment and release it while the HTTP reply is pending |
| `kj-peer-half-close.diff` | Exposes a peer's write-side shutdown without consuming any input so ingress can cancel an HTTP response when the client sends FIN after the request is complete |

## How the series is maintained

- **The fork.** The patched workerd is the fork [coworkerd/workerd](https://github.com/coworkerd/workerd): one branch
  per upstream tag, `coworkerd-<tag>` (now `coworkerd-v1.20261114.1`), which contains the ordered patch commits plus the v95 follow-up to 0010. Feature branches carry additions until they are merged into the tag branch.
  `patches/workerd/` is exported from that branch so that every change to workerd can be reviewed here; a change to
  the branch and its exported copy go into the same change of this repository.
- **Thin patches.** Changes normally stay in `src/workerd/server/` (`scripts/workerd-patches.py` checks it), with explicit
  exceptions: `0015-rpc-invocation-identity.patch` may also change `src/workerd/api/worker-loader.h`,
  `src/workerd/api/worker-loader.c++`, `src/workerd/io/io-channels.h`, and `src/workerd/io/io-channels.c++`.
  These hooks carry an owned invocation identity from the trusted platform loader to each dynamic entrypoint;
  they do not change request lifetimes or accept identity from tenant headers, props, or logs. The exception is
  bound to that patch and those exact paths. Outside the named path exceptions, patches remain limited to the server directory; IoContext,
  V8 and the general RPC protocol are outside this exception. A second explicit exception,
  `0016-rpc-code-parent-death.patch`, changes `src/workerd/jsg/util.c++` at one conversion hook and
  `src/workerd/jsg/BUILD.bazel` to build our `coworkerd-rpc-code.h` and `coworkerd-rpc-code.c++` helpers there.
  The hook sets a platform error's `.code` from exception detail ID `0xc6f4a09d8b3e2175`, shared with the
  node's `common/rpc-error.h`; it never infers a code from an application message. That patch also watches
  the inherited parent pipe through the existing channel startup I/O provider in our server helpers.
  A third explicit exception, `0043-v8-sandbox-per-isolate.patch`, changes V8 through the fork's
  `patches/v8/0055` and `0057`, the build configuration (`.bazelrc`, `build/deps/v8.MODULE.bazel`),
  four jsg hooks (`jsg.h`, `jsg.c++`, `v8-platform-wrapper.h`, `sandbox.h`, `sandbox.c++`,
  `setup.c++`, `BUILD.bazel`) and the threaded server of 0042; see its section below.
  For the threaded durable test role, `0047-durable-test-events.patch` lets the embedder pass an
  absolute thread CPU deadline to SQLite through `src/workerd/util/sqlite.{h,c++}`. The existing
  constructor continues to use the shipped SQL accounting.
  `0048-durable-event-cpu.patch` adds opt-in api/io/jsg hooks that carry delivered-event CPU
  accounting and lease authority through actor entry and asynchronous callbacks.
  `0081-threaded-durable-storage.patch` connects the threaded server and its Bazel target to the
  inherited WAL channel. Its two SQLite utility changes report a synchronous connection close to the
  embedder only after SQLite confirms that no dependent handles remain.
  Patches 0100, 0101 and 0104 dispatch node-authorized alarm events on threaded homes. Their
  `io/actor-sqlite.{h,c++}` hooks require an exact confirmed alarm time at entry and publish alarm changes
  after WAL confirmation for this host. The storage fixture holds confirmation to test these guarantees.
  Patch 0102 tracks pending I/O and wait-until work on the threaded home and separates local
  WebSocket transport lifetime from other background work. Its embedder hooks live in
  `io/io-context.{h,c++}`, `io/worker.{h,c++}` and `api/web-socket.c++`.
  Patch 0103 keeps the parked WebSocket transport on the node and restores it on a validated
  threaded open. The hooks in `api/http.c++`, `api/web-socket.{h,c++}` and
  `io/legacy-hibernation-manager.{h,c++}` connect native upgrades, attachments and handler delivery
  to the threaded server's private socket control protocol.
  Patch 0105 sends a targeted code-update reset over the threaded WAL channel when a definition drain expires.
  Patch 0106 transfers sockets before canceling expired work, reports actor resets on the same WAL channel,
  and bounds socket-control calls. Its API and I/O hooks keep pairs local until an actual upgrade and account
  for their transport separately from pending application work.
  Patch 0107 blocks socket mutation during the saved-state handoff, resolves interrupted adoption,
  and requires an HTTP upgrade for threaded hibernatable pairs. Forced session cancellation is scoped
  to a code-update reset.
  Patch 0122 cancels home tasks, destroys resident roots, and cancels facet drains queued by those roots.
  The actor index and WAL Home stay live through actor cleanup, shipper deregistration, and SQLite close.
  It changes only the threaded server and its tests.
  Patch 0123 reserves a durable storage identity before its WAL scan. A replacement tree waits for
  the previous root and facets to confirm SQLite close. The SQLite wrapper reports final close even
  when reset already closed the handle and failed to reopen it. When close remains unconfirmed,
  further preparations for that identity return `DO_UNAVAILABLE` for this generation.
  The private threaded start reply lets the node report the refusal with `dispatched: false` and
  `retryable: false`.
  `durableAdmission.unconfirmedCloseIdentities` counts the affected identities, and the node's
  existing generation-exit check protects the next child.
  Patch 0124 reserves one pending notification per type for each of up to 4,096 live WAL
  registrations per Home. This bounds a Home to 24,576 notices and 1 MiB of break text.
  Placement skips a full Home for new trees and keeps existing routes. If capacity runs out
  after placement, the start reply marks the refused root as unexecuted and retryable. An
  already executing call that tries to open a new facet receives the storage capacity error.
  The Home retains open results, the first break reason, and each close reason in arrival order.
  Repeated checkpoint requests share a slot, and a newer seal replaces the pending seal for that
  open. Write acknowledgements still settle by request ID on the session. SQLite close still
  queues `CLOSED` ahead of any replacement `OPEN` for that storage identity.
  Patch 0185 measures wall time under the isolate lock for threaded stateless Workers. The JSG lock
  notifies the existing isolate observer at acquire and release. The threaded lifecycle publishes
  a bounded sliding-window reading for each loaded isolate.
  Patch 0186 clears the window when stateless initialization completes, before the slot is published
  to request threads and the lifecycle sampler. It changes the threaded server, its test, and
  `src/workerd/threaded/isolate-busy.h`.
  Patch 0199 collects deferred actor handles after the owning home has no actors or reserved
  trees. It then drains the home's TCMalloc thread cache. The durable pool manager waits until
  the process has no trees and returns free page-heap spans outside the routing and isolate
  locks. TCMalloc can subrelease portions of huge pages during that trim, and its usual demand
  intervals resume afterwards. Warm copies stay available for later requests. The patch changes
  the threaded server, its test and its Bazel file.
  Patches 0130 through 0134 add fatal attribution and bounded diagnostics to the ordinary and
  quarantine threaded roles. They change only the threaded server, its tests and its Bazel file.
  Patch 0108 parks facet sockets in the same tree-wide handoff as root sockets. Its HTTP and
  WebSocket hooks carry a native upgrade through local facet fetches. The legacy hibernation manager
  and the threaded host validate the upgrade against the tree that staged it.
  Patch 0109 reads raw WebSocket bodies in `src/workerd/threaded/threaded-server.c++`. The existing
  invocation descriptor supplies the event type, expected length and control metadata.
  Patches 0150 and 0151 recognize the platform Durable Object definition on the threaded host. The host checks the
  tenant and local definition pin before the home uses the existing package compiler and actor path.
  Both patches use `threaded-server.c++` and `threaded-server-test.c++` in `src/workerd/threaded/`.
  Patch 0170 validates an object-specific copy key for platform databases and permits the
  built-in package's SQL compatibility flag. It uses the same two files.
  Patch 0171 passes a per-request wall deadline and session disconnect check from the threaded
  database home into the existing SQLite execution scope. It extends the SQL API's experimental
  hooks for checking the same deadline from the platform class before returning results.
  Patch 0172 starts the threaded WAL confirmation clock after the synchronous SQL turn and lets
  the platform database's output-gate watchdog cover both windows. The `io/worker.{h,c++}` hook sets
  that watchdog when the database home is created. The home finishes delivering a database reply
  before it starts the next queued SQL event.
  Patch 0173 bounds the platform database's WAL frame writes using the capacity supplied by the node.
  The SQLite VFS checks the frame span, and the SQL transaction returns a limit refusal after rollback.
  The storage actor still owns confirmation of successful commits.
  Patch 0175 keeps WAL cleanup out of exception unwinding and tests a group of individually
  valid SQL transactions whose frames require more than one record.
  Patch 0174 releases an empty platform database copy when the last root retires. It changes
  the threaded server and tests the home-reservation guard.
  Patch 0176 reserves `<tenant>/__databases` for the product SQL class's execution and metering
  while the platform definition still supplies its code and isolate copy key.
  Patch 0177 reclaims the least recently used eligible database when opening another
  needs a home or a process reservation. The home closes the actor and releases its copy
  before admission retries.
  Patch 0178 settles platform SQL interruptions and removes any WAL tail spilled by the aborted
  transaction. It keeps SQLite storage failures on the critical error path.
  Patch 0179 sizes the default object mailbox for ordinary request bursts in
  `src/workerd/threaded/threaded-server.c++`.
  Patch 0181 marks a refused cold-copy reservation on the private threaded durable bootstrap. The node
  uses that detail before it receives an event dispatcher to confirm that the operation never ran.
  Patch 0182 uses SQLite's per-connection allocator meter for threaded platform databases.
  A local heap refusal rolls back the current transaction and preserves the open connection.
  Patch 0183 bounds uncommitted WAL and live SQLite temporary files across each threaded
  platform database and its durable process. The SQLite VFS charges write extents and the
  platform transaction settles spill refusals on the open connection.
  Patch 0180 recognizes recorded database reservation returns at expiry, protects the returned
  preparation credit after routing retirement, and counts lent heap headroom in the replacement band.
  Patch 0184 adds each platform database's SQLite heap to its copy's process memory reservation
  in 1 MiB steps. The hooks use the existing allocator scope in `src/workerd/util/` and the copy
  accounting in `src/workerd/threaded/`.
  Patch 0187 applies the same heap meter to ordinary threaded Durable Objects. A failed
  allocation in user SQL rolls back the active storage transaction and returns a catchable
  error. The connection continues to use the existing threaded WAL close contract.
  Patch 0188 extends admission-time idle retirement to ordinary trees. The threaded server selects a tree,
  and its home rechecks live work before closing it and returning its routing credit. Patch 0189 extends
  the native test to exercise a new event arriving after the home last reported the object idle.
  Patch 0200 reserves one thread, descriptor credits and memory for each home on demand.
  It reuses the least recently used home when all its trees remain idle through the home loop's
  final check. It changes the threaded server and its native tests.
  Patch 0201 returns empty home threads and their reservations, preserves the database
  replacement credit in routing, and reports the resource
  that refused a durable preface. An already fenced home remains selected until its trees
  and copy release. It changes the threaded server and the durable admission table and tests.
  Patch 0202 reports copy-budget pressure during source and event preparation as a pre-execution
  refusal. It checks the event's copy credit before opening a new actor or SQLite connection.
  Patch 0203 keeps an established root's existing copy credit when the new-admission budget is full.
  Patch 0204 releases a cold copy and home after the last preparation ends without publishing a root.
  Patch 0205 bounds the home retirement selection and lets the original owner finish parking and WAL work.
  It waits for WAL registrations before exiting a home and releases a warm spare before charging its replacement.
  Keep implementation in our helpers and upstream hooks small so that following upstream stays manageable.
- **Following upstream.** About every four weeks, and at once when V8 has a security fix: a multi-tenant platform
  runs mutually untrusting code, and lagging behind upstream is itself an exposure. V8 patches, if any are needed, go
  into the fork's `patches/v8/`, where upstream keeps its own.
- **A contract with the daemons.** The patches and the node change together (the CPU limit's parameters, the culprit
  reports and the descriptors workerd inherits are a contract between them), and a release's `VERSION` names the
  upstream tag and the series it was built from.

`0140-invocation-budget-identity` carries the active event's trusted identity to the node's egress service and
the legacy Durable Object binding shims. The threaded server also includes the calling object's identity on a
Durable Object call so the node can count object hops. Its Rust paths are `server/root_loader.rs` and `server/bridge.rs`.
`0142-hold-invocation-budget-through-drain` keeps the node's budget alive while the kernel holds the incoming
request, including its existing background drain. An alarm carries its event identity, and the current incoming
request inherits background work when the request that started it has drained.
`0143-release-durable-budgets-over-parent-socket` keeps the budget attachment on the incoming request's observer
reference. The legacy root loader forwards that token from the platform wrapper to the selected root. Threaded
Durable Object processes return finished budget tickets on their existing parent-liveness socket.

## Working on the series

`scripts/workerd-patches.py` goes back and forth between the files here and commits in a workerd checkout (by default
`workerd/`, which this repository ignores):

```sh
git clone https://github.com/cloudflare/workerd.git workerd
git -C workerd switch --detach "$(sed -n 's/^tag=//p' patches/workerd/UPSTREAM)"
python3 scripts/workerd-patches.py import     # import the patch files (apply: stage without commits)
python3 scripts/workerd-patches.py check      # the checkout is exactly UPSTREAM plus the series
```

To follow a new tag, rebase the commits onto it (in the fork, as the branch `coworkerd-<new tag>`), resolve conflicts
keeping only hooks in upstream files, write the new tag and commit into `UPSTREAM`, and export:

```sh
git -C workerd fetch --depth=1 https://github.com/cloudflare/workerd.git "refs/tags/$TAG:refs/tags/$TAG"
git -C workerd rebase --onto "$TAG" "$(sed -n 's/^commit=//p' patches/workerd/UPSTREAM)"
python3 scripts/workerd-patches.py export
python3 scripts/workerd-patches.py check
```

The current fork has the extra 0010 follow-up adjacent to its original commit, so whole-branch `export`
cannot map its commits to the series. Export each patch commit with `format_commit()` in
`scripts/workerd-patches.py` (the same deterministic `git format-patch` options). For 0010, create a
temporary commit with the first commit's parent and the follow-up's tree, preserving the original
author/date and both messages; export that combined commit. This leaves both accepted commits in
the fork's history. Run `check` against the complete fork tree after exporting.

The export is deterministic (no commit hashes, signatures or statistics): exporting the same commits twice gives the
same files. A new series also needs the compatibility flags the node accepts regenerated
(`python3 scripts/compatibility-flags.py`, into `common/generated/`), new workerd builds for both architectures,
their system call allowlists (`scripts/syscall-profile.mjs`, then `scripts/syscall-allowlist.py`) and the archive
pins in `patches/workerd/artifacts.json`. Follow the [publishing steps](../CONTRIBUTING.md#publishing-a-changed-kernel-series).
`check` is the source side of checking a sync: the complete checkout tree differs
from the tag in `UPSTREAM` by exactly the series, and each patch stays within its permitted paths. All four
operations validate the series before mutating a checkout or exporting files.

### Hosted Linux archive builds

[Build Linux kernel archives][kernel-build] uses the standard `ubuntu-24.04` and
`ubuntu-24.04-arm` runners. A push to `main` that changes the kernel series or its
build recipe seeds Bazel's action cache. A check every 12 hours also seeds a new
runner image or refreshes a seed due to expire within a day. Either trigger can
upload one architecture's seed as soon as its compilation completes. Each seed is
an Actions artifact kept for seven days. These jobs upload only Bazel action
records and content-addressed blobs. Bazel starts with a restricted environment
that excludes Actions credentials.

A manual archive build can restore a seed from one of those `main` runs with the
same architecture, runner image, upstream pin and kernel build recipe. After an
image update a candidate may have to build cold until the next scheduled check
and seed build finish. GitHub scheduling or build failures can extend that window.
Use `cold` to omit the restore. The job summary identifies any seed used.

These are complete architecture job times on the standard hosted runners,
including cache transfer, verification and uploads. The cold job also exported
the benchmark seed. The small-change run edited `actor-id-impl.c++` and
`schema-file.c++` and restored that seed.

| Runner | [Cold][kernel-cold] | [Same source with reuse][kernel-warm] | [Two changed files with reuse][kernel-small-change] |
| --- | ---: | ---: | ---: |
| `ubuntu-24.04-arm` | 1h 43m 37s | 19m 35s | 20m 20s |
| `ubuntu-24.04` | 2h 08m 54s | 19m 31s | 17m 42s |

Bazel matches each action against its command, declared environment, toolchain and
input digests. Changing a few source files can reuse unrelated compile actions
while recompiling and relinking affected outputs. Each archive build uses a fresh
source checkout, reapplies the patch series, runs the kernel tests, and generates
syscall profiles from its resulting binaries. The archive records its source commit,
workerd tree, patch series, toolchain declarations and GitHub Actions run.
The same-source comparison matched both executables and both syscall lists byte
for byte on each architecture. GitHub run metadata and freshly sampled profiling
evidence account for the differences in the archive checksums.
Independent cold x86-64 builds of the same workerd tree have shown eight bytes of
register-allocation variation in KJ's `readRequestHeaders()` and different GNU
build IDs. [Prior pin comparison][kernel-pin-comparison]

Archive builds run the instrumented `fatal-attribution` fixture. The required PR
check runs all production cluster cases across four shards on the x86-64 archive
named by the PR's pin. For release verification, dispatch the archive build with
`full_cluster` to also run the production suite on both architectures.

[kernel-build]: https://github.com/coworkerd/coworkerd/actions/workflows/kernel-build.yml
[kernel-cold]: https://github.com/coworkerd/coworkerd/actions/runs/46100545409
[kernel-warm]: https://github.com/coworkerd/coworkerd/actions/runs/46110659813
[kernel-small-change]: https://github.com/coworkerd/coworkerd/actions/runs/46112230625
[kernel-pin-comparison]: https://github.com/coworkerd/coworkerd/pull/144#issuecomment-7234726541

## Verifying a kernel pull request

Follow [Sending a kernel change](../CONTRIBUTING.md#sending-a-kernel-change) to choose the fork base from
`workerd/UPSTREAM` and open the two linked PRs. Run this manual check from the root of the product PR checkout
using Git and Python 3. Set `fork_sha` to the full commit SHA on `coworkerd/workerd` that should contain the entire
series. Use the fork PR head for a proposed series or its merge commit for a landed series.

```sh
(
  set -e
  fork_sha=FULL_FORK_COMMIT_SHA
  tag=$(sed -n 's/^tag=//p' patches/workerd/UPSTREAM)
  checkout=$(mktemp -d)
  git init -q "$checkout"
  git -C "$checkout" fetch --depth=1 https://github.com/cloudflare/workerd.git "refs/tags/${tag}:refs/tags/${tag}"
  git -C "$checkout" fetch --depth=1 https://github.com/coworkerd/workerd.git "$fork_sha"
  git -C "$checkout" switch --detach "$fork_sha"
  python3 scripts/workerd-patches.py check --checkout "$checkout"
)
```

`check` verifies the `UPSTREAM` tag and commit, replays the files in `series` order in a temporary index, and
compares the resulting full Git tree with the clean fork checkout. A successful run reports `passed: true`
and identical `expectedTree` and `actualTree` IDs. Record the fork SHA and tree ID on the product PR so reviewers
can repeat the check against the same revisions.

For a merged example, run the check from product commit `840acf4ebf57b1c8a685b3138331370b8645c5fc`
with fork commit `8fcc166a0865aa9df0092ee2d717059b2f7ad1fa`. The expected tree is
`1b629d3906724d898bb6262c26997e01cb25da7a`. [Product PR #117](https://github.com/coworkerd/coworkerd/pull/117)
and [fork PR #29](https://github.com/coworkerd/workerd/pull/29) link to each other.

## Rust server port (v1.20261114.1)

### 0042: Native threaded execution and lifecycle

`src/workerd/threaded/{BUILD.bazel,threaded-server.c++,protocol.h,protocol.capnp}` adds the
`coworkerd-threaded` executable over the C++ worker and I/O libraries. Its accept
loop hands raw descriptors to a native thread pool; each invocation owns its KJ
loop and RPC connection on one thread. Worker versions share an isolate and enter
it under the library's lock. `WorkerdPlatform` supplies the frozen request clock.
The target links no Rust server crate. The node selects the ordinary and quarantine
backend with `processPool.ordinaryServer`; durable processes use upstream.

The path exception is limited to those four new files. Existing server files expose
the V8 platform library to that package and build the serving filter separately.
In the threaded executable the filter permits only the exact pthread `clone`
flags and answers `clone3` with `ENOSYS`; other syscall rules retain their tables.
The node selects this target with `processPool.ordinaryServer = "threaded"`.

The backend dispatches HTTP and JS RPC through the library's native entrypoints.
Private node channels supply bindings, egress and bounded tenant logs. Thread CPU
watchdogs and per-isolate heap/external-memory limits enforce invocation limits.
Process memory, shared address space, resident versions and per-tenant concurrency
are reserved before execution; inactive versions can be evicted. The lifecycle
shared-memory channel reports active contexts and resource counters for draining
and replacement generations. Only descriptors, cross-thread fulfillers and native
metadata cross invocation threads.

### 0041: Exact ordinary call deadlines

The private ordinary selection carries the lease deadline's original decimal text.
Rust parses it with the standard floating parser before constructing binding props
and tenant call metadata, preserving the node's exact deadline check across JSON.
This avoids one-ULP changes from serde_json's default numeric parser. The only path
is `src/workerd/server/server/root_loader.rs`; node admission rules are unchanged.

The current series targets `v1.20261114.1`, with the runtime root loader added to the
baseline from `coworkerd-v1.20261114.1`.
It includes 0002, 0006, 0007, 0008, 0012, 0016, 0005, 0010, 0011, 0015, 0017,
0001, 0003, 0004, 0018, 0013, 0014, 0020, 0021, 0022, 0023, 0024, 0025, 0026, 0027, 0028, 0029, 0030, 0031 and 0032, in that order.
0014 completes the Durable Object port; 0020 adds the private runtime root loader;
0021 bounds cumulative native SQL execution. Follow-up commits may be folded into their patch when exported.
The deferred patch list is empty.

### 0022: Registry failure cache and plan object index

Failed tenant installation and reloads share a 256-entry LRU with a fixed 30-second
lifetime per entry. Metadata lookups return a cached failure before the runtime
loads and serializes modules. Each plan indexes its own registered objects, so
retirement enumerates that plan's roots. Object registration checks, close fences,
acknowledged writes and ownership remain unchanged. The only Rust path is
`src/workerd/server/server/root_loader.rs`.

### 0023: Private plain Worker entry

A tenant plan with no namespaces uses the existing default bridge entrypoint and
idle reaper. A plain-only root loader rejects object plans and selections, and
ignores its storage path. Each selection constructs fresh native service and
Durable Object capabilities from trusted static declarations and call metadata.
Named tenant entrypoints remain bridge props. Loaded plain plans stay until idle
eviction or a newer active catalog definition supersedes them after activity ends;
there is no count limit, matching WorkerLoader. A loading plan holds a pin.

Load identity and lifecycle snapshots include tenant, Worker, version, plan
revision, load generation and instance. Reload generations increase across plan
reclamation. The exact Rust paths are `root_loader.rs`, `config.rs`, `worker.rs`
and `bridge.rs` below `src/workerd/server/server/`. No IoContext, V8, general RPC,
actor storage or acknowledged-write behavior changes.

### 0024: Direct plain selection and failure backoff

The private `getPlain` method specializes the configured registry channel through
the existing subrequest-channel API and returns a native Fetcher. Its selection
requires a plain plan. Object selection retains its bootstrap path. Both entries
retain the existing default bridge and private capability transfer restrictions.

Installation and reload failures share a per-key backoff of 1, 2, 4, 8, 16 and
30 seconds. A successful compilation, or 60 seconds without another failed
compilation, resets the sequence. Expired errors retain only their bounded LRU
history until that reset, so a retry can increase the next delay. The only Rust
path is `src/workerd/server/server/root_loader.rs`.

### 0025: Plain load accounting fields

Plain startup identity uses the existing accounting field-fragment format, with
escaped Worker/version ids and a load-specific invocation token. Startup CPU and
memory rows remain valid JSON and describe the load rather than its first caller.
The only Rust path is `src/workerd/server/server/root_loader.rs`.

The SQLite CTE backout is part of this upstream tag (`0d01fe9f6850d038d80e6debb54c683a51a9ac65`).
It requires no local patch or extra permitted path; the former 0019 is removed.

### 0002: CPU wrapper and startup validation

The CPU wrapper forwards `abandonAlarm()` to the wrapped Worker interface, preserving its returned
alarm time. Factory initialization validates and caches `COWORKERD_CPU_LIMIT_MS` once per process,
before loading any Worker. An empty value is checked by its numeric length so diagnostics contain
no NUL operand.

Upstream's queued outgoing WebSocket memory accounting (#8306) remains guarded by
`workerd-autogate-websocket-outgoing-queue-memory`. When that gate is enabled, queued payloads and
message records count toward isolate external memory and can reach the existing 0005 memory limit
earlier. The default Coworkerd configuration does not enable this gate.

### 0013: Durable Object WAL shipping

The factory uses 0013's original WAL hook, frame validation, commit boundaries and node
protocol. `ActorStorageSpec` carries the shipped flag, the root's `idFromName` name,
the facet name and its parent id. The root name follows the existing parent chain;
an unnamed root falls back to its storage key. Only durable storage with a directory
can be shipped, and cluster replication with the node's log is a configuration error.
C++ remains the first reader and validator of the inherited log descriptor through
the fallible `factory_durable_log_enabled` bridge.

The exact Rust exceptions are `src/workerd/server/server/actor.rs` and
`src/workerd/server/server/bridge.rs`: Rust owns the root metadata, fills the storage
spec and rejects shipped `cloneFacet()` before any abort or same-name early return.
The namespace handle supplies the shipped root name when deleting unopened facets.
C++ deletes descendants first, sends DELETE, then removes the database files.
After a reset, the existing Rust callback closes descendants, WAL mode is restored,
the shipper sends RESET, and descendant storage deletion sends the child DELETEs.
The existing cluster committer branch remains unchanged.

Bootstrap registers the same Tokio provider used by the parent-liveness channel.
The replicator wraps fd 9 once on first use and is shut down before that provider is
destroyed. Its empty static owner does not use the provider at process exit.
These hooks depend on actor/storage metadata and factory lifetime, not on Worker
loading shape.

### 0014: facet alarms and resident objects

Shipped facets report alarm changes through the existing shipper write chain and
report the stored alarm, including its absence, each time their database opens.
They use the same root name as WAL shipping. Non-shipped facets keep the upstream
alarm rejection; root alarms retain `ActorSqliteHooks` and `AlarmScheduler`.
The original shipper additions preserve alarm and residency messages, refusal
codes, and database size reports while retaining 0013's ownership adaptation.

Rust owns the namespace's resident-root count, LRU pass, and eviction/wake
accounting. A root or any resident descendant counts as one tree. C++ first reads
`COWORKERD_DO_RESIDENT_OBJECTS` (4096 by default; 0 is unlimited), and a successful
root start triggers one pass when over the limit. Facets are evicted before their
root; busy trees and namespaces with `preventEviction` are skipped, with activity
checked again after awaits. Hibernate-capable WebSockets use upstream shutdown
semantics. If every tree is busy, a later root start may trigger another pass.
Changed residency numbers are reported immediately, without a timer or throttle.
The limit is per namespace; Coworkerd deploys one namespace per process.

The exact Rust exceptions are `src/workerd/server/server/actor.rs`, for this
policy and `was_evicted` accounting, and `src/workerd/server/server/bridge.rs`,
for the C++-read cap and Rust-to-C++ residency report. These hooks depend on actor
and storage lifetime, not on the Worker loading shape or node/runtime changes.

### 0003 / 0004: dynamic Worker lifecycle

The C++ factory owns the idle reaper and each compiled worker owns its lifecycle handle.
Creation-record presence selects eligible workers; isolate names remain opaque and unchanged.
The single `worker_idle_ready` bridge receives the existing linked ChannelFactory after a
successful link. Idle and watermark eviction use its existing abort path, and `worker_unlink`
releases it before Rust drops its linked channels. Failed named startups are removed from the
namespace map only if it still holds that stub. These are the three exact Rust exceptions:
`server/server/worker.rs`, `server/server/loader.rs` and `server/server/bridge.rs` below
`src/workerd/`. 0004 has no Rust changes.

The publisher borrows the fd5 mapping established by 0008, preserving the released double-buffer
protocol and JSON fields. Lifecycle rows remain on stderr. 0004 borrows fd6, selects the original,
5000 ms or 1000 ms idle threshold, and evicts in LRU order with the existing destruction pacing.

### 0011 / 0018: GC accounting and idle collection

0011 contains GC callbacks, per-Worker CPU budget accounting and gc-pause rows. Its deferred idle
collector and lifecycle snapshot hunks are split into `0018-idle-collector-lifecycle-gc.patch`.
0018 attaches the collector after ready, holds the Worker through an asynchronous collection,
and detaches it when the compiled worker is destroyed. Activity and event-loop stalls postpone
collection; actor top-ups count activity and exclude actor isolates from idle collection.
`processGcJson()` supplies the original process-level `gc` object in fd5. Per-isolate actor and
collection counters remain in lifecycle events. No new Rust bridge or state is introduced.

### 0001: native external transport

Ported to the Rust server: upstream `rpc_client_start_request` supplies the
`startEvent` metadata. This patch adds only the schema variant, configuration
branch and Capnp transport's `start_request`. Its exact Rust exception is
`src/workerd/server/server/services/mod.rs`.

### 0005: startup identity

The synchronous loading request supplies an owned startup identity through the existing
`loadIsolate` / `load_isolate` argument. 0017 expands that slot into a creation record,
including the startup identity, without adding another loading method or argument.

### 0015: invocation identity

The API/io hooks listed above bind the invocation identity to each entrypoint. The exact Rust
exceptions are `src/workerd/server/server/bridge.rs` and `src/workerd/server/server/loader.rs`:
Rust owns the string and copies it into request metadata through one C++ setter before starting
the request. The factory prefers this identity to the fetch `cf` blob; actor classes are unchanged.

### 0017: explicit creation record

Only the platform runtime holds the WorkerLoader capability. Its optional third `get()` argument
is `{ coworkerdWorker: { workerId, versionId, generation?, cpuLimitMs?, memoryLimitMiB? } }`.
The API validates the two nonempty strings and nonnegative integer options before loading;
limits fit uint32. It derives `tenant` from the text before the first slash in `workerId`, or
the empty string without a slash. Generation is reserved and remains zero. Missing limits or
zero select the process environment values. `load()` has no creation-record option.

One flat cxx `CoworkerdLoadIdentity` carries `startup_identity`, `present`, `tenant`, `worker_id`,
`version_id`, `generation`, `cpu_limit_ms` and `memory_limit_mib`. Rust only transports it;
configuration workers receive an empty record. The factory fills `CoworkerdWorkerIdentity` with
the six creation fields. Record presence enables tenant CPU/memory accounting and selects the
tenant GC behavior; its limit fields configure the enforcer and `workerId` selects the shared
GC budget. Without a record the platform/static heap policy applies. Loader names remain opaque
to these hooks and event fields remain unchanged.

The exact API/io exceptions are `src/workerd/api/worker-loader.h`,
`src/workerd/api/worker-loader.c++` and `src/workerd/io/io-channels.h`. The exact Rust exceptions
are `src/workerd/server/server/bridge.rs`, `src/workerd/server/server/loader.rs` and
`src/workerd/server/server/worker.rs`; other Rust files remain excluded. Runtime callers must
supply this record when their integration is ported.

### 0020: private runtime root loader

A trusted process configuration can declare a `coworkerdRootLoader` service with an absolute
`storagePath` and give its runtime a private `coworkerdRootLoader` binding. Its inherited `fetch`
manages plans; `getRoot(selectionJson)` selects an explicit `{namespaceId, objectId, dataEpoch,
plan, dispatchChecked}` target for HTTP or RPC. It uses the existing process-local bootstrap
capability protocol and adds no method to ordinary Fetchers. Node dispatch checks must complete
before obtaining an instance. Tenant configurations contain neither this binding nor native
namespace declarations, including through `ctx.exports`. These capabilities cannot transfer.
The existing user entry path continues to use Host/app until the later integration stage.

The private service accepts `POST /install` with an owned deployment description: Worker and
version ids, compatibility date/flags, ES modules, namespace ids, class names, binding names,
storage unique keys and an explicit creation record. The creation record supplies tenant,
Worker/version ids, load generation, CPU limit in milliseconds and memory limit in MiB.
Missing records are rejected. The owned Cap'n Proto Worker config survives with its compiled
script. Limits continue to read only `WorkerSpec.load_identity`; loader keys and class names
are never parsed for identity.

`RootRegistry` indexes compiled Workers by immutable plan key and load generation, asserting
that an insertion cannot replace another instance. Namespace entries keep their storage while
each object retains its own source plan. The native index and SQLite file use storage id S;
the actor bridge presents public O as the same string used by Host/app, retaining the internal
R name for storage reporting only. A Node-dispatched request or RPC with a different version
or limit plan aborts only that object, then reopens the same storage with the selected class.
Direct WebSocket messages retain the instance's existing plan.

Own-worker facet class credentials retain a weak registry reference, immutable plan and props;
they survive unload without retaining the isolate. Variable/secret values stay in the compiled
environment. DO/D1 wrappers receive platform channels in props; outbound and streaming tails
are platform entrypoints. Event metadata is stamped from the explicit selection and deployment.

The existing ready hook attaches idle, watermark and GC lifecycle machinery. Idle retirement
synchronously detaches the old plan, then evicts its actor trees while retaining containers and
hibernation managers. Incoming requests wait for teardown before reload; stale generation and
instance callbacks cannot remove a replacement. Limit retirement aborts that plan's roots.
The initial generation comes from the trusted caller; reloads temporarily increment it in the
kernel until the later Node record-provider integration.

`GET /state` inspects the private registry, `/invoke?plan=...` forwards an event to a plan's
default entrypoint, and `POST /retire` conditionally retires a specified plan generation.
Install publishes its namespaces only after compilation, exported-class validation and link
succeed. `POST /hibernate` is the private component-test control for the existing actor-tree
eviction implementation; it retains WebSocket managers. No public Node endpoint is added.

The exact Rust paths permitted for this patch are `actor.rs`, `bindings.rs`, `bridge.rs`,
`channels.rs`, `config.rs`, `lib.rs`, `loader.rs`, `root_loader.rs` and `worker.rs` below
`src/workerd/server/server/`. Its C++ and schema changes remain in the server package. The
preceding patch files retain their original bytes.

### Upstream pin history

| Upstream tag | Commit | V8 | Series |
| --- | --- | --- | --- |
| `v1.20261031.1` | `8119fd824c29ba4a877824b01ebb0b5dbefe444c` | `15.7.112.5` | 15 patches after the stage 2 lifecycle port |
| `v1.20261108.1` | `88b5871e8873a833b278f346473eed69a4443855` | `15.8.62.5` | 15 replayed patches, the 0013 and 0014 Durable Object ports, and the 0019 SQLite CTE backout (18 total) |
| `v1.20261114.1` | `3d3093c8f01b9b53f4d36d20a8e4ea0a39787992` | `15.8.62.5` | 19 patches including the private root loader and SQL event budget; SQLite CTE backout upstream |

The November 8 replay keeps the upstream handoff metadata accessors alongside the
Coworkerd invocation-identity setter. The creation-record contract is unchanged;
0013 and 0014 each add only their two exact Rust path exceptions described above. Upstream cluster
features remain inactive.

The November 14 replay keeps promise-owned resolved props in 0015 and the unconditional
exception-to-JavaScript `.code` hook in 0016. The new upstream exception description path is used
for reporting; it does not replace the JavaScript conversion hook.

### 0021: cumulative native SQL execution budget

`util/sqlite.{h,c++}` installs one SQLite progress handler per connection and accounts for each compilation and row-step segment. A per-connection PRNG samples short native segments at 1/16. For a selected segment without a callback, the first 250 microseconds of CPU is multiplied by 16 and any excess counts once. This bounds amplification of an isolated slow segment, while undercounting a sequence of expensive callback-free segments. Segments reaching a progress callback are measured directly. The cached statement's VM counter is reset at the segment boundary so a short run cannot inherit a late callback from earlier runs. CPU clocks are gated by a cheap wall clock in callbacks. Defaults are 200 ms cumulative SQL CPU and 800 ms active SQL wall time.

`api/sql.{h,c++}` obtains the current owned event budget and supplies the native error code. Its abort helper validates that this native budget was exhausted and is registered only under the experimental flag used by the platform runtime; tenant deployments cannot request that flag. `io/limit-enforcer.h` adds only the budget getter with a default implementation; `server/factory/coworkerd-cpu-limit.c++` owns and replaces the budget at the existing `topUpActor()` calls. The SQL-only wrapper for platform objects delegates the previous CPU, memory and reporting behavior, including hibernation limits, without parsing a creation identity. No `io-context`, V8, 0013 confirmation or 0020 root-loader file changes belong to this patch.

SQLite's existing critical-error condition remains: an interrupted write can automatically roll back and break the output gate; an interrupted read need not do so. Exhausted budgets reject compilation and row steps before execution without setting the connection-wide interrupt flag, allowing trusted rollback, release and implicit transaction cleanup while other cursors remain open. The sampling seed uses the existing buffered entropy source. A failed connection close during reset restores the progress callback. The runtime rolls a failed database batch or ingest segment back before converting its failure and ending that database object. A function or blocking operation without progress callbacks can outlast the SQL budget; the process watchdog remains the fallback. See the [database](../docs/guide/databases.md) and [Durable Object](../docs/guide/durable-objects.md) guides for transaction behavior and the process configuration keys.

### 0026: Ordinary entry review corrections

Ordinary supersession requires a strictly newer trusted catalog generation. The private `/invoke`
control rejects ordinary plans; their events require the selection bridge and fresh props.
The install reply reports a cold generation once, so independent callers do not share request-owned
JavaScript preparation promises. Lookup/install retain `info.loaded` and `info.generation`.

`factory/coworkerd-idle-eviction.{h,c++}` polls only a separate queue of superseded instances.
`worker-factory.c++` supplies the existing wait-until TaskSet's emptiness as an additional retirement
condition. Foreground activity, streams and WebSockets keep the existing activity tokens. Ordinary
idle collection remains separate. Only `server/root_loader.rs` is added to this patch's Rust whitelist;
IoContext, V8 and general RPC semantics are unchanged.

The Node uses typed lifecycle labels for tenant residency, ordinary limit attribution, and generation
draining. Legacy isolate-name decisions remain only as comparison counters; durable limit attribution
remains undetermined in this round.


### 0027: Stateless dispatch through the private registry

The private selection carries resolved service versions and object namespace references separately from the immutable ordinary plan. Only declared names and their declared Worker may be resolved. The selected default bridge owns existing idle activity through its channel lifetime, covering the interval before the first request. Ordinary and supersession teardown have separate pending markers.

The factory lifecycle snapshot observes the existing wait-until task set and reports activity without changing IoContext. Ordinary compile attribution uses an owned, validated invocation identity supplied for that compilation, outside the plan and its fingerprint. Lookup/install cold state is observed without consuming it; the first request consumes it. Actor class providers reject namespace-free plans. All new Native changes remain within server factory and Rust server files; IoContext, V8 and general RPC semantics are unchanged.

0028 reads the background observer through the existing mutable KJ callback.

0029 carries only the trial-view flag. Both trial checks use the same ordinary plan and compiled instance; the second checks the DO wrapper in that instance without another load.

0030 gives ordinary compilation failures the same compiler diagnostic envelope as WorkerLoader; configured root-object diagnostics are unchanged.

0031 publishes actor request activity on the next loop turn, after its background drain is queued, and timestamps snapshots so the node can reject a pre-completion observation.

0032 gives ordinary cold preparations bounded Native reservations and validates selection before supersession. The lifecycle publication includes a bounded drain aggregate and an atomic completion trailer, so durable generation checks do not copy the resident array or depend on historical invocation count.

### 0043: the V8 sandbox, one 8 GiB sandbox per isolate group

Off unless the kernel is built with `--config=coworkerd-sandbox` (the fork's `.bazelrc`): the V8
sandbox, one pointer-compression cage per isolate group (so every isolate has its own sandbox),
libc++ hardening, and two parameters from the fork's V8 patch `patches/v8/0055`:
`V8_SANDBOX_SIZE_LOG2=33` (an 8 GiB sandbox: the 4 GiB cage followed by 4 GiB for buffers) and
`V8_SANDBOX_TYPED_ARRAY_ACCESS_MASKS` (no additional trailing guard region; V8's TypedArray access
masks take its place, as V8 does on Android). V8 ships the guard regions and the masks; it does not
ship a fully reserved 8 GiB sandbox (its sizes are 1 TiB, 128 GiB on Android, a partially reserved
16 GiB on iOS). Without memory protection keys an isolate reserves 136 GiB: V8's 64 GiB guard
regions in front of and behind its sandbox (a 32-bit index scaled by 8 plus a bounded-size offset).
The fork's V8 patch `patches/v8/0057` adds `IsolateGroup::TryCreate()`, which returns no group
instead of ending the process when the address space has no room for another sandbox.

The patch is the one exception that changes V8 and the build configuration. Its jsg hooks: the
memory protection key scope (compiled only with `WORKERD_V8_ISOLATE_MEMORY_PROTECTION_KEY`, which
only Cloudflare's V8 supports), the platform wrapper's zero segment, the Blob byte view's sandbox
base (upstream takes it from a sandbox without guard regions), and jsg's default ArrayBuffer
allocator, which holds its group so that a backing store outliving the isolate frees into a live
sandbox. In the server package and the threaded server (0042): the platform reserves the first
4 GiB and 1 MiB (V8 15.8 needs 4 GiB plus the largest object field offset); every Worker's isolate
gets its group first (`tryNewIsolateGroup()`: a refusal, `OVERLOADED`, when none fits), with an
in-sandbox pool allocator reserved before any isolate (V8's default reserves on the first
ArrayBuffer and ends the process when an earlier resizable buffer or Wasm memory left no 1 GiB);
the memory limits allocate in that group and bound `MaxAllocationSize()` by the group's 2 GiB
pool (only in this configuration: the limit itself stays with the allocators' accounting); a
refused group is a retryable refusal that lowers the process's resident limit to the residents it
holds; and
`coworkerd-sandbox` refuses to start a process (exit 78, with a `sandbox-refused` row on its event
channel) or to create a Worker whose sandbox V8 does not report as secure, whose zero segment is
not really held, or which shares the default group, writing one `[coworkerd-sandbox]` row per
check. `coworkerd-threaded --sandbox-facts` prints the process row for the node's startup plan
(`node/v8-sandbox.h`).
