# Cluster fault cases

Put one case in `<name>.case.mjs` in this directory. Export a default object with
`name` matching the file, optional `options` for `Cluster` and an async
`run(cluster, barriers)`. Each case gets a separate Compose project. The runner
appends cases in filename order and supports the usual `--list`, named runs
and sharding. Names reserved for named runs such as `fatal-attribution` are also unavailable.
Keep setup inside the case since listing cases loads their modules.
Helpers use plain `.mjs`. CTest runs each `*.test.mjs` here as `cluster-fault-<name>`.

Use the same barriers object in all helpers for the case. A standalone test can
use `withBarriers(name, async barriers => { ... }, { signal, processes, timeoutMs, cleanupTimeoutMs, maxEvents })` from
`./barriers.mjs`. The third argument is optional. A process map associates each
fixture node name with `stop(mode, signal)` and `restore(mode)` callbacks.
Check the signal immediately before sending the stop. Restoration runs independently of it.

For example, to observe a completed write while the client still awaits its reply,
wrap the write in the fixture that sends the reply.

```js
const step = barriers.step('node-1', 'create', 'db-1/commit-7', 1);
const gate = barriers.hold(step);
const request = barriers.afterWrite(step, write).then(
  reply => barriers.clientResult(step, reply),
  error => barriers.clientResult(step, { error: error.message }),
);
const receipt = await gate.reached;
assert.equal(receipt.status, 201);
assert.deepEqual(barriers.clientResults, []);
gate.release();
await request;
```

A rejected write rejects both the request and the waiting gate. The example
records the client error immediately. When chaining callbacks, handle both
outcomes since the controller may exit before it awaits the chained promise.

- Arm a hold before starting work. At the actual boundary, the producer calls
  `await barriers.reach(step, detail)`. A step carries `case`, `node`, `operation`,
  `position` (nonempty string or nonnegative safe integer) and `attempt`
  (positive safe integer). Keep the original step on callbacks across retries.
  Use a different position or operation on each side of a transition.
- After `gate.reached`, use `await gate.stop()` to pause the step's service or
  `await gate.stop('kill')` to terminate it. Use `await gate.restore()` to unpause
  or start it. Only the project's nodes, apiserver and storage have process
  controls. The runner checks the project and service labels, keeps the
  original container ID and verifies that the container is running and
  unpaused after restoration. `gate.release()` resumes the operation independently.
- `await barriers.listPage(step, orderedNames, size)` holds a page after
  selecting it. On the next request, obtain a fresh listing after the returned
  `nextAfter`. A null cursor ends the scan.
- Use `observe(step, detail)` for fixture evidence and `clientResult(step, result)`
  for independent client observations. Neither opens a hold. Pass only
  non-secret data suitable for Node V8 serialization. Typed arrays are copied
  even when backed by shared memory. `events` and `clientResults`
  return snapshots with a common sequence number. For a scan, use
  `eventsSince(lastSequence)` to copy only newer records. Start with zero and
  advance the cursor to the last record read. Failed runs print the trace.
- Register additional teardown with `onCleanup(fn)`. On exit, pending holds
  unblock, stopped services are restored, then callbacks run in reverse order.
  Use `barriers.signal` to cancel ongoing work and pass `{ cleanup: true }` to
  Compose during teardown so interruption cannot suppress restoration.

## Fixture limits

These apply only inside an isolated case. Ordinary traffic reaches none of
them. No production code calls the fixture.

- Set `timeoutMs` on the case export to override the five-minute deadline.
  A missing step or an intentionally longer hold reaches it. Use a positive
  integer through 2,147,483,647 ms, the range of a Node timer. The timer keeps
  the runner alive until completion or interruption.
- Each restoration and cleanup callback has its own `cleanupTimeoutMs`
  deadline, two minutes by default, with the same timer range. A callback
  awaiting an unsettled request can reach it. It fails the case and the
  remaining callbacks still run. A timeout cannot cancel an arbitrary
  promise, so use the case signal to stop producers.
- A case that records more than 65,536 events fails and keeps the first
  65,536 for diagnosis. A scan logging a step per file can reach this bound.
  Record pages or summaries, or set `maxEvents` to a positive safe integer
  on the case. History and step identities take space proportional to the
  recorded evidence. Keep large files outside the trace.
- Numeric positions start at zero. Attempts and page sizes start at one.
  They must be safe integers. Use strings for larger positions. Arming the
  same step twice or stopping an already stopped service is an error.
- A service must resolve to one original container with a full 64-digit
  lowercase hexadecimal ID and matching project and service labels. A lost
  stop response can precede the effect. Cleanup allows five seconds for
  the effect, passing the remaining time to each inspection and waiting
  up to 50 ms between them. An unobserved stop remains unresolved
  and fails cleanup. A killed node or API service gets a refreshed address
  before further requests, including those made during cancellation.

## Peer partition controls

Build the local native key reader with the same source as the daemons.
The named cases use the shared peer relay and a separate, read-only bucket
probe on the test project's backend. Each invocation owns a new project.

```sh
cmake --build build --target coworkerd-data-ox-keys
COWORKERD_CLUSTER_BIN_DIR="$PWD/build" node tests/cluster/run.mjs "$kernel" partition-idle
COWORKERD_CLUSTER_BIN_DIR="$PWD/build" node tests/cluster/run.mjs "$kernel" partition-quorum
COWORKERD_CLUSTER_BIN_DIR="$PWD/build" node tests/cluster/run.mjs "$kernel" partition-rejoin
```

`partition-idle` starts two members. `partition-quorum` starts three, so one
partner can still answer each owner while the target uploads are held.
The fixture deploys a new Worker, selects three different shards and sends requests directly to their owners. A third root
receives no requests during the outage. The case compares each confirmation
with a fresh routed read of its own key after recovery.

The relay measures its own outage. The exact per-connection decision is
checked in `data-bucket-terms`, with both 200 ms and 1 s LIST intervals.
For both controls the initial OPEN must remain the only term. Each check
uses a complete listing decoded by `coworkerd-data-ox-keys` and independent
reads of the term and start bodies. A release, another cut or a different
owner fails the case.

`partition-rejoin` starts two members and issues the writes before the
relay outage can have lasted a full interval. The bucket relay must see
both old tails pending after that interval. On release the case checks
each successful upload before the next term and its OPEN. Both active
shards must accept a local write while they have no partners. A short
reconnect must leave those terms unchanged. After a full stable interval,
both shards must admit their original partners in term 3. The idle shard
keeps term 1 throughout. A failed transition is reported even if the
earlier confirmed keys can still be read.
