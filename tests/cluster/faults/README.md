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

## Peer partition with a remaining partner

The CI suite runs `partition-quorum` in its own three-node project. To run it by name,
build the local bucket key reader from the same source as the daemons.

```sh
cmake --build build --target coworkerd-data-ox-keys
COWORKERD_CLUSTER_BIN_DIR="$PWD/build" node tests/cluster/run.mjs "$kernel" partition-quorum
```

Two tenants use the same Worker, class, root name and keys on opposite
owners. The relay cuts only the link between those owners. The third
node remains available. Each owner keeps reading and writing the bucket.
Before, during and after the cut, one tenant writes a new key. The other
must see it absent and write an independent value without changing the
first. After recovery each owner reads back all of its confirmed values.

A separate bucket probe lists the complete Durable Object prefix and
reads the term and start bodies. Both shards keep the original term,
ordered partners, one required confirmation, OPEN and a single cut.
The case does not distinguish a partner confirmation from a bucket upload.
