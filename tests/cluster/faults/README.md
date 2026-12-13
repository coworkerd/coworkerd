# Cluster fault cases

Put one case in `<name>.case.mjs` in this directory. Export a default object with
`name` matching the file, optional `options` for `Cluster` and an async
`run(cluster, barriers)`. Each case gets a separate Compose project. The runner
appends cases in filename order and supports the usual `--list`, named runs
and sharding. Keep setup inside the case since listing cases loads their modules.
Helpers use plain `.mjs`. CTest runs each `*.test.mjs` here as `cluster-fault-<name>`.

Use the same barriers object in all helpers for the case. A standalone test can
use `withBarriers(name, async barriers => { ... }, { signal, processes })` from
`./barriers.mjs`. Both options are optional. A process map associates each
fixture node name with `stop(mode)` and `restore(mode)` callbacks.

For example, to observe a completed write while the client still awaits its reply,
wrap the write in the fixture that sends the reply.

```js
const step = barriers.step('node-1', 'create', 'db-1/commit-7', 1);
const gate = barriers.hold(step);
const request = barriers.afterWrite(step, write)
  .then(reply => barriers.clientResult(step, reply));
const receipt = await gate.reached;
assert.equal(receipt.status, 201);
assert.deepEqual(barriers.clientResults, []);
gate.release();
await request;
```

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
  structured-cloneable, non-secret evidence. `events` and `clientResults`
  return snapshots with a common sequence number. Failed runs print the trace.
- Register additional teardown with `onCleanup(fn)`. On exit, pending holds
  unblock, stopped services are restored, then callbacks run in reverse order.
  Use `barriers.signal` to cancel ongoing work and pass `{ cleanup: true }` to
  Compose during teardown so interruption cannot suppress restoration.
