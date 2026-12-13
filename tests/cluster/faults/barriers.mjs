import assert from 'node:assert/strict';

function label(value) {
  assert.ok(typeof value === 'string' && value.length > 0, 'expected a non-empty string');
  return value;
}

// Keep the operation's original identity on each callback, including retries.
// A later receipt is evidence, never an instruction to open a gate.
export async function withBarriers(caseName, run, { signal, processes = new Map() } = {}) {
  label(caseName);
  const gates = new Map();
  const stopped = new Map();
  const cleanup = [];
  const events = [];
  const clients = [];
  const controller = new AbortController();
  let closing = false;

  function step(node, operation, position, attempt) {
    if (!Number.isSafeInteger(position) || position < 0) label(position);
    assert.ok(Number.isSafeInteger(attempt) && attempt > 0, 'invalid attempt');
    return Object.freeze({ case: caseName, node: label(node), operation: label(operation), position, attempt });
  }

  function identity(event) {
    assert.equal(event.case, caseName, 'wrong case');
    return step(event.node, event.operation, event.position, event.attempt);
  }

  function record(action, id, detail) {
    const entry = { sequence: events.length + 1, action, step: id, detail: structuredClone(detail) };
    events.push(entry);
    return entry;
  }

  function hold(event) {
    assert.ok(!closing, 'case is closing');
    const id = identity(event);
    const key = JSON.stringify(id);
    assert.ok(!gates.has(key), 'step already armed or reached');
    const arrival = Promise.withResolvers();
    const departure = Promise.withResolvers();
    // An assertion may exit the case before it starts waiting for arrival.
    arrival.promise.catch(() => {});
    let state = 'armed';
    const gate = {
      arrive(detail) {
        if (state === 'armed') {
          state = 'reached';
          arrival.resolve(structuredClone(detail));
        }
        return departure.promise;
      },
      close(reason) {
        if (state === 'released') return;
        record(state === 'armed' ? 'cancel' : 'unblock', id);
        if (state === 'armed') arrival.reject(reason);
        state = 'released';
        departure.resolve();
      },
    };
    gates.set(key, gate);
    record('hold', id);
    return {
      reached: arrival.promise,
      release() {
        assert.equal(state, 'reached', 'release requires a reached hold');
        state = 'released';
        record('release', id);
        departure.resolve();
      },
      async stop(mode = 'pause') {
        assert.equal(state, 'reached', 'stop requires a reached hold');
        assert.ok(mode === 'pause' || mode === 'kill', 'unknown stop mode');
        const target = processes.get(id.node);
        assert.ok(target, 'unknown fixture process');
        assert.ok(!stopped.has(id.node), 'process already stopped');
        // Reserve the restore before the command. Even a failed command
        // may have stopped the fixture before losing the response.
        const stop = Promise.resolve().then(() => target.stop(mode));
        const pending = { id, target, mode, stop };
        stopped.set(id.node, pending);
        record('stop', id, mode);
        try {
          await stop;
          record('stopped', id, mode);
        } catch (error) {
          record('stop-failed', id, mode);
          throw error;
        }
      },
      restore: () => restore(id),
    };
  }

  async function restore(id) {
    const pending = stopped.get(id.node);
    assert.equal(pending?.id, id, 'process not stopped by this gate');
    if (pending.restoring) return pending.restoring;
    pending.restoring = pending.stop.catch(() => {}).then(async () => {
      record('restore', id, pending.mode);
      try {
        await pending.target.restore(pending.mode);
        record('restored', id, pending.mode);
        stopped.delete(id.node);
      } catch (error) {
        pending.restoring = undefined;
        record('restore-failed', id, pending.mode);
        throw error;
      }
    });
    return pending.restoring;
  }

  async function reach(event, detail) {
    const id = identity(event);
    const key = JSON.stringify(id);
    record('reach', id, detail);
    if (!gates.has(key)) gates.set(key, null); // A hold cannot be installed retroactively.
    await gates.get(key)?.arrive(detail);
  }

  const barriers = {
    step, hold, reach,
    signal: controller.signal,
    observe(event, detail) { record('observe', identity(event), detail); },
    clientResult(event, detail) { clients.push(record('client', identity(event), detail)); },
    get events() { return structuredClone(events); },
    get clientResults() { return structuredClone(clients); },
    onCleanup(fn) {
      assert.ok(!closing, 'case is closing');
      cleanup.push(fn);
    },
    // Snapshot only the returned names. The next request lists again
    // starting after nextAfter, so it may see a different directory.
    async listPage(event, names, size) {
      assert.ok(Number.isSafeInteger(size) && size > 0, 'invalid page size');
      const page = { names: names.slice(0, size), nextAfter: names.length > size ? names[size - 1] : null };
      await reach(event, page);
      return page;
    },
    async afterWrite(event, write) {
      const result = await write();
      await reach(event, result);
      return result;
    },
  };

  function close() {
    if (closing) return;
    closing = true;
    controller.abort(signal?.reason);
    for (const gate of gates.values()) gate?.close(controller.signal.reason);
  }

  // A case may be awaiting a reply from the very process it stopped.
  // Cancellation must start restoration even if that request never settles.
  const interrupted = Promise.withResolvers();
  function interrupt() {
    close();
    interrupted.reject(signal.reason);
  }

  const errors = [];
  let result;
  try {
    signal?.throwIfAborted();
    signal?.addEventListener('abort', interrupt, { once: true });
    const body = Promise.resolve().then(() => {
      signal?.throwIfAborted();
      return run(barriers);
    });
    result = await Promise.race([body, interrupted.promise]);
    signal?.throwIfAborted();
  } catch (error) {
    errors.push(error);
  } finally {
    signal?.removeEventListener('abort', interrupt);
    close();
    for (const { id } of stopped.values()) cleanup.push(() => restore(id));
    for (const fn of cleanup.reverse()) {
      try {
        await fn();
      } catch (error) {
        errors.push(error);
      }
    }
  }
  if (errors.length === 1) throw errors[0];
  if (errors.length) throw new AggregateError(errors, 'fault case and cleanup failures');
  return result;
}
