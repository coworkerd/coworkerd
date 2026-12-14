import assert from 'node:assert/strict';
import { deserialize, serialize } from 'node:v8';

function label(value) {
  assert.ok(typeof value === 'string' && value.length > 0, 'expected a non-empty string');
  return value;
}

// Keep the operation's original identity on each callback, including retries.
// A later receipt is evidence, never an instruction to open a gate.
export async function withBarriers(caseName, run, {
  signal, processes = new Map(), timeoutMs = 300_000, cleanupTimeoutMs = 120_000, maxEvents = 65_536,
} = {}) {
  label(caseName);
  for (const ms of [timeoutMs, cleanupTimeoutMs]) {
    assert.ok(Number.isInteger(ms) && ms > 0 && ms <= 2 ** 31 - 1, 'invalid deadline');
  }
  assert.ok(Number.isSafeInteger(maxEvents) && maxEvents > 0, 'invalid event limit');
  const gates = new Map();
  const stopped = new Map();
  const cleanup = [];
  const events = [];
  const clients = [];
  const controller = new AbortController();
  const interrupted = Promise.withResolvers();
  let closing = false;
  let overflow;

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
    // Capture once before numbering. A getter can itself record evidence.
    // Serialization copies the bytes even for a view backed by shared memory.
    const bytes = serialize(detail);
    if (events.length >= maxEvents) {
      // Never let a full trace prevent release or restoration.
      overflow ??= new Error(`${caseName} exceeded ${maxEvents} events`);
      if (!closing) interrupt(overflow);
      return;
    }
    const entry = { sequence: events.length + 1, action, step: id, bytes };
    events.push(entry);
    if (action === 'client') clients.push(entry);
    return entry;
  }

  function snapshot({ sequence, action, step, bytes }) {
    return { sequence, action, step, detail: deserialize(Buffer.from(bytes)) };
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
    let stopping = false;
    const gate = {
      arrive(entry) {
        if (state === 'armed') {
          state = 'reached';
          arrival.resolve(snapshot(entry).detail);
        }
        return departure.promise;
      },
      fail(error) {
        if (state !== 'armed') return;
        state = 'failed';
        arrival.reject(error);
        departure.resolve();
      },
      close(reason) {
        if (state === 'released' || state === 'failed') return;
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
        assert.ok(!stopping, 'stop in progress');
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
        stopping = true;
        const pending = { id, target, mode, started: false };
        pending.stop = Promise.resolve().then(() => {
          controller.signal.throwIfAborted();
          pending.started = true;
          return target.stop(mode, controller.signal);
        });
        stopped.set(id.node, pending);
        record('stop', id, mode);
        try {
          await pending.stop;
          record('stopped', id, mode);
        } catch (error) {
          record('stop-failed', id, mode);
          throw error;
        } finally {
          stopping = false;
        }
      },
      restore() {
        const pending = stopped.get(id.node);
        if (pending?.id !== id) return Promise.reject(new Error('process not stopped by this gate'));
        return restore(pending);
      },
    };
  }

  function restore(pending) {
    if (pending.restoring) return pending.restoring;
    const { id, mode, target } = pending;
    pending.restoring = pending.stop.catch(() => {}).then(async () => {
      // Cancellation can win before the deferred callback starts. Restoring
      // in that case could launch a second copy of a still-running child.
      if (!pending.started) {
        stopped.delete(id.node);
        return;
      }
      record('restore', id, mode);
      try {
        await target.restore(mode);
        record('restored', id, mode);
        stopped.delete(id.node);
      } catch (error) {
        pending.restoring = undefined;
        record('restore-failed', id, mode);
        throw error;
      }
    });
    return pending.restoring;
  }

  async function reach(event, detail) {
    const id = identity(event);
    const key = JSON.stringify(id);
    const entry = record('reach', id, detail);
    if (!entry || closing) return;
    if (!gates.has(key)) gates.set(key, null); // A hold cannot be installed retroactively.
    await gates.get(key)?.arrive(entry);
  }

  async function writeAndWait(event, write) {
    const id = identity(event);
    controller.signal.throwIfAborted();
    try {
      const result = await write();
      await reach(id, result);
      return result;
    } catch (error) {
      gates.get(JSON.stringify(id))?.fail(error);
      record('write-failed', id, error?.message);
      throw error;
    }
  }

  const barriers = {
    step, hold, reach,
    signal: controller.signal,
    observe(event, detail) { record('observe', identity(event), detail); },
    clientResult(event, detail) { record('client', identity(event), detail); },
    get events() { return events.map(snapshot); },
    get clientResults() { return clients.map(snapshot); },
    eventsSince(sequence) { return events.slice(sequence).map(snapshot); },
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
    afterWrite(event, write) {
      const request = writeAndWait(event, write);
      // The controller can be awaiting gate.reached when both sides reject.
      request.catch(() => {});
      return request;
    },
  };

  function close(reason) {
    if (closing) return;
    closing = true;
    controller.abort(reason);
    for (const gate of gates.values()) gate?.close(controller.signal.reason);
  }

  function interrupt(reason) {
    close(reason);
    interrupted.reject(reason);
  }

  // A promise alone cannot keep the runner alive while a step is missing.
  const timer = setTimeout(() => interrupt(new Error(`${caseName} exceeded ${timeoutMs} ms`)), timeoutMs);
  const abort = () => interrupt(signal.reason);
  const errors = [];
  let result;
  try {
    signal?.throwIfAborted();
    signal?.addEventListener('abort', abort, { once: true });
    const body = Promise.resolve().then(() => {
      controller.signal.throwIfAborted();
      return run(barriers);
    });
    result = await Promise.race([body, interrupted.promise]);
    controller.signal.throwIfAborted();
  } catch (error) {
    errors.push(error);
  } finally {
    clearTimeout(timer);
    signal?.removeEventListener('abort', abort);
    close();
    // Keep the pending object. Its restore can finish while another node
    // is being restored, in which case this joins the same promise.
    for (const pending of stopped.values()) cleanup.push(() => restore(pending));
    // Keep Node alive even if a cleanup awaits a producer with no I/O
    // left. One stalled callback must not consume the next one's time.
    for (const fn of cleanup.reverse()) {
      let timer;
      try {
        const deadline = new Promise((_, reject) => {
          timer = setTimeout(() => reject(new Error(
            `${caseName} cleanup exceeded ${cleanupTimeoutMs} ms`)), cleanupTimeoutMs);
        });
        await Promise.race([Promise.resolve().then(fn), deadline]);
      } catch (error) {
        errors.push(error);
      } finally {
        clearTimeout(timer);
      }
    }
  }
  if (overflow && !errors.includes(overflow)) errors.push(overflow);
  if (errors.length === 1) throw errors[0];
  if (errors.length) throw new AggregateError(errors, errors.map(error => error?.message ?? String(error)).join('\n'));
  return result;
}
