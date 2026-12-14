import assert from 'node:assert/strict';
import { spawn, execFile } from 'node:child_process';
import { once } from 'node:events';
import { promisify } from 'node:util';
import test from 'node:test';
import { setImmediate as turn } from 'node:timers/promises';
import { withBarriers } from './barriers.mjs';

for (const order of [[1, 2], [2, 1]]) {
  test(`attempts arrive in order ${order} and release independently`, async () => {
    await withBarriers('retry', async b => {
      const steps = order.map(n => b.step('node-1', 'create', 'log/1', n));
      const [first, second] = steps.map(s => b.hold(s));
      const replies = [];
      const send = async i => {
        await b.reach({ ...steps[i] }, { value: i });
        replies.push(i);
      };
      const a = send(0);
      assert.deepEqual(await first.reached, { value: 0 });
      assert.throws(() => second.release(), /requires a reached hold/);
      await assert.rejects(second.stop(), /requires a reached hold/);
      assert.ok(!b.events.some(e => e.action === 'release'));
      const c = send(1);
      assert.deepEqual(await second.reached, { value: 1 });
      await turn();
      assert.deepEqual(replies, []);
      first.release();
      await a;
      await b.reach(steps[0], 'late');
      b.clientResult(steps[0], 'reply');
      await turn();
      assert.deepEqual(replies, [0]);
      assert.throws(() => first.release(), /requires a reached hold/);
      second.release();
      await c;
      assert.deepEqual(replies, [0, 1]);
      assert.deepEqual(b.events.map(e => e.action),
        ['hold', 'hold', 'reach', 'reach', 'release', 'reach', 'client', 'release']);
    });
  });
}

test('only a matching arrival opens the controller side of a hold', async () => {
  await withBarriers('match', async b => {
    const s = b.step('a', 'write', 1, 2);
    await assert.rejects(b.reach({ ...s, case: 'other' }), /wrong case/);
    const gate = b.hold(s);
    assert.throws(() => b.hold(s), /already armed/);
    b.observe(s, 'started');
    b.clientResult(s, 'timeout');
    let arrived = false;
    gate.reached.then(() => { arrived = true; });
    const pending = [];
    for (const change of [{ node: 'b' }, { operation: 'read' }, { position: '1' }, { attempt: 1 }]) {
      const other = { ...s, ...change };
      pending.push(b.reach(other));
      assert.throws(() => b.hold(other), /already armed or reached/);
    }
    await turn();
    assert.equal(arrived, false);
    await Promise.all(pending);
    const p = b.reach(s, 'held');
    assert.equal(await gate.reached, 'held');
    gate.release();
    await p;
    for (const invalid of [{ node: '' }, { operation: 5 }, { position: -1 }, { attempt: 0 }]) {
      assert.throws(() => b.hold({ ...s, ...invalid }));
    }
  });
});

test('a partial page is fixed at the boundary and the next page is listed afresh', async () => {
  await withBarriers('listing', async b => {
    const names = ['a', 'b', 'd'];
    const s = b.step('store', 'list', 0, 1);
    const gate = b.hold(s);
    let returned = false;
    const page = b.listPage(s, names, 2).then(value => { returned = true; return value; });
    assert.deepEqual(await gate.reached, { names: ['a', 'b'], nextAfter: 'b' });
    names.splice(0, 2, 'c');
    await turn();
    assert.equal(returned, false);
    gate.release();
    const first = await page;
    assert.deepEqual(first, { names: ['a', 'b'], nextAfter: 'b' });
    const next = b.step('store', 'list', first.nextAfter, 1);
    assert.deepEqual(await b.listPage(next, names.filter(n => n > first.nextAfter), 2),
      { names: ['c', 'd'], nextAfter: null });
    await assert.rejects(b.listPage(next, names, 0), /page size/);
  });
});

test('write takes effect before its reply and client evidence is independent', async () => {
  await withBarriers('reply', async b => {
    const s = b.step('owner', 'reply', 'db-1', 1);
    const gate = b.hold(s);
    let written = false;
    const response = { code: 201 };
    const request = b.afterWrite(s, async () => {
      written = true;
      return response;
    }).then(result => b.clientResult(s, result));
    const received = await gate.reached;
    assert.equal(written, true);
    assert.deepEqual(received, response);
    received.code = 0;
    b.observe(s, 'on disk');
    await turn();
    assert.deepEqual(b.clientResults, []);
    gate.release();
    await request;
    response.code = 0;
    b.clientResults[0].detail.code = 0;
    b.events.length = 0;
    assert.deepEqual(b.clientResults, [{ sequence: 5, action: 'client', step: s, detail: { code: 201 } }]);
    assert.deepEqual(b.events.map(e => e.sequence), [1, 2, 3, 4, 5]);
    assert.equal(b.events[1].detail.code, 201);
    const failed = b.step('owner', 'reply', 'db-1', 2);
    await assert.rejects(b.afterWrite(failed, async () => { throw new Error('refused'); }), /refused/);
    assert.deepEqual(b.eventsSince(5).map(e => e.action), ['write-failed']);
  });
});

// The only process controlled here is a disposable child of this test. It
// reports a boundary over IPC and cannot send the next one until instructed.
test('pause, resume and restart the selected child at each reported boundary', async () => {
  let child;
  function start() {
    child = spawn(process.execPath, ['-e', 'process.on("message", step => process.send(step))'],
      { stdio: ['ignore', 'ignore', 'inherit', 'ipc'] });
  }
  async function kill() {
    const exit = once(child, 'exit');
    child.kill('SIGKILL');
    await exit;
  }
  async function report(s) {
    const message = once(child, 'message');
    child.send(s);
    return (await message)[0];
  }
  const processes = new Map([['child', {
    stop: mode => mode === 'pause' ? child.kill('SIGSTOP') : kill(),
    restore: mode => mode === 'pause' ? child.kill('SIGCONT') : start(),
  }]]);
  start();
  try {
    for (const mode of ['pause', 'kill']) {
      await withBarriers('child', async b => {
        for (const position of ['before', 'after']) {
          const s = b.step('child', 'write', position, 1);
          const gate = b.hold(s);
          const pending = report(s).then(event => b.reach(event));
          await gate.reached;
          const original = child;
          await gate.stop(mode);
          if (mode === 'pause') {
            let replied = false;
            const queued = report('queued').then(value => { replied = true; return value; });
            // Keep the parent free to receive IPC while checking the child.
            const { stdout } = await promisify(execFile)('ps', ['-o', 'stat=', '-p', String(child.pid)]);
            assert.match(stdout.trim(), /^T/);
            await turn();
            assert.equal(replied, false);
            await gate.restore();
            assert.equal(await queued, 'queued');
          } else {
            await gate.restore();
          }
          assert.equal(original === child, mode === 'pause');
          gate.release();
          await pending;
          assert.equal(await report('resumed'), 'resumed');
        }
        assert.deepEqual(b.events.map(e => e.action),
          Array(2).fill(['hold', 'reach', 'stop', 'stopped', 'restore', 'restored', 'release']).flat());
      }, { processes });
    }
  } finally {
    if (child.exitCode === null && child.signalCode === null) await kill();
  }
});

test('failed assertion releases holds, cancels waits and restores even an uncertain stop', async () => {
  const restored = [];
  const processes = new Map(['a', 'b'].map(node => [node, {
    stop() { if (node === 'b') throw new Error('lost reply'); },
    restore(mode) { restored.push([node, mode]); },
  }]));
  let trace;
  let waiting;
  let released = 0;
  await assert.rejects(withBarriers('failure', async b => {
    trace = b;
    waiting = b.hold(b.step('a', 'list', 1, 1)).reached;
    b.onCleanup(() => restored.push('done'));
    b.onCleanup(() => restored.push('last'));
    for (const node of ['a', 'b']) {
      const s = b.step(node, 'flush', 1, 1);
      const gate = b.hold(s);
      b.reach(s).then(() => ++released);
      await gate.reached;
      if (node === 'a') await gate.stop();
      else await assert.rejects(gate.stop('kill'), /lost reply/);
    }
    assert.fail('fixture assertion');
  }, { processes }), /fixture assertion/);
  await assert.rejects(waiting, { name: 'AbortError' });
  assert.equal(released, 2);
  assert.deepEqual(restored, [['b', 'kill'], ['a', 'pause'], 'last', 'done']);
  assert.deepEqual(trace.events.filter(e => e.action === 'restored').map(e => e.step.node), ['b', 'a']);
  assert.ok(!trace.events.some(e => e.action === 'release'));
});

test('cancellation wakes a pending controller and cleanup errors preserve the original failure', async () => {
  const controller = new AbortController();
  let cleaned = false;
  let signal;
  const result = withBarriers('interrupt', async b => {
    signal = b.signal;
    b.onCleanup(() => { cleaned = true; });
    b.onCleanup(() => { throw new Error('cleanup'); });
    await b.hold(b.step('a', 'write', 1, 1)).reached;
  }, { signal: controller.signal, timeoutMs: 500 });
  await turn();
  controller.abort(new Error('interrupt'));
  const wokeOnAbort = signal.aborted;
  await assert.rejects(result, error => {
    assert.deepEqual(error.errors.map(e => e.message), ['interrupt', 'cleanup']);
    return true;
  });
  assert.ok(wokeOnAbort);
  assert.equal(cleaned, true);
});

test('interruption restores a process even when the case is waiting for its reply', async () => {
  const controller = new AbortController();
  const reply = Promise.withResolvers();
  let restored = false;
  const processes = new Map([['a', {
    stop() {},
    restore() { restored = true; },
  }]]);
  const result = withBarriers('stalled', async b => {
    const s = b.step('a', 'write', 1, 1);
    const gate = b.hold(s);
    const pending = b.reach(s);
    await gate.reached;
    await gate.stop();
    controller.abort(new Error('cancelled'));
    await reply.promise;
    await pending;
  }, { signal: controller.signal, processes });
  const rejected = assert.rejects(result, /cancelled/);
  await turn();
  const restoredBeforeReply = restored;
  reply.resolve();
  await rejected;
  assert.ok(restoredBeforeReply);
});

test('only the gate that stopped a process can restore it', async () => {
  const calls = [];
  const processes = new Map([['a', {
    stop: mode => calls.push(mode),
    restore: mode => calls.push('restore ' + mode),
  }]]);
  await withBarriers('selection', async b => {
    const steps = ['a', 'a', 'outside'].map((node, i) => b.step(node, 'flush', 1, i + 1));
    const [one, two, outside] = steps.map(s => b.hold(s));
    const pending = steps.map(s => b.reach(s));
    await Promise.all([one.reached, two.reached, outside.reached]);
    await assert.rejects(outside.stop(), /unknown fixture process/);
    await assert.rejects(one.stop('invalid'), /unknown stop mode/);
    const stopping = one.stop();
    assert.throws(() => one.release(), /stop in progress/);
    await stopping;
    await assert.rejects(two.stop(), /already stopped/);
    await Promise.all([one.restore(), one.restore()]);
    await two.stop('kill');
    await assert.rejects(one.restore(), /not stopped by this gate/);
    await two.restore();
    for (const gate of [one, two, outside]) gate.release();
    await Promise.all(pending);
  }, { processes });
  assert.deepEqual(calls, ['pause', 'restore pause', 'kill', 'restore kill']);
});

test('release in reverse order and keep a duplicate arrival held with its attempt', async () => {
  await withBarriers('duplicates', async b => {
    const one = b.step('a', 'create', 1, 1);
    const two = b.step('a', 'create', 1, 2);
    const first = b.hold(one);
    const second = b.hold(two);
    const results = [];
    const arrive = (s, n) => b.reach(s, n).then(() => results.push(n));
    const pending = [arrive(one, 1), arrive(two, 2), arrive(one, 3)];
    assert.equal(await first.reached, 1);
    assert.equal(await second.reached, 2);
    second.release();
    await turn();
    assert.deepEqual(results, [2]);
    first.release();
    await Promise.all(pending);
    assert.deepEqual(results, [2, 1, 3]);
  });
});

test('a mutable write event is validated and captured before dispatch', async () => {
  await withBarriers('mutable', async b => {
    const original = b.step('a', 'create', 1, 1);
    let writes = 0;
    const write = async () => ++writes;
    await assert.rejects(b.afterWrite({ ...original, case: 'wrong' }, write), /wrong case/);
    assert.equal(writes, 0);
    const event = { ...original };
    const one = b.hold(original);
    const two = b.hold({ ...original, attempt: 2 });
    const first = b.afterWrite(event, write);
    event.attempt = 2;
    await turn();
    assert.deepEqual(b.events.filter(e => e.action === 'reach').map(e => e.step.attempt), [1]);
    assert.equal(await one.reached, 1);
    one.release();
    assert.equal(await first, 1);
    const second = b.afterWrite(event, write);
    assert.equal(await two.reached, 2);
    two.release();
    assert.equal(await second, 2);
  });
});

for (const logClient of [true, false]) {
  test(`write failure wakes the controller and tears down (client handles error: ${logClient})`, async () => {
    let restored = false;
    const processes = new Map([['a', { stop() {}, restore() { restored = true; } }]]);
    let trace;
    await assert.rejects(withBarriers('lost', async b => {
      trace = b;
      const start = b.step('a', 'before', 1, 1);
      const paused = b.hold(start);
      b.reach(start);
      await paused.reached;
      await paused.stop();
      const s = b.step('a', 'reply', 1, 1);
      const gate = b.hold(s);
      const request = b.afterWrite(s, async () => { throw new Error('store failed'); });
      if (logClient) request.catch(error => b.clientResult(s, error.message));
      await gate.reached;
      assert.fail('failed write reached the reply hold');
    }, { processes, timeoutMs: 500 }), /store failed/);
    await turn();
    assert.ok(restored);
    assert.deepEqual(trace.clientResults.map(e => e.detail), logClient ? ['store failed'] : []);
    assert.deepEqual(trace.events.filter(e => e.action === 'reach').map(e => e.step.operation), ['before']);
  });
}

test('a completed case restores a stopped process and releases outstanding operations', async () => {
  const actions = [];
  const processes = new Map([['a', { stop() { actions.push('stop'); }, restore() { actions.push('restore'); } }]]);
  let pending;
  await withBarriers('done', async b => {
    const s = b.step('a', 'write', 1, 1);
    const gate = b.hold(s);
    pending = b.reach(s);
    await gate.reached;
    await gate.stop();
  }, { processes });
  await pending;
  assert.deepEqual(actions, ['stop', 'restore']);
  await assert.rejects(withBarriers('already-aborted', () => assert.fail('started after abort'),
    { signal: AbortSignal.abort(new Error('already aborted')) }), /already aborted/);
});

test('interruption joins a concurrent restore that finishes while another is pending', async () => {
  const controller = new AbortController();
  const a = Promise.withResolvers();
  const b = Promise.withResolvers();
  const calls = [];
  const processes = new Map([['a', a], ['b', b]].map(([node, wait]) => [node, {
    stop() {}, restore() { calls.push(node); return wait.promise; },
  }]));
  const result = withBarriers('overlap', async barriers => {
    const gates = [];
    for (const node of ['a', 'b']) {
      const step = barriers.step(node, 'write', 1, 1);
      const gate = barriers.hold(step);
      barriers.reach(step);
      await gate.reached;
      await gate.stop();
      gates.push(gate);
    }
    const restoring = gates[0].restore();
    await turn();
    controller.abort(new Error('interrupted'));
    await turn();
    a.resolve();
    await restoring;
    b.resolve();
  }, { processes, signal: controller.signal });
  await assert.rejects(result, error => error === controller.signal.reason);
  assert.deepEqual(calls, ['a', 'b']);
});

test('capture getters once and isolate shared bytes from all readers', async () => {
  await withBarriers('capture', async b => {
    const step = b.step('a', 'write', 1, 1);
    const bytes = new Uint8Array(new SharedArrayBuffer(1));
    bytes[0] = 7;
    const detail = { get value() { b.clientResult(step, 'nested'); return bytes; } };
    b.observe(step, detail);
    const gate = b.hold(step);
    const pending = b.reach(step, detail);
    const receipt = await gate.reached;
    gate.release();
    await pending;
    bytes[0] = 8;
    receipt.value[0] = 9;
    assert.deepEqual(b.events.map(e => e.sequence), [1, 2, 3, 4, 5, 6]);
    assert.deepEqual(b.clientResults.map(e => e.sequence), [1, 4]);
    b.events[1].detail.value[0] = 10;
    assert.equal(b.events[1].detail.value[0], 7);
    assert.equal(b.eventsSince(4)[0].detail.value[0], 7);
  });
});

test('a full trace fails the case without blocking teardown', async () => {
  let trace;
  let restored = false;
  const processes = new Map([['a', { stop() {}, restore() { restored = true; } }]]);
  await assert.rejects(withBarriers('full', async b => {
    trace = b;
    const s = b.step('a', 'write', 1, 1);
    const gate = b.hold(s);
    b.reach(s);
    await gate.reached;
    await gate.stop();
    for (let i = 0; i < 10; ++i) b.observe(s, i);
  }, { processes, maxEvents: 5 }), /exceeded 5 events/);
  assert.ok(restored);
  assert.equal(trace.events.length, 5);
});

test('trace exhaustion before dispatch neither stops nor restores a live child', async () => {
  const calls = [];
  const processes = new Map([['a', {
    stop() { calls.push('stop'); },
    restore() { calls.push('restore'); },
  }]]);
  await assert.rejects(withBarriers('before-stop', async b => {
    const step = b.step('a', 'write', 1, 1);
    const gate = b.hold(step);
    b.reach(step);
    await gate.reached;
    await gate.stop('kill');
  }, { processes, maxEvents: 2 }), /exceeded 2 events/);
  assert.deepEqual(calls, []);
});
