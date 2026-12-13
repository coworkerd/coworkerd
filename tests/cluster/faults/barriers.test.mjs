import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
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
    assert.equal(b.events.length, 5);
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
          await gate.restore();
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
  }, { signal: controller.signal });
  await turn();
  controller.abort(new Error('interrupt'));
  assert.equal(signal.aborted, true);
  await assert.rejects(result, error => {
    assert.deepEqual(error.errors.map(e => e.message), ['interrupt', 'cleanup']);
    return true;
  });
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
    await one.stop();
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
