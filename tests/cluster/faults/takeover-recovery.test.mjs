import assert from 'node:assert/strict';
import test from 'node:test';
import { withBarriers } from './barriers.mjs';
import { checkBucketRecovery } from './takeover.mjs';

const open = { case: 'takeover', node: 'owner', position: 'root', attempt: 2, instance: 'new', term: 3n };
const history = {
  prefix: 'root/', cut: { key: 'root/cut', start: 5n }, through: 4n,
  files: new Map([
    ['root/base', { etag: '"base"', size: 100 }],
    ['root/log', { etag: '"log"', size: 60 }],
  ]),
};

async function trace(offsets = [0]) {
  return withBarriers(open.case, async b => {
    const emit = (operation, detail, part = open.position) =>
      b.reach(b.step(open.node, operation, part, open.attempt), { instance: 'new', term: 3n, ...detail });
    const parent = { parent: open.position, openAttempt: 2 };
    await emit('first-open', {});
    for (const [i, offset] of offsets.entries()) {
      const count = offsets.length === 1 ? 3 : 1;
      await emit('listing', { ...parent, key: 'root/', offset, count }, 'page-' + i);
    }
    await emit('cut-answer', { key: 'root/cut', start: 5n });
    await emit('read', { ...parent, key: 'root/base', etag: '"base"', ifMatch: '"base"',
      begin: 0, end: 100 }, 'base');
    // Overlapping responses in reverse order cover the whole log.
    await emit('read', { ...parent, key: 'root/log', etag: '"log"', ifMatch: '"log"', begin: 20, end: 60 }, 'tail');
    await emit('read', { ...parent, key: 'root/log', etag: '"log"', ifMatch: '"log"', begin: 0, end: 30 }, 'head');
    await emit('serve', { through: 4n });
    return b.events;
  });
}

test('cold takeover binds the listing, cut and service to the same opening', async () => {
  const rows = await trace();
  const check = events => checkBucketRecovery(events, open, history);
  check(rows);
  const change = (op, detail) => rows.map(e => e.step.operation === op ?
    { ...e, detail: { ...e.detail, ...detail } } : e);
  for (const op of ['first-open', 'cut-answer', 'serve']) {
    assert.throws(() => check(rows.filter(e => e.step.operation !== op)), /expected one/);
    assert.throws(() => check([...rows, rows.find(e => e.step.operation === op)]), /expected one/);
  }
  assert.throws(() => check(change('listing', { key: 'other/' })), /listing prefix/);
  assert.throws(() => check(change('listing', { offset: 1 })), /missing directory/);
  for (const count of [0, 1]) {
    assert.throws(() => check(change('listing', { count })), /missing directory/);
  }
  check(await trace([0, 1]));
  const repeated = await trace([0, 0]);
  assert.throws(() => check(repeated), /missing directory/);
  assert.throws(() => check(change('cut-answer', { key: 'other/cut' })), /cut key/);
  for (const start of [4n, 6n]) {
    const wrong = change('cut-answer', { start });
    assert.throws(() => check(wrong), /cut boundary/);
    assert.throws(() => checkBucketRecovery(wrong, open, { ...history, cut: { ...history.cut, start } }),
      /cut boundary/);
  }
  assert.throws(() => check(change('serve', { through: 3n })), /recovery position/);
  for (const [op, sequence, message] of [
    ['cut-answer', 1, /cut outside/], ['serve', 3, /cut outside/],
    ['listing', 1, /listing outside/], ['listing', 4, /listing outside/],
    ['read', 2, /read outside/], ['read', 7, /read outside/],
  ]) {
    assert.throws(() => check(rows.map(e => e.step.operation === op ? { ...e, sequence } : e)), message);
  }
});

test('only pinned bucket ranges from this attempt can cover the required files', async () => {
  const rows = await trace();
  const check = replace => checkBucketRecovery(rows.flatMap(e =>
    e.step.position === 'tail' ? replace(e) : e), open, history);
  const changed = detail => check(e => ({ ...e, detail: { ...e.detail, ...detail } }));
  for (const [detail, message] of [
    [{ instance: 'stopped' }, /wrong instance/], [{ term: 2n }, /wrong term/],
    [{ openAttempt: 1 }, /wrong open attempt/], [{ parent: 'sibling' }, /incomplete/],
    [{ key: 'root/other' }, /unexpected recovery/], [{ etag: '"other"' }, /changed recovery/],
    [{ ifMatch: undefined }, /If-Match/], [{ ifMatch: '"other"' }, /If-Match/],
    [{ begin: 31 }, /gap/], [{ end: 59 }, /incomplete/],
  ]) assert.throws(() => changed(detail), message);
  for (const range of [{ begin: -1 }, { begin: 20.5 }, { begin: 60 }, { end: 61 }, { end: 59.5 }]) {
    assert.throws(() => check(e => [e, { ...e, detail: { ...e.detail, ...range } }]), /invalid recovery range/);
  }
  for (const [step, message] of [
    [{ case: 'other' }, /wrong case/], [{ node: 'previous' }, /wrong node/], [{ attempt: 1 }, /incomplete/],
  ]) assert.throws(() => check(e => ({ ...e, step: { ...e.step, ...step } })), message);
  assert.throws(() => check(e => ({ ...e, action: 'release' })), /incomplete/);
  assert.throws(() => checkBucketRecovery(rows.filter(e => e.step.position !== 'base'), open, history),
    /incomplete/);
});
