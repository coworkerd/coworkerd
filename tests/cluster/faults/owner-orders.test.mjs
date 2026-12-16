import assert from 'node:assert/strict';
import test from 'node:test';
import { checksum } from './restart-replay.mjs';
import { checkRows, replayOwner } from './owner-history.mjs';

// A and B are distinct, numbered client writes to the same row set.
// Each commit includes the local flush. A quorum step represents both
// partner flushes of a three-partner term. A, B and the takeover can each
// run while a result is in flight. The old request is already dispatched
// when the owner stalls. Its *effect* need not precede the new cut.
function* schedules(done = []) {
  const dependencies = {
    A: [], 'quorum-A': ['A'], 'reply-A': ['quorum-A'],
    B: [], 'quorum-B': ['B'], 'reply-B': ['quorum-B'],
    dispatch: [], complete: ['dispatch'], fence: ['dispatch'], list: ['fence'], cut: ['list'],
  };
  if (done.length === Object.keys(dependencies).length) yield done;
  for (const [step, after] of Object.entries(dependencies)) {
    if (done.includes(step) || !after.every(s => done.includes(s))) continue;
    if (step === 'dispatch' && !done.includes('A') && !done.includes('B')) continue;
    yield* schedules([...done, step]);
  }
}

const row = id => ({ id, value: 'value-' + id });
const ids = ['', 'A', 'B', 'AB', 'BA'];
const pages = new Map(ids.map(s => [s, Buffer.alloc(512, s || '.')]));
const sums = new Map(ids.map(s => [s, checksum([pages.get(s)])]));

// The seed is commit 1. One page changes per write. The model's log
// encodes the final contents, while the client knows only the two calls.
function file(kind, term, before, after) {
  const first = BigInt(before === null ? 1 : before.length + 2);
  return {
    key: [kind, term, first, after].join('/'), kind, term, first, last: BigInt(after.length + 1),
    size: 512, count: 1, changes: new Map([[1, pages.get(after)]]),
    before: before === null ? 0n : sums.get(before), after: sums.get(after),
  };
}
const seed = file('small-log', 1n, null, '');
const replacement = file('snapshot', 1n, null, '');

function exercise(order, late, cache, seen) {
  // The bucket, the confirmed prefix held on the surviving disks, and the
  // client results are independent. Never fill the bucket from replies.
  const bucket = new Map([[seed.key, seed]]);
  if (late === 'delete') bucket.set(replacement.key, replacement);
  let current = '', durable = '', published = '', listed, pending, cut;
  let fenced = false;
  const writes = new Map(), replies = [];
  function probe() {
    const names = [...bucket.keys()].sort().join(',');
    if (!cache.has(names)) cache.set(names, replayOwner([...bucket.values()]));
    return cache.get(names);
  }
  function put(log) {
    if (!bucket.has(log.key)) bucket.set(log.key, log);
  }
  for (const step of order) {
    const [op, id] = step.split('-');
    switch (op) {
      case 'A':
      case 'B':
        if (fenced && !cut) {
          writes.set(op, { outcome: 'refused' });
        } else {
          current += op;
          writes.set(op, { term: cut ? 2n : 1n, after: current, outcome: 'uncertain' });
        }
        break;
      case 'quorum': {
        const w = writes.get(id);
        if (!w.term || (w.term === 1n && fenced)) break;
        // A later cumulative flush covers the predecessor too.
        if (w.after.length > durable.length) durable = w.after;
        w.outcome = 'confirmed';
        if (cut) put(file('small-log', 2n, listed, durable));
        break;
      }
      case 'reply':
        replies.push({ detail: { database: 0, ...row(id), outcome: writes.get(id).outcome } });
        break;
      case 'dispatch':
        pending = current;
        break;
      case 'complete':
        seen.add(cut ? 'after cut' : listed !== undefined ? 'after listing' : fenced ? 'after fence' : 'before fence');
        if (late === 'create') {
          put(file('small-log', 1n, '', pending));
          if (pending.length > published.length) published = pending;
        } else {
          bucket.delete(seed.key);
        }
        break;
      case 'fence':
        fenced = true;
        // The intersecting partner uploads before answering the successor.
        if (durable) put(file('small-log', 1n, '', durable));
        if (durable.length > published.length) published = durable;
        break;
      case 'list': {
        listed = published;
        assert.ok(listed.startsWith(durable), 'lost quorum prefix');
        break;
      }
      case 'cut':
        cut = { key: 'cut/' + listed, kind: 'cut', term: 2n, first: BigInt(listed.length + 2), previous: null };
        put(cut);
        current = durable = listed;
        break;
    }
    const result = probe();
    const expected = cut ? durable : published;
    assert.equal(result.through, BigInt(expected.length + 1), 'wrong recovered position');
    assert.equal(result.sum, sums.get(expected), 'wrong recovered checksum');
    assert.deepEqual(result.pages, [pages.get(expected)]);
  }
  for (const { detail } of replies) {
    seen.add(detail.outcome);
    if (detail.outcome === 'uncertain') seen.add(durable.includes(detail.id) ? 'kept' : 'absent');
  }
  checkRows(replies, 0, [...durable].map(row));
}

for (const late of ['create', 'delete']) {
  test('two writes, takeover and a late ' + late, t => {
    const cache = new Map(), seen = new Set();
    let count = 0;
    for (const order of schedules()) {
      try {
        exercise(order, late, cache, seen);
      } catch (cause) {
        throw new Error(order.join(' → '), { cause });
      }
      count++;
    }
    t.diagnostic(count + ' schedules, ' + cache.size + ' distinct listings');
    assert.equal(count, 20160);
    assert.deepEqual(seen, new Set(['before fence', 'after fence', 'after listing', 'after cut',
      'confirmed', 'refused', 'uncertain', 'kept', 'absent']));
  });
}
