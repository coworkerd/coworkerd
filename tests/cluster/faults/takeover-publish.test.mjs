import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { checkBucket, checkReads } from './takeover-publish.mjs';

const order = ['a', 'b', 'c'];
const owner = { nodeId: 'a', epoch: '7' };
const successor = { nodeId: 'b', epoch: '9' };
const format = 1;
const bytes = readFileSync(new URL('../../../node/data/ltx-v0.5.2/snapshot.ltx', import.meta.url));
const hash = data => createHash('sha256').update(data).digest('hex');

function sample() {
  const roots = ['a', 'b'].map((id, shard) => {
    const object = String(shard).repeat(64);
    const reply = { id: object, value: id };
    return { namespaceId: id.repeat(64), object, shard, order, value: id,
      confirmed: reply, before: reply, recovered: reply };
  });
  const entries = [], parsed = [], events = [];
  for (const { namespaceId, object, shard } of roots) {
    const scope = { namespaceId, shard };
    const db = { namespaceId, objectId: object, generation: 1, number: 0 };
    function add(kind, term, fields, record = {}) {
      const key = [namespaceId, kind, term].join('/');
      parsed.push({ key, parsed: { kind, term, ...fields } });
      const body = kind === 'small-log' ? bytes.toString('base64') : JSON.stringify({ format, ...record });
      entries.push({ key, body });
      return { key, digest: hash(kind === 'small-log' ? bytes : body) };
    }
    function open(term, member, partners, previous) {
      add('term', term, scope, { ...scope, epoch: term, nodeId: member.nodeId, nodeEpoch: member.epoch,
        partners, previous, nonce: term.repeat(32), confirmations: 1 });
      return add('start', term, scope, { start: 'open' });
    }
    open('1', owner, ['b', 'c']);
    const start = open('2', successor, ['c'], { epoch: '1', nodeId: 'a', nodeEpoch: '7' });
    add('cut', '1', { ...db, first: '1', last: '1', previousCut: null });
    add('cut', '2', { ...db, first: '2', last: '2', previousCut: { generation: 1, term: '1' } });
    const alarm = { ...scope, generation: 1, objectId: object, dueUnixMs: '0' };
    const first = add('hint', '1', { ...alarm, commit: '1' });
    const hint = add('hint', '2', { ...alarm, commit: '0' });
    const log = add('small-log', '1', { ...db, first: '1', last: '1' });
    for (const [index, file] of [first, log, hint, start, log].entries()) {
      events.push({ ...file, node: 'b', method: index === 4 ? 'GET' : 'PUT',
        status: index === 4 ? 206 : 200, start: index * 2 + 4, end: index * 2 + 5 });
    }
  }
  const before = { entries: entries.filter((_, i) => i % 9 < 2), traffic: { seq: 3 } };
  return { roots, owner, successor, before, parsed, after: { entries, traffic: { events, overflow: false, seq: 13 } } };
}

test('a second tenant cannot replace the first value before or after takeover', () => {
  checkReads(sample().roots);
  for (const field of ['namespaceId', 'object', 'value', 'confirmed', 'before', 'recovered']) {
    const { roots } = sample();
    roots[1][field] = roots[0][field];
    assert.throws(() => checkReads(roots), assert.AssertionError);
  }
  const { roots } = sample();
  roots[0].recovered = { id: roots[0].object, value: roots[1].value };
  assert.throws(() => checkReads(roots), assert.AssertionError);
});

test('both tenant histories require matching records, publication and a later bucket read', () => {
  checkBucket(sample());
  for (const change of [
    s => { s.after.entries[12].body = s.after.entries[11].body; },
    s => { s.after.entries[11].body = s.after.entries[11].body.replace('"7"', '"8"'); },
    s => { s.after.entries[11].body = s.after.entries[11].body.replace('"format":1', '"format":1.00000000000000001'); },
    s => { s.after.entries[15].body = '{}'; s.after.traffic.events[5].digest = hash('{}'); },
    s => { s.parsed[14].parsed.previousCut = null; },
    s => { s.parsed[16].parsed.commit = '1'; },
    s => { s.parsed[17].parsed.objectId = s.roots[0].object; },
    s => { s.after.entries[17].body = Buffer.alloc(bytes.length).toString('base64'); },
    s => { s.after.traffic.overflow = true; },
    s => { s.before.entries.pop(); },
    s => { s.parsed.push({ key: 'unknown', parsed: null }); s.after.entries.push({ key: 'unknown' }); },
  ]) {
    const input = sample();
    change(input);
    assert.throws(() => checkBucket(input), assert.AssertionError);
  }
  for (const [index, change] of [
    [0, { end: 7 }], [1, { node: 'a' }], [1, { status: 412 }], [1, { end: 11 }], [2, { end: 11 }],
    [3, { digest: hash('void') }], [4, { node: 'c' }], [4, { start: 10 }], [4, { digest: hash('other') }],
  ]) {
    const input = sample();
    Object.assign(input.after.traffic.events[5 + index], change);
    assert.throws(() => checkBucket(input), assert.AssertionError);
  }
});
