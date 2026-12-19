import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { checkPublished } from './ownership-end-race.case.mjs';
import { checkBucket, checkReads } from './takeover-publish.mjs';

const order = ['a', 'b', 'c'];
const owner = { nodeId: 'a', epoch: '7' };
const successor = { nodeId: 'b', epoch: '9' };
const format = 2;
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
      const key = ['term', 'end'].includes(kind)
        ? 'do/' + namespaceId + '/shards/' + shard + '/terms/' + term.padStart(8, '0') + (kind === 'end' ? '.end' : '')
        : [namespaceId, kind, term].join('/');
      parsed.push({ key, parsed: { kind, term, ...fields } });
      const body = kind === 'small-log' ? bytes.toString('base64') : JSON.stringify({ format, ...record });
      entries.push({ key, body });
      return { key, digest: hash(kind === 'small-log' ? bytes : body) };
    }
    function open(term, member, partners) {
      return add('term', term, scope, { ...scope, term: Number(term), nodeId: member.nodeId, nodeEpoch: member.epoch,
        instance: 'instance-' + term, partners, nonce: term.repeat(32), confirmations: 1 });
    }
    open('1', owner, ['b', 'c']);
    const taken = add('end', '1', scope, { ...scope, term: 1, kind: 'taken', nodeId: 'b', nodeEpoch: '9' });
    const start = open('2', successor, ['c']);
    add('cut', '1', { ...db, first: '1', last: '1', previousCut: null });
    add('cut', '2', { ...db, first: '2', last: '2', previousCut: { generation: 1, term: '1' } });
    const alarm = { ...scope, generation: 1, objectId: object, dueUnixMs: '0' };
    const first = add('hint', '1', { ...alarm, commit: '1' });
    const hint = add('hint', '2', { ...alarm, commit: '0' });
    const log = add('small-log', '1', { ...db, first: '1', last: '1' });
    for (const [index, file] of [taken, first, log, hint, start, log].entries()) {
      events.push({ ...file, node: 'b', method: index === 5 ? 'GET' : 'PUT',
        status: index === 5 ? 206 : 200, start: index * 2 + 4, end: index * 2 + 5 });
    }
  }
  const before = { entries: entries.filter((_, i) => i % 8 === 0), traffic: { seq: 3 } };
  return { roots, owner, successor, before, parsed, after: { entries, traffic: { events, overflow: false, seq: 15 } } };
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
    s => { s.after.entries[10].body = s.after.entries[9].body; },
    s => { s.after.entries[8].body = s.after.entries[8].body.replace('"7"', '"8"'); },
    s => { s.after.entries[10].body = s.after.entries[10].body.replace('"format":2', '"format":2.00000000000000001'); },
    s => { s.after.entries[13].body = '{}'; s.after.traffic.events[9].digest = hash('{}'); },
    s => { s.parsed[12].parsed.previousCut = null; },
    s => { s.parsed[14].parsed.commit = '1'; },
    s => { s.parsed[15].parsed.objectId = s.roots[0].object; },
    s => { s.after.entries[15].body = Buffer.alloc(bytes.length).toString('base64'); },
    s => { s.after.traffic.overflow = true; },
    s => { s.before.entries.pop(); },
    s => { s.parsed.push({ key: 'unknown', parsed: null }); s.after.entries.push({ key: 'unknown' }); },
  ]) {
    const input = sample();
    change(input);
    assert.throws(() => checkBucket(input));
  }
  for (const [index, change] of [
    [0, { end: 12 }], [1, { end: 9 }], [2, { node: 'a' }], [2, { status: 412 }], [2, { end: 13 }],
    [3, { end: 13 }], [4, { digest: hash('wrong') }], [5, { node: 'c' }], [5, { start: 12 }],
    [5, { digest: hash('other') }],
  ]) {
    const input = sample();
    Object.assign(input.after.traffic.events[6 + index], change);
    assert.throws(() => checkBucket(input));
  }
});

test('I1/E4: refuse old hints, an owner taking its own term or a changed record', () => {
  for (const change of [
    s => s.after.entries.push({ key: 'do/' + s.roots[0].namespaceId + '/shards/0/owner', body: '{}' }),
    s => { s.before.entries[0] = { ...s.before.entries[0], body: s.before.entries[0].body + ' ' }; },
    s => { s.after.entries[1].body = s.after.entries[1].body.replace('"b"', '"a"').replace('"9"', '"7"'); },
  ]) {
    const changed = structuredClone(sample());
    change(changed);
    assert.throws(() => checkBucket(changed), assert.AssertionError);
  }
});

test('E1: dispatch requires a completed upload of these bytes for this object', () => {
  const root = { namespaceId: 'a'.repeat(64), object: 'b'.repeat(64) };
  const key = 'do/' + root.namespaceId + '/objects/' + root.object + '/00000000/' +
    'log0-0000000000000001-0000000000000001-00000001-0000000000000001.ltx';
  const entries = [{ key, body: bytes.toString('base64') }];
  const put = { key, method: 'PUT', status: 200, digest: hash(bytes), end: 5 };
  const check = edit => checkPublished(root, { entries, traffic: { events: [{ ...put, ...edit }] } }, { start: 6 });
  check({});
  for (const edit of [{ end: 7 }, { key: key + '.other' }, { digest: 'wrong' }, { status: 412 }]) {
    assert.throws(() => check(edit), /E1: no upload/);
  }
});
