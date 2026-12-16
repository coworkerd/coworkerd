import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { checkReturn } from './takeover-return.mjs';

const object = 'b'.repeat(64);
const scope = { namespaceId: 'a'.repeat(64), shard: 7 };
const prefix = 'do/' + scope.namespaceId + '/shards/7/epochs/';
const file = (suffix, fields) => ({ key: prefix + suffix, body: JSON.stringify({ format: 1879048193, ...fields }) });
const hash = body => createHash('sha256').update(body).digest('hex');
const old = { nodeId: 'a', nodeEpoch: '9', epoch: '1' };
const next = { nodeId: 'b', nodeEpoch: '2', epoch: '2' };
const sole = { ...scope, partners: [], confirmations: 0 };

function sample() {
  const entries = [
    file('0000000000000001', { ...sole, ...old, nonce: '1'.repeat(32) }),
    file('0000000000000001.start', { start: 'open' }),
    file('0000000000000002', { ...sole, ...next, nonce: '2'.repeat(32), previous: old }),
  ];
  const release = file('0000000000000001.released', { ...scope, ...old });
  const start = file('0000000000000002.start', { start: 'open' });
  const parsed = [
    { key: start.key, parsed: { ...scope, kind: 'start', term: '2' } },
    { key: 'log', parsed: { namespaceId: scope.namespaceId, kind: 'small-log', objectId: object,
      number: 0, generation: 1, term: '1', first: '1', last: '1' } },
  ];
  const events = [
    { node: 'a', method: 'PUT', key: 'log', status: 200, start: 6, end: 7, digest: hash('log') },
    { node: 'a', method: 'PUT', key: release.key, status: 200, start: 8, end: 9, digest: hash(release.body) },
    { node: 'b', method: 'GET', key: release.key, status: 200, start: 10, end: 11, digest: hash(release.body) },
    { node: 'b', method: 'PUT', key: start.key, status: 200, start: 12, end: 13, digest: hash(start.body) },
    { node: 'b', method: 'GET', key: 'log', status: 206, start: 14, end: 15, digest: hash('log') },
  ];
  return {
    pending: { entries, keys: [], traffic: { seq: 5 } }, object, parsed, release,
    returned: { nodeId: 'a', epoch: '10' },
    after: { entries: [...entries, release, start], keys: parsed.map(row => row.key),
      traffic: { events, seq: 15, overflow: false } },
  };
}

test('a returning sole owner publishes before its old release and the same successor sees it before OPEN', () => {
  checkReturn(sample());
  for (const [index, change] of [
    [0, { node: 'b' }], [0, { start: 4 }], [0, { end: 9 }], [0, { status: 412 }],
    [1, { node: 'b' }], [1, { digest: hash('other') }], [1, { start: 12, end: 13 }],
    [2, { method: 'LIST' }], [2, { node: 'a' }], [2, { digest: hash('other') }], [2, { end: 13 }],
    [3, { digest: hash('void') }], [4, { start: 12 }], [4, { digest: hash('other') }], [4, { end: 16 }],
  ]) {
    const input = sample();
    Object.assign(input.after.traffic.events[index], change);
    assert.throws(() => checkReturn(input), assert.AssertionError);
  }
  for (const change of [
    input => {
      input.after.traffic.events[1].digest = hash('same wrong marker');
      input.after.traffic.events[2].digest = hash('same wrong marker');
    },
    input => { input.returned.epoch = '9'; },
    input => { input.returned.nodeId = 'b'; },
    input => { input.release.body = input.release.body.replace('"9"', '"10"'); },
    input => { input.pending.keys = ['log']; },
    input => { input.after.entries[2] = { ...input.after.entries[2], body: input.after.entries[2].body + ' ' }; },
    input => { input.after.traffic.overflow = true; },
    input => { input.parsed[1].parsed.objectId = 'd'.repeat(64); },
  ]) {
    const input = sample();
    change(input);
    assert.throws(() => checkReturn(input), assert.AssertionError);
  }
});
