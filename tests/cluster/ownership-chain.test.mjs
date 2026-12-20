import assert from 'node:assert/strict';
import test from 'node:test';
import { checkChains, refusedWrite, transition } from './ownership-chain.mjs';

test('all shard chains alternate from 1, including an ended tip', () => {
  const namespaceId = 'a'.repeat(64);
  const prefix = 'do/' + namespaceId + '/shards/';
  const keys = ['1/terms/00000001', '1/terms/00000001.end', '1/terms/00000002',
    '2/terms/00000001', '2/terms/00000001.end'].map(name => prefix + name);
  const records = Object.fromEntries(keys.map((key, i) => [key, {
    format: 2, namespaceId, shard: i < 3 ? 1 : 2, term: i === 2 ? 2 : 1, nodeId: i === 0 ? 'a' : 'b',
    ...(key.endsWith('.end') ? { kind: 'taken' } : { partners: ['c'] }),
  }]));
  const chains = checkChains({ keys, records });
  assert.equal(chains.size, 2);
  const owner = { nodeId: 'a', epoch: '1' };
  assert.equal(transition(chains.get(namespaceId + '/1'), owner, 'taken').next.nodeId, 'b');
  for (const bad of [keys.slice(1), keys.toSpliced(1, 1), keys.toSpliced(3, 1),
    keys.concat(keys.at(-1)), keys.concat(prefix + '3/owner')]) {
    assert.throws(() => checkChains({ keys: bad, records }), assert.AssertionError);
  }
  records[keys.at(-1)].kind = 'void';
  assert.throws(() => checkChains({ keys, records }), assert.AssertionError);
});

test('a transport loss or ambiguous write is never counted as a refusal', () => {
  const reply = body => ({ status: 503, text: JSON.stringify(body) });
  for (const value of [undefined, reply({ code: 'RESULT_UNCERTAIN' }), reply({ code: 'STORAGE_UNAVAILABLE' }),
    { status: 502, text: 'bad gateway' }]) assert.equal(refusedWrite(value), false);
  assert.ok(refusedWrite(reply({ code: 'DO_SHARD_WAITING' })));
  assert.ok(refusedWrite(reply({ dispatched: false })));
});
