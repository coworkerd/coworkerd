import assert from 'node:assert/strict';
import test from 'node:test';
import { historyOf, readChains, termName } from './ownership-chain.mjs';

const root = { namespaceId: 'a'.repeat(64), shard: 12 };
const base = 'do/' + root.namespaceId + '/shards/12/terms/';
const common = { format: 2, ...root, term: 1, nodeId: 'a', nodeEpoch: '7' };
const term = { ...common, partners: ['b'], confirmations: 1, instance: 'first', nonce: '1'.repeat(32) };
const taken = { ...common, kind: 'taken', nodeId: 'b', nodeEpoch: '2' };
const item = (name, value) => ({ key: base + name, body: JSON.stringify(value) });
const first = item('00000001', term);
const end = item('00000001.end', taken);
const second = item('00000002', { ...term, term: 2, nodeId: 'b', nodeEpoch: '2', partners: ['a'] });

test('I1/I3: a gap is visible across pages until a complete listing restores the end mark', () => {
  assert.equal(termName(root, 10), base + '0000000a');
  assert.throws(() => termName(root, 2 ** 32), /I1/);
  for (const rows of [[first, second], [end], [first, end, end], [first, first], [second, first]]) {
    assert.throws(() => readChains(rows), /I1/);
  }
  assert.deepEqual(historyOf(readChains([first, end]), root), [{ record: term, end: taken }]);
  const good = [first, item('00000001.backup', {}), end, second];
  assert.equal(historyOf(readChains(good), root).at(-1).record.term, 2);
  assert.throws(() => readChains([...good, { key: 'do/b/shards/5/terms/00000002' }]), /I1/);
});

test('E4: only the owner can continue or release, a sole holder must be retired before taken', () => {
  const sole = item('00000001', { ...term, partners: [], confirmations: 0 });
  const finish = mark => item('00000001.end', mark);
  for (const mark of [{ ...taken, kind: 'unknown' }, { ...taken, kind: 'released' },
    { ...taken, kind: 'continued' }, { ...common, kind: 'taken' }, { ...taken, term: 2 },
    { ...taken, format: 1 }, { ...taken, shard: 0 }]) {
    assert.throws(() => readChains([first, finish(mark)]), /E4/);
  }
  const returned = finish({ ...common, kind: 'continued', nodeEpoch: '8' });
  assert.throws(() => readChains([first, returned]), /E4/);
  readChains([sole, returned]);
  assert.throws(() => readChains([sole, end]), /E4/);
  readChains([sole, end], new Set(['a']));
});
