import assert from 'node:assert/strict';
import { oxKeys } from '../../tests/cluster/faults/ox.mjs';

const binary = process.argv[2];
const namespaceId = 'a'.repeat(64);
const objectId = 'fffffffffffffc11' + 'b'.repeat(48);
const scope = { namespaceId, shard: 17 };
const root = { namespaceId, objectId, number: 0 };
const facet = { ...root, number: 26 };
const term = { generation: 1, term: '175' };
const shard = 'do/' + namespaceId + '/shards/17/';
const termKey = shard + 'terms/000000af';
const db = 'do/' + namespaceId + '/objects/' + objectId + '/';
const end = '0000000000000010-00000001-00000000000000af.ltx';
const presence = 'e'.repeat(32);
const locator = 'alarm-wake/by-owner/node-a/00000000000000000002/' + namespaceId + '/17/00000000000000000175/';
const rows = [
  [termKey, { kind: 'term', ...scope, term: '175' }],
  [termKey + '.end', { kind: 'end', ...scope, term: '175' }],
  [shard + 'terms/ffffffff.end', { kind: 'end', ...scope, term: '4294967295' }],
  [termKey + '.start', null],
  [termKey + '.released', null],
  [shard + 'epochs/00000000000000af', null],
  [shard + 'owner', null],
  [locator + presence, { kind: 'locator', ...scope, nodeId: 'node-a', memberEpoch: '2', term: '175', presence }],
  [shard + 'alarms/' + objectId + '/00000001-00000000000000af-0000000000000000-ffffffffffffffff',
    { kind: 'hint', ...scope, objectId, ...term, commit: '0', dueUnixMs: '18446744073709551615' }],
  [db + 'facets/0000001a', { kind: 'facet', ...facet }],
  [db + 'facets/0000001a.deleted', { kind: 'facet-mark', ...facet }],
  [db + '0000001a/log0-000000000000000a-' + end,
    { kind: 'small-log', ...facet, ...term, first: '10', last: '16' }],
  [db + '0000001a/log1-0000000000000001-' + end,
    { kind: 'merged-log', ...facet, ...term, first: '1', last: '16' }],
  [db + '00000000/snapshot-' + end, { kind: 'snapshot', ...root, ...term, first: '1', last: '16' }],
  [db + '00000000/cut-0000000000000001-00000002-0000000000000001-00000000-0000000000000000',
    { kind: 'cut', ...root, generation: 2, term: '1', first: '1', last: '1', previousCut: null }],
  [db + '0000001a/cut-0000000000000011-00000002-0000000000000001-00000001-00000000000000af',
    { kind: 'cut', ...facet, generation: 2, term: '1', first: '17', last: '17', previousCut: term }],
  [db + '0000001a/log/0/000000000000000a-' + end, null],
  [db + '0000001a/log/1/0000000000000001-' + end, null],
  [db + '00000000/snapshot/' + end, null],
  [db + '00000000/cut/0000000000000001-00000002-0000000000000001-00000000-0000000000000000', null],
  [termKey + '.open', null],
  ['unknown\n' + termKey, null],
  [termKey, { kind: 'term', ...scope, term: '175' }],
];

assert.deepEqual(await oxKeys(binary, []), []);
const names = rows.map(([key]) => key);
assert.deepEqual(await oxKeys(binary, names), rows.map(([key, parsed]) => ({ key, parsed })));
await assert.rejects(oxKeys(binary, [termKey + '\0' + termKey]));
await assert.rejects(oxKeys(binary, names, { signal: AbortSignal.abort() }));
await assert.rejects(oxKeys(binary + '.missing', names));
