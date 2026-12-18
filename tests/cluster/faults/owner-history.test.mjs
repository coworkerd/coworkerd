import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import { withBarriers } from './barriers.mjs';
import { checkCommits, checkDelete, checkRows, ownerFiles, replayOwner } from './owner-history.mjs';
import { checksum } from './restart-replay.mjs';

const db = { namespaceId: 'test', objectId: 'ledger', number: 0 };
const term = { generation: 1, term: '9' };
const base = { key: 'base', parsed: { ...db, ...term, kind: 'snapshot', first: '1', last: '1' },
  bytes: readFileSync(new URL('../../../node/data/ltx-v0.5.2/snapshot.ltx', import.meta.url)) };
const tail = { key: 'tail', parsed: { ...db, ...term, kind: 'small-log', first: '2', last: '3' },
  bytes: readFileSync(new URL('../../../node/data/ltx-v0.5.2/log.ltx', import.meta.url)) };
const [snapshot, log] = ownerFiles([base, tail], db);

test('native names select one database and must agree with the LTX bytes', () => {
  const listing = [tail, { key: 'future', parsed: null }, base,
    { ...tail, key: 'facet', parsed: { ...tail.parsed, number: 1 } }];
  const files = ownerFiles(listing, db);
  const result = replayOwner(files);
  assert.deepEqual(result.selected, ['base', 'tail']);
  assert.equal(result.sum, 0xdaae75b17a6d5ba6n);
  assert.throws(() => ownerFiles([{ ...tail, parsed: { ...tail.parsed, last: '4' } }], db), /wrong LTX end/);
  const bytes = Buffer.from(tail.bytes);
  bytes[39] ^= 1;
  assert.throws(() => ownerFiles([{ ...tail, bytes }], db), /file checksum/);
  assert.throws(() => replayOwner([log]), /gap/);
  assert.throws(() => replayOwner([snapshot, { ...log, before: 0n }]), /pre-apply/);
});

test('overlapping logs, cut chain and a snapshot pinned while the next write commits', () => {
  const pages = replayOwner([snapshot, log]).pages;
  const pinned = { ...snapshot, last: 3n, after: log.after, changes: new Map([[1, pages[0]], [2, pages[1]]]) };
  const next = Buffer.alloc(512, 'Z');
  const write = { ...log, key: 'four', first: 4n, last: 4n, before: log.after,
    after: checksum([pages[0], next]), changes: new Map([[2, next]]) };
  const overlap = { ...write, key: 'overlap', first: 2n, before: log.before };
  const merge = { ...write, key: 'merge', kind: 'merged-log' };
  const late = { ...write, key: 'late', first: 5n, last: 5n, before: write.after };
  const cut = { key: 'cut', kind: 'cut', term: log.term + 1n, first: 5n, previous: null };
  const orphan = { ...cut, key: 'orphan', term: log.term, first: 4n };
  for (const order of [[write, merge, overlap], [overlap, merge, write]]) {
    const files = [...order, pinned, snapshot, log, cut, orphan, late];
    assert.deepEqual(replayOwner(files).selected, ['base', 'merge']);
    assert.deepEqual(replayOwner([pinned, overlap]).pages, [pages[0], next]);
    assert.throws(() => replayOwner([...files, { ...cut, first: 4n }]), /two cuts/);
    assert.throws(() => replayOwner([...files, { ...merge, key: 'bad', term: cut.term, after: 1n }]), /post-apply/);
  }
  // Using page 2 of commit 4 in the snapshot through 3 must fail before
  // applying the matching write, even though it would hide the mistake.
  assert.throws(() => replayOwner([{ ...pinned, changes: new Map([[1, pages[0]], [2, next]]) }, write]), /post-apply/);
});

test('client outcomes are independent per facet and idempotent across lost replies', async () => {
  await withBarriers('owner-facets', async b => {
    const row = { id: 7, value: 'seven' };
    const record = (database, outcome, attempt = 1) =>
      b.clientResult(b.step('owner', 'write', '7/' + database, attempt), { database, ...row, outcome });
    record(1, 'confirmed');
    record(2, 'uncertain');
    record(3, 'refused');
    checkRows(b.clientResults, 1, [row]);
    checkRows(b.clientResults, 2, []);
    checkRows(b.clientResults, 2, [row]);
    checkRows(b.clientResults, 3, []);
    assert.throws(() => checkRows(b.clientResults, 1, []), /missing confirmed/);
    assert.throws(() => checkRows(b.clientResults, 3, [row]), /refused/);
    record(2, 'confirmed', 2);
    checkRows(b.clientResults, 2, [row]);
    assert.throws(() => checkRows(b.clientResults, 2, [row, row]), /duplicate/);
    assert.throws(() => checkRows(b.clientResults, 2, [{ ...row, value: 'other' }]), /wrong SQL/);
  });
});

test('check interrupted attempts against the original term, bytes and durable copies', () => {
  const stream = { term: 9n, start: 1n, partners: ['p', 'q', 'r'], required: 2 };
  const record = { database: db, term: 9n, number: 1n, time: 42, size: 512, count: 2,
    changes: snapshot.changes, before: 0n, after: snapshot.after };
  const event = (op, partner) => ({ op, partner, record, live: true });
  const commit = event('commit'), flush = event('flush'), confirmed = event('confirmed');
  const send = id => event('partner-send', id);
  const disk = id => event('partner-flush', id);
  const ack = id => event('partner-ack', id);
  const uploaded = event('uploaded');
  const prefix = [commit, flush, send('p'), send('q'), send('r'), disk('q'), disk('p'), ack('p')];
  const drop = event('partner-drop', 'q');
  const run = (...events) => checkCommits(stream, events);
  const success = [...prefix, ack('q'), confirmed, disk('r'), uploaded, event('owner-notice', 'q'), drop];
  for (let stop = 0; stop <= success.length; stop++) run(...success.slice(0, stop));
  run(...prefix, uploaded, confirmed); // two partner answers lost
  run(...prefix, { ...commit, record: { ...record, changes: new Map(record.changes) } }, ack('q'), confirmed);
  assert.throws(() => run(commit, send('p')), /local flush/);
  assert.throws(() => run(...prefix, ack('r')), /ack before partner flush/);
  assert.throws(() => run(...prefix, ack('p'), confirmed), /below threshold/);
  assert.throws(() => run(...prefix, drop), /before upload/);
  assert.throws(() => run(...prefix, uploaded, { ...confirmed, live: false }), /expiry/);
  for (const change of [{ time: 43 }, { after: 2n }, { changes: new Map() }, { count: 1 }]) {
    assert.throws(() => run(...prefix, { ...commit, record: { ...record, ...change } }), /different logical/);
  }
  const local = events => checkCommits({ ...stream, partners: [], required: 0 }, events);
  local([commit, flush, confirmed]);
  const second = { ...record, number: 2n, before: record.after };
  assert.throws(() => local([commit, { ...commit, record: second }, { ...flush, record: second },
    { ...confirmed, record: second }]), /contiguous flush/);
});

test('the last term check follows durable replacement and precedes delete dispatch', () => {
  const merge = { ...log, key: 'merge', kind: 'merged-log', retained: true, validator: 'etag-1' };
  const proof = { key: log.key, replacement: merge.key, term: log.term, validator: merge.validator,
    verified: 2, latest: { term: log.term, sequence: 3 }, dispatch: 4, live: true };
  const check = (change, replacement = merge) => checkDelete([snapshot, log, replacement], { ...proof, ...change });
  check({});
  assert.throws(() => check({ latest: { term: log.term, sequence: 1 } }), /stale/);
  assert.throws(() => check({ live: false }), /stale/);
  assert.throws(() => check({ key: 'unknown' }), /unknown/);
  assert.throws(() => check({ term: log.term - 1n }), /newer/);
  assert.throws(() => check({ latest: { term: log.term + 1n, sequence: 3 } }), /lost term/);
  assert.throws(() => check({ replacement: 'missing' }), /missing durable/);
  assert.throws(() => check({}, { ...merge, validator: 'etag-2' }), /changed/);
  assert.throws(() => check({}, { ...merge, retained: false }), /young/);
  assert.throws(() => check({}, { ...merge, first: 3n }), /incomplete/);
});
