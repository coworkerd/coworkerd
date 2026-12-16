import assert from 'node:assert/strict';
import test from 'node:test';
import { checkOpening, checkWaiting, checkRetirement } from './takeover.mjs';

const old = { namespaceId: 'a'.repeat(64), shard: 7, number: 1, owner: 'lost',
  partners: ['a', 'b'], confirmations: 1, start: 'open' };
const candidate = { number: 2, owner: 'a', partners: ['other'], confirmations: 1 };
const view = { namespaceId: old.namespaceId, shard: 7, candidateTerm: '2', lastOpenTerm: '1',
  requiredAnswers: 2, receivedAnswers: 1, missingPartners: ['b'] };
const response = { status: 503, body: { ...view, code: 'DO_SHARD_WAITING', dispatched: false } };
const waiting = { old, candidate, completed: new Set(['a']), status: view, response, writes: [] };
const opening = { history: [old], candidate, asked: 1, answers: [{ node: 'a', databases: [] }],
  bucket: new Set(['prior']), confirmed: ['prior'], hints: [] };

test('reject stale waiting evidence, writes during a wait and opening on timeout', () => {
  checkWaiting(waiting);
  for (const change of [{ missingPartners: ['other'] }, { lastOpenTerm: '2' }, { candidateTerm: '3' },
    { receivedAnswers: 0 }, { requiredAnswers: 1 }, { shard: 8 }]) {
    const stale = { ...view, ...change };
    assert.throws(() => checkWaiting({ ...waiting, status: stale }), assert.AssertionError);
    assert.throws(() => checkWaiting({ ...waiting, response: { ...response, body: { ...response.body, ...change } } }),
      assert.AssertionError);
  }
  for (const change of [{ status: 500 }, { body: { ...response.body, code: 'UNAVAILABLE' } },
    { body: { ...response.body, dispatched: true } }]) {
    assert.throws(() => checkWaiting({ ...waiting, response: { ...response, ...change } }), assert.AssertionError);
  }
  assert.throws(() => checkWaiting({ ...waiting, writes: ['refused'] }), /write while waiting/);
  assert.throws(() => checkWaiting({ ...waiting, candidate: { ...candidate, start: 'open' } }), /opened on timeout/);
  assert.throws(() => checkOpening(opening), /uncovered/);
  assert.throws(() => checkOpening({ ...opening, answers: [...opening.answers, ...opening.answers] }), /uncovered/);
  assert.throws(() => checkOpening({ ...opening, retired: ['a', 'other'] }), /uncovered/);

  const resumed = { ...opening, answers: [...opening.answers, { node: 'b', databases: [] }],
    confirmed: ['prior', 'only-b'], bucket: new Set(['prior', 'only-b']) };
  checkOpening(resumed);
  assert.throws(() => checkOpening({ ...resumed, bucket: opening.bucket }), /missing confirmed write/);
});

test('opening and both waiting views count only live finish answers', () => {
  const partners = ['a', 'b', 'c'];
  const subset = mask => partners.filter((_, i) => mask & (1 << i));
  const successor = { ...candidate, owner: 'other-node' };
  for (const confirmations of [1, 2, 3]) {
    const term = { ...old, partners, confirmations };
    for (let loss = 0; loss < 8; ++loss) {
      const retired = subset(loss);
      const requiredAnswers = Math.min(4 - confirmations, 3 - retired.length);
      for (let replies = 0; replies < 8; ++replies) {
        const completed = new Set(subset(replies));
        const receivedAnswers = subset(replies & ~loss).length;
        const attempt = { ...opening, candidate: successor, history: [term], retired,
          answers: [...completed].map(node => ({ node, databases: [] })) };
        if (receivedAnswers >= requiredAnswers) {
          checkOpening(attempt);
        } else {
          assert.throws(() => checkOpening(attempt), /uncovered/);
        }
        // Hold OPEN even after quorum. Both views must still deny writes.
        const status = { ...view, requiredAnswers, receivedAnswers, missingPartners: subset(~(loss | replies)) };
        const held = { ...waiting, old: term, candidate: successor, completed, retired, status,
          response: { ...response, body: { ...response.body, ...status } } };
        checkWaiting(held);
        if (loss === 7 && replies === 0) {
          assert.throws(() => checkWaiting({ ...held, status: { ...status, requiredAnswers: 1 } }),
            assert.AssertionError);
          assert.throws(() => checkWaiting({ ...held, response: { ...held.response,
            body: { ...held.response.body, receivedAnswers: 1 } } }), assert.AssertionError);
        }
      }
    }
  }
});

test('a recorded permanent loss is distinct from a missing reply', () => {
  const decision = { format: 7, nodeId: 'node-b', reason: 'lost disk', requestedBy: 'operator' };
  const record = { ...decision, unixMs: '12345' };
  const warning = 'Declaring node "node-b" permanently lost can lose confirmed writes held only on that node.';
  for (const unixMs of ['0', '18446744073709551615']) {
    checkRetirement('WARNING: ' + warning, { ...record, unixMs }, decision);
  }
  for (const unixMs of ['01', '18446744073709551616', '-1', 0]) {
    assert.throws(() => checkRetirement(warning, { ...record, unixMs }, decision), assert.AssertionError);
  }
  assert.throws(() => checkRetirement(warning, undefined, decision), /inconclusive/);
  for (const wrong of [warning.replace('"node-b"', '"node-b-backup"'), warning.replace('can', 'cannot')]) {
    assert.throws(() => checkRetirement(wrong, record, decision), /lose confirmed writes/);
  }
  assert.throws(() => checkRetirement('Retire node-b?', record, decision), /lose confirmed writes/);
  for (const change of [{ nodeId: 'node-a' }, { reason: '' }, { requestedBy: '' }, { format: 8 }]) {
    assert.throws(() => checkRetirement(warning, { ...record, ...change }, decision), assert.AssertionError);
  }
  // The owner is gone. W was confirmed on B alone. A holds S and a
  // second copy of T. The previously published prefix must also survive.
  const copies = new Map([['W', ['node-b']], ['S', ['a']], ['T', ['a', 'node-b']]]);
  const lost = { ...opening, history: [{ ...old, partners: ['a', 'node-b'] }],
    copies, laterFlushes: [], published: new Set(['prior']),
    confirmed: ['prior', 'W', 'S', 'T'], bucket: new Set(['prior', 'S', 'T']) };
  assert.throws(() => checkOpening(lost), /uncovered/);
  const retired = [checkRetirement(warning, record, decision)];
  checkOpening({ ...lost, retired });
  for (const write of ['prior', 'S', 'T']) {
    const bucket = new Set(lost.bucket);
    bucket.delete(write);
    assert.throws(() => checkOpening({ ...lost, retired, bucket }), /missing confirmed write/);
  }
  assert.throws(() => checkOpening({ ...lost, retired, copies: new Map() }), /missing confirmed write W/);
  const returned = { ...lost, answers: [...lost.answers, { node: 'node-b', databases: [] }] };
  assert.throws(() => checkOpening(returned), /missing confirmed write W/);

  // B alone confirmed W. In one history A's pending append reached disk
  // before the owner and B disappeared. In the other, a background PUT
  // completed first. Neither observation depends on the final bucket.
  for (const evidence of [
    { laterFlushes: [{ node: 'a', write: 'W' }] },
    { published: new Set(['prior', 'W']) },
  ]) {
    const required = { ...lost, retired, ...evidence };
    checkOpening({ ...required, bucket: new Set([...lost.bucket, 'W']) });
    assert.throws(() => checkOpening(required), /missing confirmed write W/);
  }
  // A flush of some other write cannot bring back B's only copy of W.
  checkOpening({ ...lost, retired, laterFlushes: [{ node: 'a', write: 'T' }] });
  for (const missing of [{ laterFlushes: undefined }, { published: undefined }]) {
    assert.throws(() => checkOpening({ ...lost, retired, ...missing }), /missing confirmed write W/);
  }
});

test('a delayed release does not invalidate an earlier partner round', () => {
  const late = { ...opening, history: [{ ...old, released: true }], releasedAtCheck: false,
    answers: [...opening.answers, { node: 'b', databases: [] }] };
  checkOpening(late);
  assert.throws(() => checkOpening({ ...late, releasedAtCheck: true }), /unexpected partner round/);
  // A answered. B hasn't. A release seen by Y before OPEN suffices,
  // even though Y had already asked both partners.
  const partial = { ...late, answers: opening.answers, releaseSeenByOpen: true };
  checkOpening(partial);
  checkOpening({ ...partial, answers: [] });
  assert.throws(() => checkOpening({ ...partial, asked: undefined }), /wrong finish term/);
  assert.throws(() => checkOpening({ ...partial, releaseSeenByOpen: false }), /uncovered/);
  assert.throws(() => checkOpening({ ...opening, history: late.history }), /uncovered/);
  assert.throws(() => checkOpening({ ...partial, history: [old] }), /release disappeared/);
  assert.throws(() => checkOpening({ ...partial, bucket: new Set() }), /missing confirmed write/);
});

test('require the sole holder and reject partner calls on a released term', () => {
  const sole = { ...old, partners: [], confirmations: 0 };
  const status = { ...view, requiredAnswers: 1, receivedAnswers: 0, missingPartners: ['lost'] };
  checkWaiting({ ...waiting, old: sole, completed: new Set(), status,
    response: { ...response, body: { ...response.body, ...status } } });
  const alone = { ...opening, history: [sole], asked: undefined, answers: [] };
  assert.throws(() => checkOpening(alone), /uncovered/);
  const retired = [sole.owner];
  checkOpening({ ...alone, retired });
  const returningHolder = { node: sole.owner, uploadedTerm: sole.number };
  // Term 2 exists in either order. Only its winning record tells us
  // whether the original holder can proceed on its own upload.
  const own = { ...alone, returningHolder, candidate: { ...candidate, owner: sole.owner } };
  checkOpening(own);
  assert.throws(() => checkOpening({ ...own, retired }), /retired holder/);
  assert.throws(() => checkOpening({ ...own, candidate: { ...own.candidate, number: 3 } }), /intervening term/);
  const other = { ...alone, returningHolder, candidate, releasedAtCheck: false };
  assert.throws(() => checkOpening(other), /uncovered/);
  const released = { ...other, history: [{ ...sole, released: true }] };
  assert.throws(() => checkOpening(released), /uncovered/);
  checkOpening({ ...released, releaseSeenByOpen: true });
  for (const change of [{ node: 'other' }, { uploadedTerm: 2 }]) {
    assert.throws(() => checkOpening({ ...own, returningHolder: { ...returningHolder, ...change } }),
      assert.AssertionError);
  }
  for (const term of [sole, old]) {
    const released = { ...alone, history: [{ ...term, released: true }], releasedAtCheck: true };
    checkOpening(released);
    assert.throws(() => checkOpening({ ...released, bucket: new Set() }), /missing confirmed write/);
    assert.throws(() => checkOpening({ ...released, asked: 1 }), /unexpected partner round/);
  }
});
