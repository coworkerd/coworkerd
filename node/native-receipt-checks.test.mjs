import assert from 'node:assert/strict';
import test from 'node:test';
import { fencedBesideUpload, precedingSubmission, servedBeside } from './native-receipt-checks.mjs';

const open = (phase, invocationId, session, sequence, owner = 1) => ({
  phase, kind: 'application', role: 'ordinary', invocationId, generation: 1, owner, session, sequence,
  budgetTicket: 0, transferredBudget: false,
});

// Two calls on owner 1's session 2. Then the held upload and a small call are
// submitted in the given order, and their replies arrive in the given order.
// Finally a call is refused as fenced and prepared on owner 2's session.
function trace({uploadFirst = true, repliesReversed = false, fenced = [2, 5], retry = [3, 1]} = {}) {
  const rows = [];
  for (const [id, sequence] of [['first', 1], ['second', 2]]) {
    rows.push(open('submitted', id, 2, sequence), open('prepared', id, 2, sequence));
  }
  const submitted = uploadFirst ? ['upload', 'small'] : ['small', 'upload'];
  const sequence = id => 3 + submitted.indexOf(id);
  for (const id of submitted) rows.push(open('submitted', id, 2, sequence(id)));
  for (const id of repliesReversed ? submitted.toReversed() : submitted) rows.push(open('prepared', id, 2, sequence(id)));
  rows.push(open('submitted', 'refused', ...fenced), open('fenced', 'refused', ...fenced));
  rows.push(open('submitted', 'refused', ...retry, 2), open('prepared', 'refused', ...retry, 2));
  const prepared = id => rows.find(row => row.invocationId === id && row.phase === 'prepared');
  return {rows, upload: prepared('upload'), small: prepared('small')};
}

test('either arrival order and either reply order, then a fenced retry', () => {
  for (const uploadFirst of [true, false]) {
    for (const repliesReversed of [false, true]) {
      const {rows, upload, small} = trace({uploadFirst, repliesReversed});
      servedBeside([upload, small], {owner: 1, generation: 1});
      const {fenced, accepted} = fencedBesideUpload(rows, {upload, invocationId: 'refused'});
      assert.deepEqual([fenced.session, fenced.sequence, accepted.owner, accepted.session], [2, 5, 2, 3]);
      assert.equal(precedingSubmission(rows, fenced).invocationId, uploadFirst ? 'small' : 'upload');
      assert.equal(precedingSubmission(rows, accepted), undefined);
    }
  }
  // The calls beside the upload may travel on another session of the same owner.
  servedBeside([open('prepared', 'small', 2, 4), open('prepared', 'upload', 3, 1)], {owner: 1, generation: 1});
});

test('a refusal on a session that never carried the upload is rejected', () => {
  const {rows, upload} = trace({fenced: [3, 1], retry: [4, 1]});
  assert.throws(() => fencedBesideUpload(rows, {upload, invocationId: 'refused'}), /not on the upload's session/);
});

test('a refusal that does not exceed the preceding submission is rejected', () => {
  // The last reply on the session is sequence 3, but sequence 4 was submitted last.
  const {rows, upload} = trace({repliesReversed: true, fenced: [2, 4]});
  assert.throws(() => fencedBesideUpload(rows, {upload, invocationId: 'refused'}), /does not follow 4 on session 2/);
});

test('an upload submitted again after the fence is rejected', () => {
  const {rows, upload} = trace();
  rows.push(open('submitted', 'upload', 3, 2, 2), open('prepared', 'upload', 3, 2, 2));
  assert.throws(() => fencedBesideUpload(rows, {upload, invocationId: 'refused'}), /kept its only attempt/);
});

test('a call beside the upload prepared by another owner is rejected', () => {
  const {upload, small} = trace();
  assert.throws(() => servedBeside([upload, {...small, owner: 2}], {owner: 1, generation: 1}),
    /another owner or generation/);
});
