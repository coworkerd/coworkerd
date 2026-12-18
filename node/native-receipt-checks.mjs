// Checks over the native session trace of node/threaded-durable-launch.test.mjs.
// Each row is one `[native-shared-test]` line, in the order the node wrote it:
// an attempt's phase (submitted, then prepared or a refusal such as fenced)
// with its generation, owner, session and sequence.
import assert from 'node:assert/strict';

const sameSession = (a, b) => a.generation === b.generation && a.owner === b.owner && a.session === b.session;

// Sequences are assigned in wire submission order, and a sequence need only
// exceed the previous one. Compare an attempt with the submission before it on
// its session; prepared replies can arrive in any order and are not used.
export function precedingSubmission(opens, attempt) {
  const submitted = opens.filter(open => open.phase === 'submitted' && sameSession(open, attempt));
  const index = submitted.findIndex(open => open.invocationId === attempt.invocationId && open.sequence === attempt.sequence);
  assert.ok(index >= 0, `no submission recorded for ${JSON.stringify(attempt)}`);
  const previous = submitted[index - 1];
  if (previous) {
    assert.ok(attempt.sequence > previous.sequence,
      `sequence ${attempt.sequence} does not follow ${previous.sequence} on session ${attempt.session}`);
  }
  return previous;
}

// Calls served beside a held upload reach the node in either order and may
// travel on different sessions. The guarantee is the owner and generation that
// prepare them.
export function servedBeside(prepared, {owner, generation}, detail = '') {
  const others = prepared.filter(open => open.owner !== owner || open.generation !== generation);
  assert.ok(others.length === 0,
    `a call beside the held upload was prepared by another owner or generation: ${JSON.stringify(others)}${detail}`);
}

// A call refused as fenced on the session that carries a held upload, then
// prepared after reselection. The refusal follows the upload on that session,
// the retry runs on another owner's session, and the upload's own attempt is
// neither refused nor submitted again.
export function fencedBesideUpload(opens, {upload, invocationId}) {
  const attempts = opens.filter(open => open.invocationId === invocationId);
  assert.deepEqual(attempts.map(open => open.phase), ['submitted', 'fenced', 'submitted', 'prepared']);
  const [, fenced, , accepted] = attempts;
  assert.deepEqual(attempts[0], {...fenced, phase: 'submitted'});
  assert.deepEqual(attempts[2], {...accepted, phase: 'submitted'});
  assert.ok(sameSession(fenced, upload), `the refusal was not on the upload's session: ${JSON.stringify({fenced, upload})}`);
  assert.ok(fenced.sequence > upload.sequence, 'the refusal was submitted after the upload');
  precedingSubmission(opens, fenced);
  assert.equal(accepted.generation, fenced.generation);
  assert.notEqual(accepted.owner, fenced.owner);
  assert.notEqual(accepted.session, fenced.session);
  precedingSubmission(opens, accepted);
  const uploads = opens.filter(open => open.invocationId === upload.invocationId);
  assert.ok(uploads.length === 2 && uploads[0].phase === 'submitted' && uploads[1].phase === 'prepared',
    `the held upload kept its only attempt: ${JSON.stringify(uploads)}`);
  return {fenced, accepted};
}
