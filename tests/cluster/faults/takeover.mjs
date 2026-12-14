import assert from 'node:assert/strict';

// Read the term and start records independently of the successor's walk.
// The caller supplies one shard, in increasing term order, up to the candidate.
export function lastOpen(history) {
  for (let i = history.length - 1; i >= 0; --i) {
    if (history[i].start === 'open') return history[i];
    assert.equal(history[i].start, 'void', 'undecided predecessor');
  }
  assert.fail('expected a previously opened term');
}

// Enumerate possible minimum confirmation sets. This checks the intersection
// property without using the successor's answer-count arithmetic.
export function covers(old, answers) {
  if (old.released) return true;
  if (!old.partners.length) return answers.has(old.owner);
  function misses(from, needed) {
    if (needed === 0) return true;
    for (let i = from; i <= old.partners.length - needed; ++i) {
      if (!answers.has(old.partners[i]) && misses(i + 1, needed - 1)) return true;
    }
    return false;
  }
  return !misses(0, old.confirmations);
}

// Check the bucket at the OPEN boundary. An upload by an unrelated partner
// can make all data visible even though the successor still lacks answers.
export function checkOpening({ history, candidate, asked, answers, retired = [], confirmed, bucket, hints }) {
  const old = lastOpen(history);
  const votes = new Set(retired);
  if (old.released || !old.partners.length) {
    assert.equal(asked, undefined, 'unexpected partner round');
  } else {
    assert.equal(asked, old.number, 'wrong finish term');
  }
  const due = new Set(hints.filter(h => h.term === candidate && h.commit === 0 && h.due === 0)
    .map(h => h.object));
  for (const { node, databases } of answers) {
    assert.ok(old.partners.includes(node), 'outsider answered');
    votes.add(node);
    for (const db of databases) {
      if (db.number === 0) assert.ok(due.has(db.object), 'missing takeover hint for ' + db.object);
    }
  }
  assert.ok(covers(old, votes), 'uncovered confirmation set');
  for (const write of confirmed) assert.ok(bucket.has(write), 'missing confirmed write ' + write);
}
