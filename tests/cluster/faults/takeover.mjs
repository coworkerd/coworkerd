import assert from 'node:assert/strict';

// Read the term and start records independently of the successor's walk.
// The caller supplies one shard, in increasing term order, up to the candidate.
function lastOpen(history) {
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

function dueNow(hints, candidate) {
  return new Set(hints.filter(h => h.term === candidate && h.commit === 0 && h.due === 0)
    .map(h => h.object));
}

// Check the bucket at the OPEN boundary. An upload by an unrelated partner
// can make all data visible even though the successor still lacks answers.
export function checkOpening({ history, candidate, asked, answers, retired = [], confirmed, bucket, hints }) {
  const old = lastOpen(history);
  const votes = new Set(retired);
  if (old.released || !old.partners.length) {
    assert.equal(asked, undefined, 'unexpected partner round');
    assert.equal(answers.length, 0, 'unexpected partner answer');
  } else {
    assert.equal(asked, old.number, 'wrong finish term');
  }
  const due = dueNow(hints, candidate);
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

// The required roots come from the original append receipts and the one
// covering owner notice. A truncated reply must not shrink the expectation.
export function checkPages(pages, required, candidate, hints) {
  assert.ok(pages.length > 1, 'expected a multi-page answer');
  const roots = new Set();
  for (const [index, page] of pages.entries()) {
    assert.equal(page.cursor, index ? pages[index - 1].next : '', 'skipped finish page');
    assert.equal(page.next === '', index === pages.length - 1, 'incomplete finish answer');
    for (const db of page.databases) if (db.number === 0) roots.add(db.object);
  }
  for (const object of required) assert.ok(roots.has(object), 'omitted root ' + object);
  const due = dueNow(hints, candidate);
  for (const object of roots) assert.ok(due.has(object), 'OPEN before hint for ' + object);
}

// Compare both observations with the bucket and the independently completed
// finish calls. An error and a status entry can agree and both be stale.
export function checkWaiting({ old, candidate, completed, status, response, writes }) {
  const holders = old.partners.length ? old.partners : [old.owner];
  const missing = holders.filter(node => !completed.has(node)).sort();
  assert.ok(!covers(old, completed), 'already enough answers');
  for (const view of [status, response.body]) {
    assert.equal(view.namespaceId, old.namespaceId);
    assert.equal(view.shard, old.shard);
    assert.equal(view.candidateTerm, String(candidate.number));
    assert.equal(view.lastOpenTerm, String(old.number));
    assert.equal(view.requiredAnswers, old.partners.length - old.confirmations + 1);
    assert.equal(view.receivedAnswers, holders.length - missing.length);
    assert.deepEqual([...view.missingPartners].sort(), missing);
  }
  assert.equal(response.status, 503);
  assert.equal(response.body.code, 'DO_SHARD_WAITING');
  assert.equal(response.body.dispatched, false);
  assert.equal(candidate.start, undefined, 'opened on timeout');
  assert.deepEqual(writes, [], 'write while waiting');
}

export function checkRetirement(warning, record, decision) {
  assert.ok(warning.includes(decision.nodeId), 'warning for another node');
  assert.match(warning, /lose confirmed writes/i);
  assert.equal(record.nodeId, decision.nodeId);
  assert.equal(record.reason, decision.reason);
  assert.equal(record.requestedBy, decision.requestedBy);
  assert.match(record.unixMs, /^[1-9][0-9]*$/);
}
