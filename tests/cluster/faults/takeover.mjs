import assert from 'node:assert/strict';

// Enumerate possible minimum confirmation sets. This checks the intersection
// property without using the successor's answer-count arithmetic.
export function covers(old, answers, retired = new Set()) {
  if (!old.partners.length) return answers.has(old.owner) || retired.has(old.owner);
  // An uncovered set matters if at least one confirming partner survives.
  // A retired member of that set cannot cover a surviving member's copy.
  function misses(from, needed, hasSurvivor) {
    if (needed === 0) return hasSurvivor;
    for (let i = from; i <= old.partners.length - needed; ++i) {
      const node = old.partners[i];
      const live = !retired.has(node);
      if (live && answers.has(node)) continue;
      if (misses(i + 1, needed - 1, hasSurvivor || live)) return true;
    }
    return false;
  }
  return !misses(0, old.confirmations, false);
}

function dueNow(hints, candidate) {
  return new Set(hints.filter(h => h.term === candidate && h.commit === 0 && h.due === 0)
    .map(h => h.object));
}

// Check the bucket at the conditional term create. An upload by an unrelated partner
// can make all data visible even though the successor still lacks answers.
export function checkOpening({ history, candidate, asked, answers, retired = [], confirmed, bucket, hints,
  copies = new Map(), laterFlushes, published, returningHolder }) {
  const old = history.at(-1);
  assert.equal(candidate.number, old.number + 1, 'intervening term');
  const kind = old.end?.kind;
  assert.ok(['taken', 'continued', 'released'].includes(kind), 'missing or invalid predecessor end');
  const lost = new Set(retired);
  const votes = new Set();
  if (kind !== 'taken') assert.equal(old.end.nodeId, old.owner, 'wrong end writer');
  if (returningHolder) {
    assert.equal(kind, 'continued');
    assert.equal(old.partners.length, 0);
    assert.equal(returningHolder.node, old.owner);
    assert.ok(!lost.has(old.owner), 'retired holder returned');
    assert.equal(returningHolder.uploadedTerm, old.number);
  }
  if (kind !== 'taken' || !old.partners.length) {
    assert.equal(asked, undefined, 'unexpected partner round');
    assert.equal(answers.length, 0, 'unexpected partner answer');
  } else {
    assert.equal(asked, old.number, 'wrong finish term');
  }
  const due = dueNow(hints, candidate.number);
  for (const { node, databases } of answers) {
    assert.ok(old.partners.includes(node), 'outsider answered');
    votes.add(node);
    for (const db of databases) {
      if (db.number === 0) assert.ok(due.has(db.object), 'missing takeover hint for ' + db.object);
    }
  }
  if (kind === 'taken') assert.ok(covers(old, votes, lost), 'uncovered confirmation set');
  // Keep the confirming disks separate from subsequent durable receipts.
  // A completed upload is evidence even if the final bucket omits the file.
  const holders = old.partners.length ? old.partners : [old.owner];
  for (const write of confirmed) {
    const nodes = copies.get(write);
    if (kind === 'taken' && published && !published.has(write) && laterFlushes &&
        !laterFlushes.some(copy => copy.write === write && !retired.includes(copy.node)) &&
        nodes && new Set(nodes).size >= (old.confirmations || 1) &&
        nodes.every(node => holders.includes(node) && retired.includes(node))) continue;
    assert.ok(bucket.has(write), 'missing confirmed write ' + write);
  }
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
export function checkWaiting({ old, candidate, completed, retired = [], status, response, writes }) {
  const lost = new Set(retired);
  const holders = old.partners.length ? old.partners.filter(node => !lost.has(node)) : [old.owner];
  const missing = holders.filter(node => !completed.has(node)).sort();
  // Quorum permits OPEN. Until OPEN wins, even zero of zero is a wait.
  for (const view of [status, response.body]) {
    assert.equal(view.namespaceId, old.namespaceId);
    assert.equal(view.shard, old.shard);
    assert.equal(view.candidateTerm, String(candidate.number));
    assert.equal(view.lastOpenTerm, String(old.number));
    assert.equal(view.requiredAnswers, Math.min(old.partners.length - old.confirmations + 1, holders.length));
    assert.equal(view.receivedAnswers, holders.length - missing.length);
    assert.deepEqual([...view.missingPartners].sort(), missing);
  }
  assert.equal(response.status, 503);
  assert.equal(response.body.code, 'DO_SHARD_WAITING');
  assert.equal(response.body.dispatched, false);
  assert.ok(!candidate.created, 'opened on timeout');
  assert.deepEqual(writes, [], 'write while waiting');
}

export function checkRetirement(warning, record, decision) {
  const risk = `Declaring node "${decision.nodeId}" permanently lost can lose confirmed writes held only on that node.`;
  assert.ok(warning.split('\n').some(line => line === risk || line === 'WARNING: ' + risk),
    'expected a warning that this node can lose confirmed writes');
  assert.ok(record, 'inconclusive retirement lookup');
  assert.equal(record.format, decision.format, 'wrong retirement format');
  assert.equal(record.nodeId, decision.nodeId);
  assert.equal(record.reason, decision.reason);
  assert.equal(record.requestedBy, decision.requestedBy);
  assert.match(record.unixMs, /^(0|[1-9][0-9]{0,19})$/);
  assert.ok(BigInt(record.unixMs) <= 0xffffffffffffffffn, 'retirement time outside uint64');
  return record.nodeId;
}

// Follow the request cursor, including through empty pages. Only a
// terminal response allows another walk to start with a fresh token set.
function checkListing(pages, prefix, files) {
  let expected = '';
  const tokens = new Set();
  const listed = new Set();
  let previous;
  for (const { key, cursor, next, offset, count, names } of pages) {
    assert.equal(key, prefix, 'wrong listing prefix');
    assert.equal(cursor, expected, 'wrong directory cursor');
    if (cursor === '') {
      tokens.clear();
      listed.clear();
      previous = undefined;
    }
    assert.equal(typeof next, 'string', 'missing directory continuation');
    if (next !== '') {
      assert.ok(!tokens.has(next), 'repeated continuation token');
      tokens.add(next);
    }
    expected = next;
    assert.equal(offset, listed.size, 'missing directory page');
    assert.ok(Array.isArray(names) && count === names.length, 'missing directory entries');
    for (const name of names) {
      assert.ok(typeof name === 'string' && name.startsWith(prefix), 'wrong directory name');
      const bytes = Buffer.from(name);
      if (previous) assert.ok(Buffer.compare(previous, bytes) < 0, 'invalid directory order');
      listed.add(name);
      previous = bytes;
    }
  }
  assert.ok(pages.length && expected === '', 'incomplete directory walk');
  for (const key of files.keys()) assert.ok(listed.has(key), 'unlisted recovery file ' + key);
}

// A cold root with a small, fixed history and no concurrent compaction.
// The independent probe supplies the selected LTX keys and their HEADs.
// Use only this attempt's actual pipe receipts. A later attempt can see
// the same cut, validator and file names in a different process.
export function checkBucketRecovery(events, open, { prefix, cut, through, files }) {
  const rows = events.filter(({ action, step, detail }) => action === 'reach' &&
    step.attempt === open.attempt && (step.position === open.position || detail?.parent === open.position));
  const one = operation => {
    const found = rows.filter(e => e.step.operation === operation);
    assert.equal(found.length, 1, 'expected one ' + operation);
    assert.equal(found[0].step.position, open.position, 'wrong open position');
    return found[0];
  };
  const first = one('first-open');
  const answer = one('cut-answer');
  const serve = one('serve');
  assert.ok(first.sequence < answer.sequence && answer.sequence < serve.sequence, 'cut outside open');
  assert.equal(answer.detail.key, cut.key, 'wrong cut key');
  // This first access replays only the predecessor's files. Its last
  // commit must lie strictly below the new term's first position.
  assert.equal(cut.start, through + 1n, 'wrong cut boundary for recovered history');
  assert.equal(answer.detail.start, cut.start, 'wrong cut boundary');
  assert.equal(serve.detail.through, through, 'wrong recovery position');

  const ranges = new Map();
  const pages = [];
  for (const { step, detail, sequence } of rows) {
    assert.equal(step.case, open.case, 'wrong case');
    assert.equal(step.node, open.node, 'wrong node');
    assert.equal(detail.instance, open.instance, 'wrong instance');
    assert.equal(detail.term, open.term, 'wrong term');
    if (step.operation !== 'listing' && step.operation !== 'read') continue;
    assert.equal(detail.parent, open.position, 'wrong database');
    assert.equal(detail.openAttempt, open.attempt, 'wrong open attempt');
    if (step.operation === 'listing') {
      assert.ok(first.sequence < sequence && sequence < answer.sequence, 'listing outside selection');
      pages.push(detail);
      continue;
    }
    assert.ok(answer.sequence < sequence && sequence < serve.sequence, 'read outside replay');
    const { key, etag, begin, end } = detail;
    const file = files.get(key);
    assert.ok(file, 'unexpected recovery file');
    assert.ok(etag && etag === file.etag, 'changed recovery file');
    // Use the request header from the bucket observer, never infer it
    // from the response validator or the selected directory entry.
    assert.equal(detail.ifMatch, file.etag, 'missing or wrong If-Match');
    assert.ok(Number.isSafeInteger(begin) && Number.isSafeInteger(end) &&
      0 <= begin && begin < end && end <= file.size, 'invalid recovery range');
    if (!ranges.has(key)) ranges.set(key, []);
    ranges.get(key).push({ begin, end });
  }
  checkListing(pages, prefix, files);
  assert.ok(files.size > 0, 'expected a nonempty history');
  for (const [key, file] of files) {
    let covered = 0;
    for (const { begin, end } of (ranges.get(key) ?? []).sort((a, b) => a.begin - b.begin)) {
      assert.ok(begin <= covered, 'gap in recovery reads');
      covered = Math.max(covered, end);
    }
    assert.ok(covered > 0 && covered === file.size, 'incomplete recovery file');
  }
}
