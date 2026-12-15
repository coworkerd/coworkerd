import assert from 'node:assert/strict';
import { checksum, replay, selectedFiles } from './restart-replay.mjs';

// Constructed traces use attempt one, safe integer offsets and cursors,
// and fixed object versions. They impose no limits on serving code.
// Select actual observations, never controller actions such as arming or
// releasing a hold. Use the whole restart interval, including early opens.
function observations(events, position) {
  // OX gives each LIST page and range its own position. The parent
  // binds even a metadata probe to the database and first-open attempt.
  return events.filter(e => ['observe', 'reach', 'client'].includes(e.action) &&
    (e.step.position === position || (['listing', 'read'].includes(e.step.operation) && e.detail.parent === position)));
}

function one(events, operation) {
  const found = events.filter(e => e.step.operation === operation);
  assert.equal(found.length, 1, 'expected one ' + operation);
  return found[0];
}

function ordered(...events) {
  for (let i = 1; i < events.length; ++i) {
    assert.ok(events[i - 1].sequence < events[i].sequence,
      events[i - 1].step.operation + ' must precede ' + events[i].step.operation);
  }
}

// One planned stop, one returning owner and one observed partner publication
// of a withheld commit. Term records persist, so require adjacent numbers.
export function checkRestart(events, shard, kind) {
  const rows = observations(events, shard);
  const old = one(rows, 'owner');
  const mark = one(rows, 'restarting');
  const exit = one(rows, 'exit');
  const start = one(rows, 'start');
  const upload = one(rows, 'partner-upload');
  const open = one(rows, 'term-open');
  ordered(old, mark, exit, start, open);
  ordered(exit, upload, open);
  assert.ok(rows.every(e => e.step.attempt === 1 && e.action !== 'client'), 'wrong restart attempt');
  assert.ok(rows.every(e => e.step.case === old.step.case), 'mixed restart case');
  const { node } = old.step;
  const { instance, boot, directoryId, term, partners } = old.detail;
  // Read the fixture identity from the data volume on both starts.
  // A different volume can occupy the same path after restart.
  assert.ok(directoryId && start.detail.directoryId === directoryId, 'changed or missing data directory');
  assert.equal(mark.detail.reason, 'RESTART', 'expected protected stop');
  assert.ok(instance && boot && term > 0n);
  assert.equal(mark.detail.instance, instance);
  assert.equal(exit.detail.instance, instance);
  assert.ok(mark.detail.at <= exit.detail.at && exit.detail.at <= start.detail.at &&
    start.detail.at < mark.detail.backBy, 'outside restart mark');
  for (const event of [mark, exit, start, open]) assert.equal(event.step.node, node, 'different owner');
  assert.ok(start.detail.instance && start.detail.instance !== instance, 'old process');
  assert.ok(start.detail.boot && ['process', 'host'].includes(kind));
  assert.equal(start.detail.boot === boot, kind === 'process', 'wrong boot');
  assert.ok(!rows.some(e => e.step.operation === 'released'), 'release on restart');
  assert.ok(partners.includes(upload.step.node) && upload.step.node !== node, 'not a partner');
  assert.equal(upload.detail.term, term, 'wrong upload term');
  assert.ok(old.detail.pending && upload.detail.key === old.detail.pending, 'unrelated upload');
  assert.equal(open.detail.instance, start.detail.instance);
  assert.equal(open.detail.term, term + 1n, 'intervening or stale term');
  return { node, instance: start.detail.instance, term: open.detail.term, kind, sequence: open.sequence,
    caseName: open.step.case, exit };
}

// A header, index or trailer GET can verify a position without fetching
// the image. Check the union of actual response bytes over each compressed
// page, even if one response crosses several pages or ranges overlap.
// Also run this on a trace stopped at persistence, before service exists.
export function checkPersistedReads(events, database, files, through) {
  const rows = observations(events, database);
  const first = one(rows, 'first-open');
  const saved = rows.find(e => e.step.operation === 'position-saved');
  assert.ok(saved, 'missing position save');
  const reads = rows.filter(e => e.step.operation === 'read');
  for (const read of reads) {
    const { detail } = read;
    assert.equal(detail.parent, database, 'wrong read parent');
    assert.equal(detail.openAttempt, first.step.attempt, 'wrong read attempt');
    ordered(first, read, saved);
    const file = files.find(file => file.key === detail.key);
    assert.ok(file, 'unexpected file');
    assert.ok(file.etag && detail.etag === file.etag, 'wrong file version');
    assert.ok(Number.isSafeInteger(detail.begin) && Number.isSafeInteger(detail.end) &&
      detail.begin >= 0 && detail.end > detail.begin && detail.end <= file.bytes, 'invalid response range');
  }
  for (const file of files) {
    const ranges = reads.map(e => e.detail).filter(r => r.key === file.key).sort((a, b) => a.begin - b.begin);
    // A committed truncation with no changed pages still has a header,
    // terminator, index and trailer. Cover all bytes of that small file.
    const metadataOnly = !file.blocks.length && file.last > through;
    const required = metadataOnly ? [[0, file.bytes]] : file.blocks;
    for (const [begin, end] of required) {
      let cursor = begin;
      for (const range of ranges) {
        if (range.begin >= end || range.end <= begin) continue;
        assert.ok(file.last > through, 'downloaded cached page');
        if (range.begin <= cursor) cursor = Math.max(cursor, range.end);
      }
      if (file.last > through) assert.ok(cursor >= end, metadataOnly ? 'missing file bytes' : 'missing page bytes');
    }
  }
}

export function checkCold(events, database) {
  assert.deepEqual(observations(events, database).map(e => e.step.operation), [], 'cold database touched');
}

// Compare the retained endpoint with the independently listed and
// replayed file. null means the proof was absent on disk. Omitting the
// capture must not silently turn a required reuse into a passing rebuild.
function eligibleForRepair(file, endpoint) {
  assert.notEqual(endpoint, undefined, 'uncaptured endpoint');
  assert.ok(file.etag && file.bytes > 0, 'missing listed identity');
  return endpoint && endpoint.key === file.key && endpoint.etag === file.etag &&
    endpoint.bytes === file.bytes && endpoint.checksum === file.after;
}

// A stale record is still observable. Absence or a zero position can
// instead yield no record from the local slot.
function checkPosition(rows, first, cursor, position) {
  const observed = rows.some(e => e.step.operation === 'position-read');
  if (!position) assert.ok(!observed, 'read of absent position');
  if (!observed && !position?.through) return;
  const read = one(rows, 'position-read');
  ordered(first, read, cursor);
  assert.equal(read.detail.openId, cursor.detail.openId, 'position open');
  assert.ok(Number.isSafeInteger(position.frames) && position.frames >= 0, 'missing recorded cursor');
  const { recordedTerm, through, checksum, pageSize, frames } = read.detail;
  assert.deepEqual({ term: recordedTerm, through, checksum, pageSize, frames },
    position, 'recorded position');
  return read;
}

// Only after an eligible attempt returns a pin can the opener inspect
// its geometry and recovered image.
function reopenSucceeded(rows, read, cursor) {
  const verification = one(rows, 'reopen-verified');
  ordered(read, verification, cursor);
  assert.equal(verification.detail.openId, cursor.detail.openId, 'verification open');
  assert.equal(typeof verification.detail.ok, 'boolean', 'verification outcome');
  return verification.detail.ok;
}

// Replay just the held, newly published transaction over the verified
// pre-write pages. The last WAL frame carries the resulting database size.
function writeChecksum(base, bytes, stride) {
  const pages = base.slice();
  const count = bytes.readUInt32BE(bytes.length - stride + 4);
  assert.ok(count > 0 && count <= pages.length + bytes.length / stride, 'invalid commit size');
  for (let i = 0; i < bytes.length; i += stride) {
    if (i + stride < bytes.length) assert.equal(bytes.readUInt32BE(i + 4), 0, 'multiple commits');
    const number = bytes.readUInt32BE(i);
    assert.ok(number > 0, 'invalid page number');
    if (number <= count) pages[number - 1] = bytes.subarray(i + 24, i + stride);
  }
  pages.length = count;
  for (const page of pages) assert.ok(page, 'missing commit page');
  return checksum(pages);
}

// The matching fixture keeps a nonempty WAL generation across one write.
// Read the disposable files before the write and at the publication hook.
// The owner receives CommitFrames without the file header. Neither the
// file length nor the delivered count selects the last published frame.
function checkDelivery(rows, wal, position, cursor, serve, commit, client) {
  const publication = one(rows, 'wal-published');
  const confirmed = one(rows, 'confirmed');
  assert.ok(wal, 'missing WAL captures');
  const { prepared, file, receiver } = wal;
  const { openId, frames, walGeneration } = cursor.detail;
  const { endFrame } = publication.detail;
  ordered(serve, publication, commit);
  assert.equal(publication.detail.openId, openId, 'publication open');
  assert.equal(publication.detail.request, commit.detail.request, 'publication request');
  assert.ok(walGeneration && [publication, commit, confirmed].every(e =>
    e.detail.walGeneration === walGeneration), 'WAL generation');
  const write = commit.detail;
  assert.equal(write.openId, openId, 'commit open');
  assert.equal(write.pageSize, position.pageSize, 'commit page size');
  const stride = 24 + write.pageSize;
  assert.ok(prepared.length === 32 + frames * stride, 'prepared frame count');
  assert.deepEqual(file.subarray(0, prepared.length), prepared, 'changed WAL prefix');
  const end = 32 + endFrame * stride;
  assert.ok(Number.isSafeInteger(endFrame) && endFrame > frames && end <= file.length, 'published frame');
  const published = file.subarray(prepared.length, end);
  const received = receiver.takeFrames(commit.step);
  try {
    assert.ok(received.equals(published), 'delivered frames');
  } finally {
    received.fill(0);
  }
  assert.equal(write.postChecksum, writeChecksum(serve.detail.pages, published, stride), 'commit result');

  // A position save or an acknowledgment from the previous open cannot
  // release this write's result.
  ordered(commit, confirmed, client);
  assert.equal(confirmed.detail.outcome, 'CONFIRMED', 'write not confirmed');
  assert.equal(confirmed.detail.openId, openId, 'confirmation open');
  assert.ok(write.request != null && confirmed.detail.request === write.request, 'confirmation request');
  assert.equal(confirmed.detail.number, write.number, 'confirmed commit');
}

// Only for the quiescent fixture with one definitely refused attempt
// after the confirmed seed. A lost reply can instead have committed.
// Pin the seed pages before the attempt, independently of both listings.
function checkRefusal(events, owner, database, refusal, history, published) {
  const setup = observations(events, refusal.position);
  const seed = one(setup, 'seed');
  const attempt = one(setup, 'attempt');
  ordered(seed, attempt, owner.exit);
  for (const row of [seed, attempt]) {
    assert.equal(row.action, 'client', 'setup receipt');
    assert.equal(row.step.case, owner.caseName, 'setup case');
    assert.equal(row.step.node, owner.node, 'setup node');
    assert.equal(row.detail.database, database, 'setup database');
  }
  assert.equal(seed.detail.outcome, 'CONFIRMED', 'unconfirmed seed');
  assert.equal(attempt.detail.outcome, 'REFUSED', 'no definite refusal');
  assert.equal(history.next, seed.detail.through + 1n, 'confirmed position changed');
  assert.deepEqual(history.pages, refusal.pages, 'changed confirmed pages');
  // The post-cut listing still precedes the first new write. A cut
  // hiding an upload from replay cannot make that upload legitimate.
  assert.ok(published.files.every(file => file.last <= seed.detail.through), 'refused write uploaded');
}

// Pair the opener's page receipts with the fixture store's request and
// response cursors. A zero count says nothing about continuation.
function checkListings(rows, first, until, expected) {
  const pages = rows.filter(e => e.step.operation === 'listing' && e.sequence < until.sequence);
  ordered(first, ...pages, until);
  const scans = [];
  const tokens = new Set();
  let offset = 0, cursor = '', scan = [];
  for (const page of pages) {
    const detail = page.detail;
    assert.ok(detail.parent === first.step.position && detail.openAttempt === first.step.attempt, 'listing open');
    assert.equal(detail.scan, scans.length + 1, 'repeated listing result');
    assert.equal(detail.ok, true, 'failed listing');
    assert.equal(detail.cursor, cursor, 'listing cursor');
    assert.equal(detail.offset, offset, 'listing offset');
    assert.ok(Number.isSafeInteger(detail.count) && detail.count >= 0, 'listing count');
    assert.equal(typeof detail.next, 'string', 'listing continuation');
    if (detail.next) {
      assert.ok(!tokens.has(detail.next), 'repeated listing token');
      tokens.add(detail.next);
    }
    offset += detail.count;
    cursor = detail.next;
    scan.push(detail);
    if (!cursor) {
      scans.push({ count: offset, pages: scan });
      tokens.clear();
      offset = 0;
      scan = [];
    }
  }
  assert.equal(cursor, '', 'unfinished listing');
  assert.equal(scans.length, expected, 'missing fresh listing');
  return scans;
}

// The serving grant labels the event. The durable record names the file
// proving the replayed tip. A save for the first write is already too late.
function checkSavedPosition(rows, cut, serve, tip) {
  const saved = one(rows.filter(e => e.sequence < serve.sequence), 'position-saved');
  ordered(cut, saved);
  for (const e of rows) {
    if (['position-read', 'reopen-verified'].includes(e.step.operation)) ordered(e, saved);
  }
  assert.equal(saved.detail.openId, serve.detail.openId, 'save open');
  const { recordedTerm, through, checksum } = saved.detail;
  assert.deepEqual({ term: recordedTerm, through, checksum },
    tip ?? { term: 0n, through: 0n, checksum: 0n }, 'saved position');
  return saved;
}

// The fixture captures the position and recovered local bytes separately
// from the bucket and the node's first served view. All pages are small.
export function checkOpen(events, owner, {
  database, trigger, files: listed, published, position, endpoint, local, result, wal, refusal,
}) {
  const rows = observations(events, database);
  const first = one(rows, 'first-open');
  const cut = one(rows, 'cut-answer');
  const serve = one(rows, 'serve');
  const commit = one(rows, 'commit');
  const client = one(rows, 'result');
  assert.equal(client.action, 'client');
  assert.deepEqual(client.detail, result, 'client result');
  assert.ok(rows.every(e => e.step.case === owner.caseName), 'wrong restart case');
  assert.equal(first.detail.trigger, trigger);
  assert.equal(client.step.attempt, first.step.attempt, 'unrelated client attempt');
  assert.ok(first.sequence > owner.sequence, 'opened before term');
  ordered(serve, commit);
  // The name is binding at dispatch, before the held completion.
  const sent = one(rows, 'cut-before');
  const create = events.filter(e => e.step.case === owner.caseName && e.step.position === database &&
    e.step.operation === 'cut-after' && e.step.node === owner.node && e.step.attempt === first.step.attempt);
  const held = one(create.filter(e => e.action === 'hold'), 'cut-after');
  const written = one(create.filter(e => e.action === 'reach'), 'cut-after');
  const reply = one(create.filter(e => e.action === 'release'), 'cut-after');
  ordered(held, written, reply, cut);
  ordered(first, sent, written);
  assert.ok(published.key);
  assert.equal(published.term, owner.term, 'published term');
  assert.equal(sent.detail.key, published.key, 'cut dispatch key');
  assert.equal(sent.detail.start, published.start, 'cut dispatch start');
  assert.equal(written.detail.key, published.key, 'cut-create key');
  assert.equal(written.detail.start, published.start, 'cut-create start');
  assert.equal(cut.detail.key, published.key, 'cut-answer key');
  assert.equal(cut.detail.start, published.start, 'cut boundary');
  ordered(serve, client);
  for (const { step, detail, action } of rows) {
    if (action === 'client') {
      assert.equal(step.operation, 'result');
      continue;
    }
    assert.equal(step.node, owner.node, 'wrong node');
    assert.equal(step.attempt, 1, 'wrong attempt');
    assert.equal(detail.instance, owner.instance, 'wrong process');
    assert.equal(detail.term, owner.term, 'wrong term');
  }

  const files = selectedFiles(listed);
  const history = replay(files);
  if (refusal) checkRefusal(events, owner, database, refusal, history, published);
  const positionMatches = history.positions.some(p => p.term === position?.term &&
    p.through === position?.through && p.checksum === position?.checksum);
  const cursor = one(rows, 'shipper-prepared');
  ordered(first, cursor, serve);
  assert.ok(serve.detail.openId != null && cursor.detail.openId === serve.detail.openId, 'prepared open');
  if (owner.kind === 'host') {
    assert.ok(!rows.some(e => ['position-read', 'reopen-verified'].includes(e.step.operation)), 'host cache probe');
  }
  if (position?.through === 0n || !files.length) {
    assert.ok(!rows.some(e => e.step.operation === 'reopen-verified'), 'repair at zero');
  }
  const [scan] = checkListings(rows, first, sent, 1);
  // These controlled directories contain only the independently listed
  // input files, including predecessors later excluded from replay.
  assert.equal(scan.count, listed.length, 'listing count');
  const saved = checkSavedPosition(rows, cut, serve, history.positions.at(-1));
  const read = owner.kind === 'process' && checkPosition(rows, first, cursor, position);
  const file = files.find(f => f.last === position?.through);
  const eligible = read && positionMatches && eligibleForRepair(file, endpoint);
  if (!eligible) assert.ok(!rows.some(e => e.step.operation === 'reopen-verified'), 'ineligible repair');
  const reuse = eligible && reopenSucceeded(rows, read, cursor) &&
    endpoint.pageSize === file.size && endpoint.pageCount === file.count && local &&
    Buffer.concat(replay(files.filter(f => f.last <= position.through)).pages).equals(local);
  checkPersistedReads(events, database, files, reuse ? position.through : 0n);
  const source = files.length === 0 ? 'empty' : reuse ? 'local' : 'bucket';
  assert.equal(cursor.detail.source, source, 'wrong prepared source');
  assert.equal(serve.detail.source, source, 'wrong image source');
  assert.equal(published.start, history.next, 'cut must follow the pre-cut history');
  // The second probe follows the late upload but precedes our first write.
  assert.deepEqual(replay(published.files, published), history, 'history changed across the cut');
  assert.deepEqual(serve.detail.pages, history.pages, 'first served pages');
  assert.equal(serve.detail.through, history.next - 1n, 'reopened position');
  assert.equal(commit.detail.preChecksum, history.positions.at(-1)?.checksum ?? 0n, 'commit predecessor');
  assert.equal(commit.detail.number, history.next, 'next commit');
  // Only the matching, WAL-backed fixture holds this generation. A
  // checkpointed base or a replayed suffix can start with a fresh WAL.
  if (reuse && position.through === history.next - 1n) {
    assert.equal(saved.detail.pageSize, file.size, 'saved geometry');
    assert.equal(saved.detail.frames, position.frames, 'saved geometry');
    assert.equal(cursor.detail.frames, position.frames, 'prepared frame count');
    if (position.frames) checkDelivery(rows, wal, position, cursor, serve, commit, client);
  }
}

export function checkForeign(events, node) {
  const rows = events.filter(e => e.step.node === node && ['observe', 'reach'].includes(e.action));
  const start = one(rows, 'start');
  const refusal = one(rows, 'startup-refused');
  ordered(start, refusal);
  assert.ok(start.detail.cluster && start.detail.directory && start.detail.cluster !== start.detail.directory);
  assert.ok(start.detail.instance);
  assert.equal(refusal.detail.instance, start.detail.instance);
  assert.equal(refusal.detail.reason, 'cluster-mismatch');
  assert.deepEqual(rows.map(e => e.step.operation), ['start', 'startup-refused'], 'work before refusal');
}

export function checkBroken(events, owner, database, error) {
  const rows = observations(events, database);
  const first = one(rows, 'first-open');
  const client = one(rows, 'result');
  assert.ok(first.sequence > owner.sequence);
  assert.ok(rows.every(e => e.step.case === owner.caseName && e.step.node === owner.node && e.step.attempt === 1));
  assert.equal(first.detail.trigger, 'request');
  for (const { detail, action } of rows) {
    if (action === 'client') continue;
    assert.equal(detail.instance, owner.instance);
    assert.equal(detail.term, owner.term);
  }
  for (const scan of checkListings(rows, first, client, 2)) {
    for (const page of scan.pages) assert.equal(page.ranges.length, page.count, 'gap listing count');
    assert.deepEqual(scan.pages.flatMap(page => page.ranges), [[1n, 1n], [3n, 3n]], 'gap ranges');
  }
  assert.ok(!rows.some(e => ['serve', 'commit'].includes(e.step.operation)), 'served broken chain');
  assert.equal(client.action, 'client');
  assert.ok(error);
  assert.deepEqual(client.detail, { error });
}
