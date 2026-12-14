import assert from 'node:assert/strict';
import { replay } from './restart-replay.mjs';

// Select actual observations, never controller actions such as arming or
// releasing a hold. Use the whole restart interval, including early opens.
function observations(events, position) {
  return events.filter(e => e.step.position === position && ['observe', 'reach', 'client'].includes(e.action));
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
  const { node } = old.step;
  const { instance, boot, term, partners } = old.detail;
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
    caseName: open.step.case };
}

// A header, index or trailer GET can verify a position without fetching
// the image. Check the union of actual response bytes over each compressed
// page, even if one response crosses several pages or ranges overlap.
function checkReads(files, reads, through) {
  for (const { detail } of reads) {
    assert.ok(files.some(file => file.key === detail.key), 'unexpected file');
    assert.ok(Number.isSafeInteger(detail.begin) && Number.isSafeInteger(detail.end) &&
      detail.begin >= 0 && detail.end > detail.begin, 'invalid response range');
  }
  for (const file of files) {
    const ranges = reads.map(e => e.detail).filter(r => r.key === file.key).sort((a, b) => a.begin - b.begin);
    for (const [begin, end] of file.blocks) {
      let cursor = begin;
      for (const range of ranges) {
        if (range.begin >= end || range.end <= begin) continue;
        assert.ok(file.last > through, 'downloaded cached page');
        if (range.begin <= cursor) cursor = Math.max(cursor, range.end);
      }
      if (file.last > through) assert.ok(cursor >= end, 'missing page bytes');
    }
  }
}

export function checkCold(events, database) {
  assert.deepEqual(observations(events, database).map(e => e.step.operation), [], 'cold database touched');
}

// The fixture captures the position and recovered local bytes separately
// from the bucket and the node's first served view. All pages are small.
export function checkOpen(events, owner, { database, trigger, files, position, local, result }) {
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
  ordered(first, cut, serve, commit);
  // A completed store create may still have its reply held. The service
  // boundary follows delivery to the returning process.
  const create = events.filter(e => e.step.case === owner.caseName && e.step.position === database &&
    e.step.operation === 'cut-create' && e.step.node === owner.node && e.step.attempt === first.step.attempt);
  if (create.some(e => e.action === 'hold')) {
    const reply = create.find(e => e.action === 'release');
    assert.ok(reply, 'cut reply still held');
    ordered(reply, cut);
  }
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

  const history = replay(files);
  const verified = history.positions.some(p => p.term === position?.term &&
    p.through === position?.through && p.checksum === position?.checksum);
  const reuse = owner.kind === 'process' && verified && local &&
    Buffer.concat(replay(files.filter(file => file.last <= position.through)).pages).equals(local);
  const reads = rows.filter(e => e.step.operation === 'read');
  for (const read of reads) ordered(first, read, serve);
  checkReads(files, reads, reuse ? position.through : 0n);
  const source = files.length === 0 ? 'empty' : reuse ? 'local' : 'bucket';
  assert.equal(serve.detail.source, source, 'wrong image source');
  assert.equal(cut.detail.start, history.next, 'cut boundary');
  assert.deepEqual(serve.detail.pages, history.pages, 'first served pages');
  assert.equal(commit.detail.number, history.next, 'next commit');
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
  const scans = rows.filter(e => e.step.operation === 'listing');
  assert.equal(scans.length, 2, 'gap needs a fresh listing');
  ordered(first, ...scans, client);
  for (const [index, scan] of scans.entries()) {
    assert.equal(scan.detail.scan, index + 1, 'repeated listing result');
    assert.deepEqual(scan.detail.ranges, [[1n, 1n], [3n, 3n]]);
  }
  assert.ok(!rows.some(e => ['serve', 'commit'].includes(e.step.operation)), 'served broken chain');
  assert.equal(client.action, 'client');
  assert.ok(error);
  assert.deepEqual(client.detail, { error });
}
