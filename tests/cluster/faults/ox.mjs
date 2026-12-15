import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { text } from 'node:stream/consumers';
import { pipeline } from 'node:stream/promises';

// The probe owns the listing, credentials and page boundaries. Only names
// go to the native parser. Keep unknown names and duplicates in place.
export async function oxKeys(binary, names, { signal } = {}) {
  signal?.throwIfAborted();
  const page = Array.from(names);
  for (const name of page) assert.ok(typeof name === 'string' && !name.includes('\0'));
  if (!page.length) return [];
  const child = spawn(binary, [], { signal, stdio: ['pipe', 'pipe', 'inherit'] });
  const [[code], output] = await Promise.all([
    once(child, 'close'), text(child.stdout),
    pipeline(page.map(name => name + '\0'), child.stdin),
  ]);
  assert.equal(code, 0, 'key parser failed');
  const rows = output.split('\n');
  assert.equal(rows.pop(), '', 'truncated key response');
  assert.equal(rows.length, page.length, 'wrong key response count');
  return page.map((key, i) => ({ key, parsed: JSON.parse(rows[i]) }));
}

function label(value) {
  assert.ok(typeof value === 'string' && value.length);
  return value;
}

function u32(value) {
  assert.ok(Number.isInteger(value) && value >= 0 && value <= 0xffffffff);
  return value;
}

function u64(value) {
  assert.ok(typeof value === 'bigint' || Number.isSafeInteger(value) ||
    (typeof value === 'string' && /^(0|[1-9][0-9]*)$/.test(value)));
  assert.ok(BigInt(value) >= 0n && BigInt(value) <= 0xffffffffffffffffn);
  return String(value);
}

function tags(partnerId, part) {
  return [partnerId == null ? '' : label(partnerId), part == null ? '' : label(part)];
}

// Bind a logical request or reserved background operation before dispatch.
// Retries keep the position and get a new F0B attempt. Distinguish parallel
// sends, pages or ranges within one attempt with a separate part tag.
export function oxPosition({ requestId, database, partnerId, part }) {
  const { namespaceId, objectId, number } = database;
  return JSON.stringify([label(requestId), label(namespaceId), label(objectId), u32(number), ...tags(partnerId, part)]);
}

export function oxShardPosition({ namespaceId, shard, generation, term, commit, partnerId, part }) {
  return JSON.stringify([label(namespaceId), u32(shard), u32(generation), u64(term), u64(commit ?? 0),
    ...tags(partnerId, part)]);
}

// Restarts replace a connection, never a case. A reissued operation
// must advance its attempt even if the old receipt was never answered.
const deliveries = new WeakMap();

// One receiver per test process connection. The transport must close the
// old receiver on disconnect. Only the operation awaiting this receipt
// pauses. There is no case-wide queue or lookup of the newest attempt.
export function oxReceiver(barriers, node) {
  label(node);
  let closed = false;
  const receipts = new Set();
  if (!deliveries.has(barriers)) deliveries.set(barriers, new Set());
  const steps = deliveries.get(barriers);
  function close() {
    closed = true;
    receipts.clear();
  }
  barriers.onCleanup(close);
  return {
    close,
    async receive({ step, receiptId, detail }) {
      if (closed || barriers.signal.aborted) return null;
      const exact = barriers.step(node, step.operation, step.position, step.attempt);
      assert.deepEqual(step, exact, 'foreign observation');
      const id = label(receiptId);
      const key = JSON.stringify(exact);
      assert.ok(!receipts.has(id) && !steps.has(key), 'repeated observation');
      receipts.add(id);
      steps.add(key);
      await barriers.reach(exact, detail);
      if (closed || barriers.signal.aborted) return null;
      return { step: exact, receiptId: id };
    },
  };
}

// One controlled open and first write. The test transport sends the actual
// CommitFrames separately from the scalar observation. The case owns the
// independent WAL files and the comparison, even when an observation fails.
export function oxRestart(barriers, { node, position, attempt, instance, term, openId, sameBoot }) {
  const id = value => BigInt(u64(value));
  const scope = { instance: label(instance), term: id(term), openId: id(openId) };
  const stepFor = op => barriers.step(node, op, position, attempt);
  let verified, generation, request, commit, received;
  const seen = new Set();
  function clear() {
    received?.fill(0);
    received = undefined;
  }
  barriers.onCleanup(clear);
  return {
    observe(step, event, frames) {
      barriers.signal.throwIfAborted();
      const op = step.operation;
      assert.deepEqual(step, stepFor(op), 'foreign restart observation');
      const detail = { instance: label(event.instance), term: id(event.term), openId: id(event.openId) };
      assert.deepEqual(detail, scope, 'wrong open');
      if (op !== 'position-saved' && op !== 'checkpoint-request' && op !== 'backfill-complete') {
        assert.ok(!seen.has(op), 'duplicate restart observation');
      }
      if (op !== 'commit') assert.ok(frames === undefined, 'unexpected payload');
      switch (op) {
        case 'position-read':
        case 'position-saved':
          // The old recorded term may differ from the observing term.
          detail.recordedTerm = id(event.recordedTerm);
          detail.through = id(event.through);
          detail.checksum = id(event.checksum);
          detail.frames = u32(event.frames);
          detail.pageSize = u32(event.pageSize);
          break;
        case 'reopen-verified':
          assert.ok(seen.has('position-read') && generation === undefined, 'late or unbound verification');
          assert.equal(typeof event.ok, 'boolean');
          verified = detail.ok = event.ok;
          break;
        case 'shipper-prepared':
          detail.source = label(event.source);
          assert.ok(['local', 'bucket', 'empty'].includes(detail.source));
          if (detail.source === 'local') assert.ok(sameBoot === true && verified, 'unverified reuse');
          detail.frames = u32(event.frames);
          generation = detail.walGeneration = label(event.walGeneration);
          break;
        case 'checkpoint-request':
        case 'backfill-complete':
          detail.frames = u32(event.frames);
          detail.walGeneration = label(event.walGeneration);
          break;
        case 'wal-published':
        case 'commit':
        case 'confirmed':
          detail.walGeneration = label(event.walGeneration);
          assert.equal(detail.walGeneration, generation, 'wrong or unprepared WAL');
          detail.request = id(event.request);
          if (request !== undefined) assert.equal(detail.request, request, 'wrong write');
          if (op === 'wal-published') {
            detail.endFrame = u32(event.endFrame);
          } else if (op === 'commit') {
            detail.number = id(event.number);
            detail.preChecksum = id(event.preChecksum);
            detail.postChecksum = id(event.postChecksum);
            detail.pageSize = u32(event.pageSize);
            assert.ok(frames instanceof Uint8Array && frames.length, 'missing CommitFrames');
            received = Buffer.from(frames);
            commit = detail.number;
          } else {
            detail.number = id(event.number);
            assert.equal(detail.number, commit, 'wrong confirmation');
            detail.outcome = label(event.outcome);
          }
          request = detail.request;
          break;
        default:
          throw new Error('unknown restart observation');
      }
      seen.add(op);
      barriers.observe(step, detail);
    },
    takeFrames(step) {
      assert.deepEqual(step, stepFor('commit'), 'wrong delivery');
      assert.ok(received, 'no pending delivery');
      const bytes = received;
      received = undefined;
      return bytes;
    },
  };
}

// This owns the initial setup on a new, isolated loopback bucket. Keep
// storage credentials on stdin. The caller holds setup exclusion, supplies
// an independent listing after the process exits and disposes of the bucket.
export async function oxFirstTerm(binary, keys, {
  port, bucket, accessKey, secretKey, list, signal, race, imageDirectory, write, writerSockets,
}) {
  const stop = race?.barriers.signal ?? signal;
  stop?.throwIfAborted();
  assert.ok(Number.isInteger(port) && port > 0 && port <= 65535);
  assert.ok(/^ox-[a-z0-9-]+$/.test(bucket));
  assert.ok(typeof list === 'function');
  for (const field of [accessKey, secretKey]) {
    assert.ok(typeof field === 'string' && field.length && !/[\r\n\0]/.test(field));
  }
  const term = { namespaceId: 'a'.repeat(64), shard: 3, term: '1' };
  const position = oxShardPosition({ ...term, generation: 1 });
  const operations = ['term-create-before', 'term-create-after'];
  if (race?.adopted) operations.push('namespace-pinned');
  operations.push('namespace-relinquished');
  const channel = race && oxReceiver(race.barriers, race.node);
  // The writer exchanges two guarded commits in a private directory.
  // Waiting here holds only the corresponding test process.
  const fenced = writerSockets?.fenceBeforeDelivery === true;
  if (writerSockets) {
    assert.ok(imageDirectory && !race && !write);
    if (fenced) {
      assert.ok(!writerSockets.switchPartners && !writerSockets.confirmed && typeof writerSockets.replayed === 'function');
    } else {
      assert.equal(typeof writerSockets.confirmed, 'function');
    }
    const { admission, frames } = writerSockets;
    assert.ok([admission, frames].every(fd => Number.isInteger(fd) && fd >= 3) && admission !== frames);
  } else {
    assert.ok(!imageDirectory || (!race && typeof write === 'function'));
  }
  let replayed = false;
  const phases = ['offer', 'grant', 'live', 'confirmed'];
  let turn = 0;
  let proposal;
  const rotate = writerSockets?.switchPartners === true;
  const cold = writerSockets?.coldSibling === true;
  if (cold) assert.ok(!fenced && !rotate, 'cold sizing needs the original live owner');
  const contest = writerSockets?.contest;
  if (contest !== undefined) assert.ok(rotate && ['term', 'void'].includes(contest));
  const switchMode = contest === 'term' ? 'data-port-contest' : contest === 'void' ? 'data-port-void' : 'data-port-switch';
  const mode = rotate ? switchMode : fenced ? 'data-port-fenced' : cold ? 'data-port-cold' :
    writerSockets ? 'data-port-writer' : imageDirectory ? 'data-port-open' :
    race ? 'data-port-race' : 'data-port-bucket';
  const stdio = ['pipe', 'pipe', 'inherit'];
  if (writerSockets) stdio.push(writerSockets.admission, writerSockets.frames);
  const child = spawn(imageDirectory ? resolve(binary) : binary, [mode], {
    cwd: imageDirectory,
    signal: stop, env: { PATH: process.env.PATH }, stdio,
  });
  const closed = once(child, 'close');
  const close = () => channel?.close();
  closed.then(close, close);
  child.stdin.on('error', close);
  const lines = createInterface({ input: child.stdout, crlfDelay: Infinity });
  try {
    child.stdin.write([port, bucket, accessKey, secretKey].join('\n') + '\n');
    let sequence = 0;
    let clusterId;
    for await (const line of lines) {
      if (line.startsWith('ox-replayed ')) {
        assert.ok(writerSockets && !replayed);
        const [, checksum] = /^ox-replayed (\d+)$/.exec(line);
        if (fenced) await writerSockets.replayed(BigInt(checksum));
        else await writerSockets.confirmed(BigInt(checksum));
        replayed = true;
        continue;
      }
      if (line.startsWith('ox-write ')) {
        assert.ok(imageDirectory && !writerSockets && turn < 8);
        const [, receipt, checksum] = /^ox-write (\d+\/\d+\/\d+\/[a-z]+) (\d+)$/.exec(line);
        const [number, walOpen, walSequence, phase] = receipt.split('/');
        assert.equal(number, String(1 + Math.floor(turn / 4)));
        assert.equal(phase, phases[turn % 4]);
        const id = [walOpen, walSequence];
        if (phase === 'offer') {
          assert.deepEqual(id, ['0', '0']);
        } else if (phase === 'grant') {
          assert.ok(BigInt(walSequence) > 0n);
          if (proposal) {
            assert.equal(proposal[0], walOpen);
            assert.ok(BigInt(walSequence) > BigInt(proposal[1]));
          }
          proposal = id;
        } else {
          assert.deepEqual(id, proposal);
        }
        if (phase !== 'confirmed') assert.equal(checksum, '0');
        await write({ number, phase, walOpen, walSequence, checksum });
        ++turn;
        child.stdin.write(receipt + '\n');
        continue;
      }
      if (!line.startsWith('ox-term ')) continue;
      const { operation, receiptId, detail } = JSON.parse(line.slice(8));
      assert.ok(race && operation === operations.shift(), 'unexpected term event');
      assert.equal(receiptId, String(++sequence), 'out-of-order term receipt');
      assert.equal(oxShardPosition(detail), position, 'foreign term');
      assert.equal(detail.nonce, 'b'.repeat(32), 'foreign proposal');
      assert.match(detail.clusterId, /^[0-9a-f]{32}$/);
      clusterId ??= detail.clusterId;
      assert.equal(detail.clusterId, clusterId, 'changed bucket identity');
      const step = race.barriers.step(race.node, operation, position, race.attempt);
      const reply = await channel.receive({ step, receiptId, detail });
      assert.ok(reply && !child.stdin.destroyed, 'closed term channel');
      child.stdin.write(reply.receiptId + '\n');
    }
    const [code] = await closed;
    assert.equal(code, 0, 'first term process failed');
    if (writerSockets) assert.ok(replayed);
    else if (imageDirectory) assert.equal(turn, 8);
    assert.ok(!race || operations.length === 0, 'missing term event');
  } finally {
    close();
    lines.close();
    child.stdin.destroy();
    if (child.exitCode === null && child.signalCode === null) child.kill();
    await closed.catch(() => {});
  }

  const rows = await oxKeys(keys, await list(), { signal: stop });
  const records = rows.filter(row => row.key.startsWith('do/') || row.key.startsWith('alarm-wake/'));
  // Deletion races may deliberately land an old file in this namespace.
  // Return it to the case for its own coverage and cleanup assertions.
  const files = ['cut', 'snapshot', 'small-log', 'merged-log'];
  const authority = records.filter(({ parsed }) =>
    !(race && parsed?.namespaceId === term.namespaceId && files.includes(parsed.kind)));
  const expected = [{ kind: 'term', ...term }];
  if (!race || race.adopted) {
    expected.push({ kind: 'start', ...term },
      { kind: 'locator', ...term, nodeId: 'owner', memberEpoch: '1', presence: 'b'.repeat(32) });
  }
  if (rotate) {
    const next = { ...term, term: '2' };
    expected.push({ kind: 'term', ...next }, { kind: 'start', ...next },
      { kind: 'locator', ...next, nodeId: 'owner', memberEpoch: '1', presence: 'd'.repeat(32) });
    if (contest) expected.push({ kind: 'term', ...term, term: '3' });
    if (contest === 'void') expected.push({ kind: 'start', ...term, term: '3' });
  }
  if (imageDirectory) {
    const database = {
      namespaceId: term.namespaceId, objectId: '0000000000000003' + 'f'.repeat(48),
      number: 0, generation: 1, term: term.term, first: '1',
    };
    if (rotate) {
      expected.push({ kind: 'cut', ...database, objectId: '0000000000000003' + 'e'.repeat(48),
        last: '1', previousCut: null });
    }
    if (cold) {
      expected.push({ kind: 'facet', namespaceId: database.namespaceId, objectId: database.objectId, number: 1 },
        { kind: 'cut', ...database, number: 1, last: '1', previousCut: null },
        { kind: 'small-log', ...database, number: 1, last: '2' });
    }
    expected.push({ kind: 'cut', ...database, last: '1', previousCut: null },
      { kind: 'small-log', ...database, last: '2' });
  }
  assert.equal(authority.length, expected.length, 'unexpected data keys after first term attempt');
  for (const entry of expected) {
    assert.deepEqual(authority.find(row =>
      row.parsed?.kind === entry.kind && row.parsed.term === entry.term &&
      row.parsed.objectId === entry.objectId && row.parsed.number === entry.number)?.parsed, entry);
  }
  return records;
}
