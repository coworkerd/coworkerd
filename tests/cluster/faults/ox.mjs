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

export function oxShardPosition({ namespaceId, shard, term, commit, partnerId, part }) {
  const number = u64(term);
  assert.ok(BigInt(number) > 0n && BigInt(number) <= 0xffffffffn);
  return JSON.stringify([label(namespaceId), u32(shard), number, u64(commit ?? 0),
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

function checkBucketInputs(port, bucket, accessKey, secretKey, list) {
  assert.ok(Number.isInteger(port) && port > 0 && port <= 65535);
  assert.ok(/^ox-[a-z0-9-]+$/.test(bucket));
  assert.ok(typeof list === 'function');
  for (const field of [accessKey, secretKey]) {
    assert.ok(typeof field === 'string' && field.length && !/[\r\n\0]/.test(field));
  }
}

// Each role has a separate directory and reopens it across processes.
// Use a fresh session key per run and keep both services on loopback.
async function remoteTakeover(binary, cwd, settings, signal) {
  const { randomBytes } = await import('node:crypto');
  const { writeFile } = await import('node:fs/promises');
  const config = { keys: [{ id: 'test', secret: randomBytes(32).toString('hex') }] };
  await writeFile(resolve(cwd, 'peer.json'), JSON.stringify(config), { mode: 0o600, flag: 'wx' });

  const children = [];
  const limit = AbortSignal.timeout(60000);
  const stop = signal ? AbortSignal.any([signal, limit]) : limit;
  function launch(mode, input) {
    const child = spawn(resolve(binary), [mode], {
      cwd, signal: stop, env: { PATH: process.env.PATH }, stdio: ['pipe', 'pipe', 'inherit'],
    });
    const lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
    const close = new Promise(resolve => child.once('close', resolve));
    const failure = new Promise((_, reject) => {
      child.once('error', reject);
      child.stdin.once('error', reject);
    });
    // Capture early failure even while the other process is sending.
    failure.catch(() => {});
    children.push({ child, close });
    child.stdin.write(input);
    return {
      async line() {
        for (;;) {
          const next = await Promise.race([lines.next(), failure]);
          assert.ok(!next.done, mode + ' closed before its receipt');
          if (!next.value.startsWith('[peer-auth] ') && !next.value.startsWith('[do-log] ')) return next.value;
        }
      },
      send: value => child.stdin.write(value + '\n'),
      async done() {
        child.stdin.end();
        assert.equal(await Promise.race([close, failure]), 0, mode + ' failed');
      },
    };
  }

  try {
    const candidate = launch('data-port-remote', settings);
    const cluster = await candidate.line();
    assert.match(cluster, /^[0-9a-f]{32}$/);
    for (const attempt of ['seed', 'registration', 'disconnect', 'admission', 'lost', 'retry']) {
      const holder = launch('data-port-holder', settings + cluster + '\n' + attempt + '\n');
      const port = await holder.line();
      assert.match(port, /^[0-9]{1,5}$/);
      assert.ok(Number(port) > 0 && Number(port) <= 65535);
      if (attempt === 'seed') {
        // Exit the prior owner after losing both ACKs. Only its directory
        // carries the timestamps into the replacement sender.
        for (const phase of ['first-send', 'resend']) {
          const prior = launch('data-port-holder', settings + cluster + '\n' + phase + '\n' + port + '\n');
          await prior.done();
        }
        await holder.done();
        continue;
      }
      candidate.send(port);
      if (attempt !== 'retry') assert.equal(await candidate.line(), 'retry');
      else await candidate.done();
      await holder.done();
    }
  } finally {
    for (const { child } of children) {
      if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    }
    await Promise.all(children.map(({ close }) => close));
  }
}

// Each input is a real one-page SQLite commit with a distinct view.
export async function oxTakeover(binary, keys, {
  port, bucket, accessKey, secretKey, list, signal, remote = false, autonomous = false, onFinishPage, onWaiting,
}) {
  assert(!(remote && autonomous), 'choose one holder scenario');
  const observe = onFinishPage || onWaiting;
  assert.ok(!observe || (!remote && !autonomous), 'finish observation requires the local fixture');
  signal?.throwIfAborted();
  checkBucketInputs(port, bucket, accessKey, secretKey, list);
  const { DatabaseSync } = await import('node:sqlite');
  const { mkdtemp, readFile, rm, writeFile } = await import('node:fs/promises');
  const { tmpdir } = await import('node:os');
  const cases = [['b', 42], ['d', 49]];
  const cwd = await mkdtemp(resolve(tmpdir(), 'ox-takeover-'));
  try {
    for (const [id, value] of cases) {
      const path = resolve(cwd, id + '.source');
      const db = new DatabaseSync(path);
      try {
        db.exec('PRAGMA page_size=4096; PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;');
        db.exec('CREATE VIEW proof AS SELECT ' + value + ' AS value');
        const frames = (await readFile(path + '-wal')).subarray(32);
        assert.equal(frames.length, 4120);
        assert.equal(frames.readUInt32BE(0), 1);
        assert.equal(frames.readUInt32BE(4), 1);
        await writeFile(resolve(cwd, id + '.frames'), frames);
        if (remote && id === 'b') {
          db.exec('PRAGMA user_version=30');
          const wal = await readFile(path + '-wal');
          assert.equal(wal.length, 32 + 2 * 4120);
          assert.equal(wal.readUInt32BE(32 + 24 + 60), 0);
          assert.equal(wal.readUInt32BE(32 + 4120 + 24 + 60), 30);
          await writeFile(resolve(cwd, 'clock.wal'), wal);
        }
      } finally {
        db.close();
      }
    }

    const settings = [port, bucket, accessKey, secretKey, ''].join('\n');
    if (remote) {
      await remoteTakeover(binary, cwd, settings, signal);
      for (const [at, version] of [[20, 0], [30, 30]]) {
        const db = new DatabaseSync(resolve(cwd, 'at-' + at + '.sqlite'), { readOnly: true });
        try {
          assert.equal(db.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
          assert.equal(db.prepare('PRAGMA user_version').get().user_version, version);
          assert.equal(db.prepare('SELECT value FROM proof').get().value, 42);
        } finally {
          db.close();
        }
      }
    } else {
      const child = spawn(resolve(binary), [autonomous ? 'data-port-recover' : 'data-port-finish'], {
        cwd, signal, env: { PATH: process.env.PATH }, stdio: ['pipe', observe ? 'pipe' : 'ignore', 'inherit'],
      });
      const [[code], , output] = await Promise.all([
        once(child, 'close'),
        pipeline([settings], child.stdin),
        observe ? text(child.stdout) : '',
      ]);
      assert.equal(code, 0, 'partner takeover failed');
      for (const line of output.split('\n')) {
        if (onFinishPage && line.startsWith('ox-finish-page ')) onFinishPage(JSON.parse(line.slice('ox-finish-page '.length)));
        if (onWaiting && line.startsWith('ox-finish-wait ')) onWaiting(JSON.parse(line.slice('ox-finish-wait '.length)));
      }
    }
    for (const [id, value] of cases) {
      const db = new DatabaseSync(resolve(cwd, id + '.sqlite'), { readOnly: true });
      try {
        assert.equal(db.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
        assert.equal(db.prepare('SELECT value FROM proof').get().value, value);
      } finally {
        db.close();
      }
    }
  } finally {
    await rm(cwd, { recursive: true, force: true });
  }

  const rows = await oxKeys(keys, await list(), { signal });
  const namespaceId = 'a'.repeat(64);
  // Only the known setup and membership keys can be outside the data
  // grammar. A second, legacy log anywhere in the bucket fails the check.
  const setup = new Set(['cluster/bucket', 'namespaces/' + namespaceId, 'nodes/owner/durable-usage',
    'members/owner/0000000001', 'members/owner/epochs/0000000001']);
  if (remote) {
    setup.add('nodes/prior/durable-usage');
    setup.add('nodes/peer/durable-usage');
  }
  const records = rows.filter(row => !setup.has(row.key));
  const shard = { namespaceId, shard: 3 };
  const old = { term: '1' };
  const next = { term: '2' };
  const expected = [];
  expected.push({ kind: 'end', ...shard, term: '1' });
  for (const [term, nodeId, nonce] of [['1', 'prior', 'c'], ['2', 'owner', 'd']]) {
    expected.push({ kind: 'term', ...shard, term },
      { kind: 'locator', ...shard, term, nodeId, memberEpoch: '1', presence: nonce.repeat(32) });
  }
  for (const [id] of cases) {
    const objectId = '0000000000000003' + id.repeat(48);
    const db = { namespaceId, objectId, number: 0 };
    expected.push(
      { kind: 'cut', ...db, ...old, first: '1', last: '1', previousCut: null },
      { kind: 'small-log', ...db, ...old, first: '1', last: '1' },
      { kind: 'small-log', ...db, ...old, first: '2', last: '2' },
      { kind: 'cut', ...db, ...next, first: '3', last: '3', previousCut: old },
      { kind: 'hint', ...shard, objectId, ...old, commit: '2', dueUnixMs: '0' },
      { kind: 'hint', ...shard, objectId, ...next, commit: '0', dueUnixMs: '0' });
  }
  if (remote) {
    const { createHash } = await import('node:crypto');
    const namespaceId = 'e'.repeat(64);
    const objectId = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('namedatabase').digest('hex');
    const db = { namespaceId, objectId, number: 0 };
    expected.push(
      { kind: 'cut', ...db, ...old, first: '1', last: '1', previousCut: null },
      { kind: 'small-log', ...db, ...old, first: '1', last: '1' },
      { kind: 'small-log', ...db, ...old, first: '2', last: '2' },
      { kind: 'hint', namespaceId, shard: 0, objectId, ...old, commit: '2', dueUnixMs: '1234' });
  }
  assert.equal(records.length, expected.length, 'unexpected takeover key count');
  for (const entry of expected) {
    assert.deepEqual(records.find(({ parsed }) => parsed?.kind === entry.kind &&
      parsed.term === entry.term && parsed.objectId === entry.objectId && parsed.first === entry.first)?.parsed, entry);
  }
  return records;
}

// This owns the initial setup on a new, isolated loopback bucket. Keep
// storage credentials on stdin. The caller holds setup exclusion, supplies
// an independent listing after the process exits and disposes of the bucket.
export async function oxFirstTerm(binary, keys, {
  port, bucket, accessKey, secretKey, list, signal, race, imageDirectory, write, writerSockets,
}) {
  const stop = race?.barriers.signal ?? signal;
  stop?.throwIfAborted();
  checkBucketInputs(port, bucket, accessKey, secretKey, list);
  const term = { namespaceId: 'a'.repeat(64), shard: 3, term: '1' };
  const position = oxShardPosition(term);
  assert.ok(!race?.beforeDispatch || !race.adopted, 'choose one deletion barrier');
  const operations = race?.beforeDispatch ? ['term-create-before'] : ['term-create-before', 'term-create-after'];
  if (race?.adopted) operations.push('namespace-pinned');
  operations.push('namespace-relinquished');
  const channel = race && oxReceiver(race.barriers, race.node);
  // The writer exchanges two guarded commits in a private directory.
  // Waiting here holds only the corresponding test process.
  const processWriter = writerSockets?.process;
  const fenced = writerSockets?.fenceBeforeDelivery === true;
  if (writerSockets) {
    assert.ok(imageDirectory && !race && !write);
    if (fenced) {
      assert.ok(!writerSockets.switchPartners && !writerSockets.confirmed && typeof writerSockets.replayed === 'function');
    } else {
      assert.equal(typeof writerSockets.confirmed, 'function');
    }
    const { admission, frames } = writerSockets;
    if (processWriter !== undefined) {
      assert.ok(!fenced && !writerSockets.resume && !writerSockets.ownerReturn && !writerSockets.coldSibling &&
        !writerSockets.switchPartners && admission === undefined && frames === undefined);
      assert.ok(Number.isInteger(processWriter.fd) && processWriter.fd >= 3 &&
        Number.isInteger(processWriter.pid) && processWriter.pid > 0 && processWriter.pid <= 0xffffffff);
    } else {
      assert.ok([admission, frames].every(fd => Number.isInteger(fd) && fd >= 3) && admission !== frames);
    }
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
  const returning = writerSockets?.ownerReturn;
  const retained = writerSockets?.retainedOwner === true;
  const resumed = writerSockets?.resume;
  if (resumed !== undefined) {
    assert.ok(resumed && returning === 'reopen' && !retained);
    const sockets = [writerSockets.admission, writerSockets.frames, resumed.admission, resumed.frames, resumed.cursor];
    assert.ok(sockets.every(fd => Number.isInteger(fd) && fd >= 3) && new Set(sockets).size === sockets.length);
  }
  if (retained) assert.ok(returning, 'retained records require owner return');
  if (returning !== undefined) {
    assert.ok(['reopen', 'release'].includes(returning) && !fenced && !rotate && !cold,
      'owner return requires an independent restart');
  }
  const contest = writerSockets?.contest;
  if (contest !== undefined) assert.ok(rotate && ['term', 'end'].includes(contest));
  const switchMode = contest === 'term' ? 'data-port-contest' : contest === 'end' ? 'data-port-end' : 'data-port-switch';
  let introduced = false, attached = false, held = false, closedWriter = false;
  let winner, second, partnered, returned, rotated;
  const logWriter = typeof processWriter?.waitForExit === 'function';
  if (logWriter) {
    assert.equal(typeof processWriter.waitForReady, 'function');
    assert.equal(typeof processWriter.dispatch, 'function');
  }
  const closeWriter = logWriter && typeof processWriter.waitForCheckpoint === 'function';
  if (closeWriter) assert.equal(typeof processWriter.releaseExit, 'function');
  if (processWriter?.namespaceClose) assert.ok(closeWriter);
  const reopen = processWriter?.reopen;
  const split = processWriter?.splitLogs === true;
  const pair = processWriter?.twoTenants === true;
  const alarm = processWriter?.alarmCommit;
  if (alarm !== undefined) assert.ok(['alarm', 'alarm-clear'].includes(alarm) &&
    logWriter && !closeWriter && !reopen && !pair && !split, 'isolate the alarm commit');
  if (split) assert.ok(logWriter && !closeWriter && !reopen && !pair, 'split the live writer alone');
  if (pair) assert.ok(logWriter && !closeWriter && !reopen, 'two tenants share one active generation');
  if (reopen) {
    assert.ok(!(reopen.cleared && reopen.blocked), 'isolate the guarded clear from marker recovery');
    assert.ok(logWriter && !closeWriter && Number.isInteger(reopen.fd) &&
      reopen.fd >= 3 && reopen.fd !== processWriter.fd);
    for (const callback of ['start', 'waitForReady', 'dispatch', 'waitForExit'])
      assert.equal(typeof reopen[callback], 'function');
  }
  let restarting = false, restarted = false, selection;
  const mode = logWriter ? 'data-port-log' : processWriter ? 'data-port-process' : resumed ? 'data-port-resume' : returning === 'reopen' ? (retained ? 'data-port-tail-return' : 'data-port-return') :
    returning === 'release' ? (retained ? 'data-port-tail-release' : 'data-port-release') :
    rotate ? switchMode : fenced ? 'data-port-fenced' : cold ? 'data-port-cold' :
    writerSockets ? 'data-port-writer' : imageDirectory ? 'data-port-open' :
    race ? 'data-port-race' : 'data-port-bucket';
  const stdio = ['pipe', 'pipe', 'inherit'];
  if (processWriter) stdio.push(processWriter.fd);
  else if (writerSockets) stdio.push(writerSockets.admission, writerSockets.frames);
  if (resumed) stdio.push(resumed.admission, resumed.frames, resumed.cursor);
  if (reopen) stdio.push(reopen.fd);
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
    if (processWriter) child.stdin.write(String(processWriter.pid) + '\n');
    let sequence = 0;
    let clusterId;
    for await (const line of lines) {
      if (line.startsWith('ox-rotated ')) {
        assert.ok(resumed && returned && !rotated);
        rotated = /^ox-rotated ([a-f0-9]{32}) ([a-f0-9]{32})$/.exec(line);
        assert.ok(rotated);
        continue;
      }
      if (line.startsWith('ox-partnered ')) {
        assert.ok(resumed && !returned && !partnered);
        [, partnered] = /^ox-partnered ([a-f0-9]{32})$/.exec(line);
        continue;
      }
      if (line.startsWith('ox-return ')) {
        assert.ok(resumed && !returned);
        [, returned] = /^ox-return ([a-f0-9]{32})$/.exec(line);
        continue;
      }
      if (line.startsWith('ox-winner ')) {
        assert.ok(logWriter && !winner && !introduced);
        [, winner] = /^ox-winner ([a-f0-9]{32})$/.exec(line);
        continue;
      }
      if (line === 'ox-writer-started') {
        assert.ok(winner);
        assert.ok(logWriter && !introduced);
        await processWriter.waitForReady();
        introduced = true;
        child.stdin.write(reopen?.cleared ? 'reopen-clear\n' :
          reopen ? (reopen.blocked ? 'reopen-blocked\n' : 'reopen\n') :
          processWriter.namespaceClose ? 'namespace\n' : closeWriter ? 'retry\n' :
          pair ? 'pair\n' : split ? 'split\n' : alarm ? alarm + '\n' : 'ready\n');
        continue;
      }
      if (line.startsWith('ox-second ')) {
        assert.ok(pair && introduced && !held && !second);
        [, second] = /^ox-second ([a-f0-9]{32})$/.exec(line);
        continue;
      }
      if (line === 'ox-control-held') {
        assert.ok(introduced && !held && (!pair || second));
        held = true;
        await processWriter.dispatch();
        if (closeWriter) {
          await processWriter.waitForCheckpoint();
          child.stdin.write('checkpointed\n');
          continue;
        }
        await processWriter.waitForExit();
        child.stdin.write('exited\n');
        continue;
      }
      if (line === 'ox-writer-closed') {
        assert.ok(closeWriter && held && !closedWriter);
        closedWriter = true;
        await processWriter.releaseExit();
        await processWriter.waitForExit();
        child.stdin.write('exited\n');
        continue;
      }
      if (line === 'ox-writer-attached') {
        assert.ok(held && !attached && closedWriter === closeWriter);
        attached = true;
        await processWriter.attached?.();
        if (reopen) {
          const pid = await reopen.start();
          assert.ok(Number.isInteger(pid) && pid > 0 && pid <= 0xffffffff);
          child.stdin.write(String(pid) + '\n');
        }
        continue;
      }
      if (line.startsWith('ox-replayed ')) {
        if (logWriter) assert.ok(attached);
        assert.ok(writerSockets && !replayed);
        const [, checksum] = /^ox-replayed (\d+)$/.exec(line);
        if (fenced) await writerSockets.replayed(BigInt(checksum));
        else await writerSockets.confirmed(BigInt(checksum));
        replayed = true;
        if (reopen) assert.equal(selection, BigInt(checksum));
        continue;
      }
      if (line === 'ox-restarting') {
        assert.ok(reopen && attached && !replayed && !restarting);
        await reopen.waitForReady();
        restarting = true;
        child.stdin.write('ready\n');
        continue;
      }
      if (line === 'ox-read-held') {
        assert.ok(restarting && !replayed && !restarted);
        await reopen.dispatch();
        selection = await reopen.waitForExit();
        restarted = true;
        child.stdin.write('exited\n');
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
    if (reopen) assert.ok(restarted);
    if (writerSockets) assert.ok(replayed);
    else if (imageDirectory) assert.equal(turn, 8);
    if (resumed) assert.ok(partnered && returned && rotated, 'missing registered return or same-daemon rotation');
    assert.ok(!race || operations.length === 0, 'missing term event');
  } finally {
    close();
    lines.close();
    child.stdin.destroy();
    if (child.exitCode === null && child.signalCode === null) child.kill();
    await closed.catch(() => {});
  }

  if (reopen?.cleared) {
    const { DatabaseSync } = await import('node:sqlite');
    const empty = new DatabaseSync(resolve(imageDirectory, 'opened.sqlite'), { readOnly: true });
    try {
      assert.equal(empty.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
      assert.equal(empty.prepare('PRAGMA page_count').get().page_count, 1);
      assert.equal(empty.prepare('SELECT name FROM sqlite_schema').get(), undefined);
    } finally {
      empty.close();
    }
  }
  const rows = await oxKeys(keys, await list(), { signal: stop });
  const records = rows.filter(row => row.key.startsWith('do/') || row.key.startsWith('alarm-wake/'));
  // Deletion races may deliberately land an old file in this namespace.
  // Return it to the case for its own coverage and cleanup assertions.
  const files = ['cut', 'snapshot', 'small-log', 'merged-log'];
  const authority = records.filter(({ parsed }) =>
    !(race && parsed?.namespaceId === term.namespaceId && files.includes(parsed.kind)));
  const expected = race?.beforeDispatch ? [] : [{ kind: 'term', ...term }];
  if (!race || race.adopted) {
    expected.push({ kind: 'locator', ...term, nodeId: 'owner', memberEpoch: '1',
      presence: logWriter ? winner : 'b'.repeat(32) });
  }
  if (rotate || returning) expected.push({ kind: 'end', ...term });
  if (rotate) {
    const next = { ...term, term: '2' };
    expected.push({ kind: 'term', ...next },
      { kind: 'locator', ...next, nodeId: 'owner', memberEpoch: '1', presence: 'd'.repeat(32) });
    if (contest) expected.push({ kind: 'end', ...next }, { kind: 'term', ...term, term: '3' });
    if (contest === 'end') expected.push({ kind: 'end', ...term, term: '3' });
  }
  if (returning && returning !== 'release') {
    const next = { ...term, term: '2' };
    expected.push({ kind: 'term', ...next },
      { kind: 'locator', ...next, nodeId: 'owner', memberEpoch: '2', presence: resumed ? returned : 'c'.repeat(32) });
  }
  if (imageDirectory) {
    const database = {
      namespaceId: term.namespaceId, objectId: '0000000000000003' + 'f'.repeat(48),
      number: 0, term: term.term, first: '1',
    };
    if (pair) {
      const red = { ...term, namespaceId: 'b'.repeat(64) };
      expected.push({ kind: 'term', ...red },
        { kind: 'locator', ...red, nodeId: 'owner', memberEpoch: '1', presence: second },
        { kind: 'cut', ...database, namespaceId: red.namespaceId, last: '1', previousCut: null },
        { kind: 'facet', namespaceId: database.namespaceId, objectId: database.objectId, number: 1 },
        { kind: 'cut', ...database, number: 1, last: '1', previousCut: null });
    }
    if (rotate) {
      expected.push({ kind: 'cut', ...database, objectId: '0000000000000003' + 'e'.repeat(48),
        last: '1', previousCut: null });
    }
    if (cold) {
      expected.push({ kind: 'facet', namespaceId: database.namespaceId, objectId: database.objectId, number: 1 },
        { kind: 'cut', ...database, number: 1, last: '1', previousCut: null },
        { kind: 'small-log', ...database, number: 1, last: '2' });
    }
    if (retained) {
      expected.push({ kind: 'small-log', ...database, first: '3', last: '3' },
        { kind: 'hint', ...term, objectId: database.objectId, commit: '3', dueUnixMs: '0' });
    }
    if (resumed) {
      expected.push({ kind: 'small-log', ...database, term: '2', first: '3', last: '3' });
      for (const number of [1, 2]) {
        const prior = { ...term, shard: 5, term: String(number) };
        expected.push({ kind: 'term', ...prior });
        if (number === 2) expected.push({ kind: 'locator', ...prior,
          nodeId: 'owner', memberEpoch: '2', presence: partnered });
        const root = { ...term, shard: 4, term: String(number) };
        if (number === 1) expected.push({ kind: 'end', ...prior }, { kind: 'end', ...root });
        expected.push({ kind: 'term', ...root },
          { kind: 'locator', ...root, nodeId: 'owner', memberEpoch: String(number + 1), presence: rotated[number] },
          { kind: 'cut', ...database, objectId: '0000000000000004' + 'b'.repeat(48), last: '1',
            // Both cuts start at 1. The higher term excludes the older cut.
            term: root.term, previousCut: null });
      }
    }
    if (returning === 'reopen') {
      const start = retained ? '4' : '3';
      expected.push({ kind: 'cut', ...database, term: '2', first: start, last: start,
        previousCut: { term: '1' } });
    }
    expected.push({ kind: 'cut', ...database, last: '1', previousCut: null });
    if (alarm) expected.push({ kind: 'hint', ...term, objectId: database.objectId,
      commit: alarm === 'alarm' ? '2' : '1', dueUnixMs: '1234' });
    if (split) expected.push({ kind: 'small-log', ...database, last: '1' });
    expected.push({ kind: 'small-log', ...database, first: split ? '2' : '1', last: '2' });
  }
  assert.equal(authority.length, expected.length, 'unexpected data keys after first term attempt');
  for (const entry of expected) {
    assert.deepEqual(authority.find(row =>
      row.parsed?.kind === entry.kind && row.parsed.namespaceId === entry.namespaceId &&
      row.parsed.shard === entry.shard && row.parsed.term === entry.term &&
      row.parsed.objectId === entry.objectId && row.parsed.number === entry.number &&
      row.parsed.first === entry.first)?.parsed, entry);
  }
  return records;
}
