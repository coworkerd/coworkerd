import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { request } from 'node:http';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { buffer, text } from 'node:stream/consumers';
import { pipeline } from 'node:stream/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';
import { eventually } from '../cluster.mjs';
import { parseListing } from '../storage/bucket-fill-client.mjs';
import { requestShape } from '../storage/s3-request.mjs';
import { rustfsImage } from '../storage/topology.mjs';
import { withBarriers } from './barriers.mjs';
import { checkPartnerRestart } from './native-partner-restart.mjs';
import { withObservedBucket } from './observed-bucket.mjs';
import { checkDelete, ownerFiles, replayOwner } from './owner-history.mjs';
import { oxFirstTerm, oxKeys, oxPosition, oxShardPosition, oxTakeover } from './ox.mjs';
import { oxOpen } from './ox-open.mjs';
import { termName } from './ownership-chain.mjs';
import { checkBroken, checkPersistedReads } from './restart-evidence.mjs';
import { checkBucketRecovery, checkOpening, checkPages, checkRetirement, checkWaiting } from './takeover.mjs';

const binaries = process.argv[2];
assert.ok(binaries, 'expected the directory containing native bucket fixtures');
const binary = name => resolve(binaries, name);
const channel = binary('coworkerd-durable-channel-test');
const keys = binary('coworkerd-data-ox-keys');
const execute = promisify(execFile);
const name = 'coworkerd-ox-' + randomBytes(6).toString('hex');
const credential = {
  accessKey: randomBytes(12).toString('hex'),
  secretKey: randomBytes(24).toString('hex'),
};
const engine = (args, options) => execute('docker', args, { timeout: 120_000, ...options });

const control = new AbortController();
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, () => control.abort(new Error('Interrupted by ' + signal)));
}

const { stdout } = await engine(['run', '--detach', '--name', name, '--user', '10001:10001',
  '--publish', '127.0.0.1::8333', '--tmpfs', '/data:uid=10001,gid=10001,mode=0700',
  '-e', 'RUSTFS_ACCESS_KEY', '-e', 'RUSTFS_SECRET_KEY', '-e', 'RUSTFS_ADDRESS=:8333',
  '-e', 'RUSTFS_VOLUMES=/data/store', '-e', 'RUSTFS_CONSOLE_ENABLE=false', rustfsImage], {
  env: { ...process.env, RUSTFS_ACCESS_KEY: credential.accessKey, RUSTFS_SECRET_KEY: credential.secretKey },
});
const id = stdout.trim();
try {
  assert.match(id, /^[a-f0-9]{64}$/);
  const mapping = await engine(['port', id, '8333/tcp']);
  const address = /^127\.0\.0\.1:(\d+)$/.exec(mapping.stdout.trim());
  assert.ok(address, 'the native bucket must be published on loopback only');
  const port = Number(address[1]);

  function send(bucket, method, query = {}, key = '', body = '') {
    const condition = method === 'PUT' && key ? { name: 'if-none-match', value: '*' } : undefined;
    const shape = requestShape('127.0.0.1', method, key, { credential, query, body, condition, container: bucket });
    return new Promise((accept, reject) => {
      const signal = AbortSignal.any([control.signal, AbortSignal.timeout(5000)]);
      const req = request({ host: '127.0.0.1', port, method, signal, ...shape }, res => {
        buffer(res).then(bytes => accept({ status: res.statusCode, bytes, text: bytes.toString(), headers: res.headers }), reject);
      });
      req.on('error', reject);
      req.end(body);
    });
  }

  async function revokeFirstTerm(options, operation) {
    const namespaceId = 'a'.repeat(64);
    const position = oxShardPosition({ namespaceId, shard: 3, term: 1 });
    await withBarriers('first-term-deletion', async barriers => {
      const node = 'owner';
      const gate = barriers.hold(barriers.step(node, operation, position, 1));
      const race = { barriers, node, attempt: 1, adopted: operation === 'namespace-pinned',
        beforeDispatch: operation === 'term-create-before' };
      const acquisition = oxFirstTerm(channel, keys, { ...options, race });
      const { mark, registration, clusterId } = await Promise.race([gate.reached,
        acquisition.then(() => assert.fail('acquisition exited before the deletion barrier'))]);
      assert.equal(registration, 'namespaces/' + namespaceId);
      assert.equal(mark, registration + '.deleted');
      const marker = await send(options.bucket, 'GET', {}, 'cluster/bucket');
      assert.equal(marker.status, 200);
      const stored = JSON.parse(marker.text);
      assert.equal(stored.clusterId, clusterId);
      assert.ok(Number.isSafeInteger(stored.format) && stored.format > 0);
      const deletion = { format: stored.format, namespaceId, deletedAtUnixMs: Date.now() };
      const removed = await send(options.bucket, 'PUT', {}, mark, JSON.stringify(deletion));
      assert.equal(removed.status, 200);
      const durable = await send(options.bucket, 'GET', {}, mark);
      assert.equal(durable.status, 200);
      assert.deepEqual(JSON.parse(durable.text), deletion);
      gate.release();
      assert.ok((await acquisition).every(({ parsed }) => ['term', 'locator'].includes(parsed.kind)),
        'database files appeared during the first-term race');
    }, { signal: options.signal });
  }

  async function remoteAndRetire(options) {
    // oxTakeover joins the prior and partner processes before returning.
    await oxTakeover(channel, keys, { ...options, remote: true });
    const marker = await send(options.bucket, 'GET', {}, 'cluster/bucket');
    assert.equal(marker.status, 200);
    const { format, clusterId } = JSON.parse(marker.text);
    const decision = { format, nodeId: 'prior', reason: 'isolated prior owner permanently exited',
      requestedBy: 'native-bucket-fixture', unixMs: Date.now() };
    const child = spawn(channel, ['data-port-retirement'], { signal: options.signal,
      stdio: ['pipe', 'pipe', 'inherit'] });
    const input = [port, options.bucket, options.accessKey, options.secretKey, clusterId, decision.nodeId,
      decision.reason, decision.requestedBy, decision.unixMs, ''].join('\n');
    const [[code], , warning] = await Promise.all([once(child, 'close'), pipeline([input], child.stdin), text(child.stdout)]);
    assert.equal(code, 0, 'native retirement failed');
    const persisted = await send(options.bucket, 'GET', {}, 'cluster/retired-nodes/' + decision.nodeId);
    assert.equal(persisted.status, 200);
    const { retiredAtUnixMs, ...record } = JSON.parse(persisted.text);
    assert.equal(retiredAtUnixMs, decision.unixMs);
    assert.equal(checkRetirement(warning, { ...record, unixMs: String(retiredAtUnixMs) }, decision), decision.nodeId);
    console.log('PASS native bucket retirement');
  }

  async function pruneCoveredRoot(options) {
    const records = await oxTakeover(channel, keys, options);
    const read = async key => {
      const reply = await send(options.bucket, 'GET', {}, key);
      assert.equal(reply.status, 200, 'missing ' + key);
      return reply.bytes;
    };
    const { format, clusterId } = JSON.parse(await read('cluster/bucket'));
    const next = records.find(({ parsed }) => parsed.kind === 'term' && parsed.term === '2');
    const candidate = JSON.parse(await read(next.key));
    const database = { namespaceId: next.parsed.namespaceId, objectId: '0000000000000002' + 'c'.repeat(48), number: 0 };
    const owner = { ...candidate, shard: 2, term: 1, instance: 'prune-fixture', partners: [], confirmations: 0,
      nonce: randomBytes(16).toString('hex') };
    const term = termName({ ...database, shard: owner.shard }, owner.term);
    assert.equal((await send(options.bucket, 'PUT', {}, term, JSON.stringify(owner))).status, 200);
    const original = '0000000000000003' + 'b'.repeat(48);
    const prefix = 'do/' + database.namespaceId + '/objects/' + database.objectId + '/00000000/';
    const victim = prefix + 'log0-0000000000000001-0000000000000001-00000001.ltx';
    const replacement = prefix + 'snapshot-0000000000000001-00000001.ltx';
    const log = records.find(({ parsed }) => parsed.objectId === original && parsed.kind === 'small-log' &&
      parsed.term === '1' && parsed.first === '1');
    const cut = records.find(({ parsed }) => parsed.objectId === original && parsed.kind === 'cut' && parsed.term === '1');
    const bytes = await read(log.key);
    for (const [key, body] of [[victim, bytes], [replacement, bytes], [cut.key.replace(original, database.objectId), await read(cut.key)]]) {
      assert.equal((await send(options.bucket, 'PUT', {}, key, body)).status, 200, 'seed ' + key);
    }

    // The zero-period retention test needs the store's listing clock to
    // have passed the modification time even at whole-second precision.
    await delay(1100, undefined, { signal: options.signal });
    const list = async () => {
      const names = (await options.list()).filter(key => key.startsWith(prefix));
      const rows = await oxKeys(keys, names, { signal: options.signal });
      return ownerFiles(await Promise.all(rows.map(async row => ({ ...row, bytes: await read(row.key) }))), database);
    };
    const files = await list();
    const cover = files.find(file => file.key === replacement);
    const history = replayOwner(files);
    assert.equal(history.through, 1n);
    assert.deepEqual(history.selected, [replacement]);
    const head = await send(options.bucket, 'HEAD', {}, replacement);
    assert.equal(head.status, 200);
    const age = Date.parse(head.headers.date) - Date.parse(head.headers['last-modified']);
    assert.ok(Number.isFinite(age) && age >= 0 && head.headers.etag);
    cover.retained = age >= 0;
    cover.validator = head.headers.etag;

    const directory = await mkdtemp(join(tmpdir(), 'coworkerd-ox-covered-'));
    try {
      await withObservedBucket(port, wire => withBarriers('covered-delete', async barriers => {
        const bucket = { port: wire.port, name: options.bucket, ...credential, format, clusterId };
        const { shards } = JSON.parse(await read('namespaces/' + database.namespaceId));
        await oxOpen(binary('coworkerd-data-ox-open'), barriers, { node: owner.nodeId, database,
          requestId: 'covered-file', attempt: 1, instance: owner.instance, term: BigInt(owner.term),
          directory, bucket, shards, prune: true });
        const deletes = wire.requests.filter(row => row.method === 'DELETE');
        assert.deepEqual(deletes.map(row => row.key), [victim], 'wrong deletion target');
        const [removed] = deletes;
        assert.ok([200, 204].includes(removed.status));
        const lastTerm = wire.requests.filter(row => row.method === 'GET' && row.key === term &&
          row.status === 200 && row.completed < removed.dispatch).at(-1);
        assert.ok(lastTerm, 'missing last term check before delete');
        const proof = wire.requests.filter(row => (row.key === replacement || row.prefix === replacement) &&
          row.status === 200 && row.completed < lastTerm.dispatch);
        assert.ok(proof.some(row => row.method === 'HEAD' && row.etag === cover.validator), 'missing replacement validator check');
        const verified = Math.max(...proof.map(row => row.completed));
        const end = wire.requests.find(row => row.method === 'GET' && row.key === term + '.end' && row.status === 404 &&
          row.dispatch > lastTerm.completed && row.completed < removed.dispatch);
        const observed = barriers.events.find(event => event.action === 'reach' && event.step.operation === 'covered-delete');
        assert.equal(observed?.detail.key, victim);
        checkDelete(files, { key: victim, replacement, validator: cover.validator, term: BigInt(owner.term), verified,
          latest: { term: BigInt(owner.term), sequence: lastTerm.completed }, dispatch: removed.dispatch,
          live: !!end && !!observed });
      }, { signal: options.signal }));
      assert.equal((await send(options.bucket, 'GET', {}, victim)).status, 404);
      assert.deepEqual(await read(replacement), bytes);
      assert.deepEqual(replayOwner(await list()).pages, history.pages);
      assert.deepEqual(await readFile(join(directory, 'opened.sqlite')), Buffer.concat(history.pages));
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  }
  async function reopenTakenRoots(options) {
    const pages = [];
    const waits = [];
    const { records, puts } = await withObservedBucket(port, async wire => ({
      records: await oxTakeover(channel, keys, { ...options, port: wire.port,
        onFinishPage: page => pages.push(page), onWaiting: wait => waits.push(wait) }),
      puts: wire.puts,
    }));
    const originalKeys = await options.list();
    const readRecord = async key => {
      const { status, text } = await send(options.bucket, 'GET', {}, key);
      assert.equal(status, 200, 'independent record read ' + key);
      return JSON.parse(text);
    };
    const copyObject = async (key, to) => {
      const from = await send(options.bucket, 'GET', {}, key);
      assert.equal(from.status, 200, 'independent predecessor read ' + key);
      const copied = await send(options.bucket, 'PUT', {}, to, from.bytes);
      assert.equal(copied.status, 200, 'isolated predecessor copy ' + to);
    };
    const { format, clusterId } = await readRecord('cluster/bucket');
    const term = (kind, number) => records.find(({ parsed }) => parsed.kind === kind && parsed.term === number);
    const previous = await readRecord(term('term', '1').key);
    const end = await readRecord(term('end', '1').key);
    const next = term('term', '2');
    const candidate = await readRecord(next.key);
    assert.equal(waits.length, 1, 'expected the refusal before the complete finish');
    const [{ status: waiting, response, candidateStatus }] = waits;
    assert.equal(waiting.length, 1, 'expected one waiting shard');
    assert.equal(candidateStatus, 404, 'candidate existed while waiting');
    const openingPut = puts.indexOf(next.key);
    assert.ok(openingPut >= 0, 'missing eventual candidate write');
    const databasePuts = puts.slice(0, openingPut).filter(key =>
      key.startsWith('do/' + previous.namespaceId + '/objects/'));
    const attempted = await oxKeys(keys, databasePuts, { signal: options.signal });
    assert.ok(attempted.length > 0, 'missing the observed predecessor publications');
    checkWaiting({
      old: { ...previous, owner: previous.nodeId, number: previous.term },
      candidate: { number: candidate.term, created: candidateStatus === 200 },
      // The native fixture drops the last page of its only confirming partner.
      completed: new Set(),
      status: waiting[0],
      response,
      writes: attempted.filter(({ parsed }) => parsed?.term !== String(previous.term)),
    });
    console.log('PASS native bucket waiting');
    const { instance } = candidate;
    const { shards } = await readRecord('namespaces/' + next.parsed.namespaceId);
    const confirmed = [];
    const recovered = new Set();
    let predecessorImage;
    for (const [suffix, value] of [['b', 42], ['d', 49]]) {
      const objectId = '0000000000000003' + suffix.repeat(48);
      confirmed.push(objectId);
      const database = { namespaceId: next.parsed.namespaceId, objectId, number: 0 };
      const cut = records.find(({ parsed }) => parsed.kind === 'cut' && parsed.term === '2' &&
        parsed.objectId === objectId);
      assert.ok(cut, 'missing takeover cut');
      const prefix = 'do/' + database.namespaceId + '/objects/' + objectId + '/00000000/';
      const files = new Map();
      for (const entry of records) {
        if (entry.parsed.kind !== 'small-log' || entry.parsed.objectId !== objectId || entry.parsed.term !== '1') continue;
        const { status, headers } = await send(options.bucket, 'HEAD', {}, entry.key);
        assert.equal(status, 200, 'independent log metadata ' + entry.key);
        const size = Number(headers['content-length']);
        assert.ok(Number.isSafeInteger(size) && size > 0 && headers.etag);
        files.set(entry.key, { key: entry.key, size, bytes: size, etag: headers.etag, last: BigInt(entry.parsed.last) });
      }
      assert.equal(files.size, 2, 'expected both predecessor logs');
      const directory = await mkdtemp(join(tmpdir(), 'coworkerd-ox-open-'));
      try {
        await withObservedBucket(port, wire => withBarriers('takeover-open', async barriers => {
          const bucket = { port: wire.port, name: options.bucket, ...credential, format, clusterId };
          const work = { requestId: suffix, database };
          const open = { case: 'takeover-open', node: 'owner', attempt: 1, term: 2n, instance, position: oxPosition(work) };
          barriers.observe(barriers.step(open.node, 'term-open', next.key, 1), candidate);
          const owner = { ...open, caseName: open.case, sequence: barriers.events.at(-1).sequence };
          const pages = new Map();
          await oxOpen(binary('coworkerd-data-ox-open'), barriers, {
            ...open, ...work, directory, bucket, shards, persist: true, onListing: page => pages.set(page.pageId, page),
          });
          assert.ok(wire.lists.length && wire.ranges.length, 'cold open did not reach the observed store');
          const events = barriers.events.map(event => {
            const { action, detail, step } = event;
            if (action !== 'reach') return event;
            if (step.operation === 'listing') {
              const page = pages.get(detail.pageId);
              const matches = wire.lists.filter(row => row.key === prefix && row.cursor === page.requestCursor);
              assert.equal(matches.length, 1, 'ambiguous or missing bucket directory page');
              const [reply] = matches;
              assert.equal(reply.next, page.nextToken);
              assert.equal(reply.names.length, page.count);
              assert.equal(reply.names.length, detail.count);
              return { ...event, detail: { ...detail, ...reply } };
            }
            if (step.operation === 'read') {
              const range = 'bytes=' + detail.begin + '-' + (detail.end - 1);
              const matches = wire.ranges.filter(row => row.key === detail.key && row.range === range);
              assert.equal(matches.length, 1, 'ambiguous or missing bucket byte range');
              const [reply] = matches;
              assert.equal(reply.status, 206);
              assert.equal(reply.etag, detail.etag);
              return { ...event, detail: { ...detail, ifMatch: reply.ifMatch } };
            }
            return event;
          });
          checkBucketRecovery(events, open, { prefix, files, cut: { key: cut.key, start: 3n }, through: 2n });
          const saved = events.find(event => event.action === 'reach' && event.step.operation === 'position-saved');
          assert.equal(saved?.detail.through, 2n, 'the persisted position must include the old term');
          const endpoint = files.get(saved.detail.key);
          assert.ok(endpoint, 'persisted endpoint was not an independently listed file');
          // The retained LIST validator may be unquoted; HTTP HEAD quotes it.
          const tag = saved.detail.etag;
          assert.ok(tag === endpoint.etag || `"${tag}"` === endpoint.etag, 'changed persisted validator');
          assert.equal(saved.detail.bytes, endpoint.bytes);
          checkPersistedReads(events.filter(event => event.sequence <= saved.sequence), owner,
            open.position, [...files.values()], 0n);
        }, { signal: options.signal }));
        const databaseImage = new DatabaseSync(join(directory, 'opened.sqlite'), { readOnly: true });
        try {
          assert.equal(databaseImage.prepare('PRAGMA integrity_check').get().integrity_check, 'ok');
          assert.equal(databaseImage.prepare('SELECT value FROM proof').get().value, value);
          recovered.add(objectId);
        } finally {
          databaseImage.close();
        }
        if (suffix === 'b') predecessorImage = await readFile(join(directory, 'opened.sqlite'));
      } finally {
        await rm(directory, { recursive: true, force: true });
      }
    }
    console.log('PASS native bucket recovery and persisted reads');
    const hints = records.filter(({ parsed }) => parsed.kind === 'hint').map(({ parsed }) => ({
      object: parsed.objectId, term: Number(parsed.term), commit: Number(parsed.commit), due: Number(parsed.dueUnixMs),
    }));
    checkPages(pages, confirmed, candidate.term, hints);
    const asked = pages[0].term;
    const node = pages[0].node;
    assert.ok(pages.every(page => page.term === asked && page.node === node), 'received a foreign finish page');
    checkOpening({
      history: [{ ...previous, owner: previous.nodeId, number: previous.term, end }],
      candidate: { ...candidate, owner: candidate.nodeId, number: candidate.term },
      asked, answers: [{ node, databases: pages.flatMap(page => page.databases) }],
      confirmed, bucket: recovered, hints,
    });
    console.log('PASS native bucket finish pages and opening');
    assert.deepEqual(await options.list(), originalKeys, 'cold opens changed the bucket listing');

    // Put the verified predecessor in a fresh shard. The paired native
    // fixture uses shard zero and starts with its own term and journal.
    assert.ok(predecessorImage);
    const database = { namespaceId: next.parsed.namespaceId, objectId: '0'.repeat(16) + 'e'.repeat(48), number: 0 };
    const pairedTerm = { ...candidate, shard: 0, term: 1, instance: 'owner-fixture', nonce: randomBytes(16).toString('hex'),
      partners: ['second'], confirmations: 1 };
    const pairedKey = termName({ ...database, shard: 0 }, 1);
    const created = await send(options.bucket, 'PUT', {}, pairedKey, JSON.stringify(pairedTerm));
    assert.equal(created.status, 200, 'isolated paired term');
    const predecessor = records.filter(({ parsed }) => parsed.objectId === confirmed[0] && parsed.term === '1');
    for (const { key, parsed } of predecessor) {
      if (parsed.kind !== 'cut' && parsed.kind !== 'small-log') continue;
      await copyObject(key, key.replace(confirmed[0], database.objectId));
    }
    const listMetadata = async () => Promise.all((await options.list()).map(async key => {
      const { status, headers } = await send(options.bucket, 'HEAD', {}, key);
      assert.equal(status, 200, 'independent journal bucket metadata ' + key);
      return { key, etag: headers.etag, size: Number(headers['content-length']) };
    }));
    await checkPartnerRestart({ binary: binary('coworkerd-data-ox-open'), keys, database, shards,
      bucket: { port, name: options.bucket, ...credential, format, clusterId },
      image: predecessorImage, list: listMetadata, signal: options.signal, owner: await readRecord(pairedKey) });
    console.log('PASS native bucket partner restart');

    // Use actual logs on either side of the missing commit.
    const damaged = { ...database, objectId: '0000000000000001' + 'f'.repeat(48) };
    const brokenTerm = { ...pairedTerm, shard: 1, nonce: randomBytes(16).toString('hex'), partners: [], confirmations: 0 };
    const brokenKey = termName({ ...damaged, shard: 1 }, 1);
    const opened = await send(options.bucket, 'PUT', {}, brokenKey, JSON.stringify(brokenTerm));
    assert.equal(opened.status, 200, 'isolated broken-root term');
    const roots = await oxKeys(keys, await options.list(), { signal: options.signal });
    for (const number of ['1', '3']) {
      const matching = roots.filter(({ parsed }) => parsed?.objectId === database.objectId &&
        parsed.kind === 'small-log' && parsed.first === number && parsed.last === number);
      assert.equal(matching.length, 1, 'missing or ambiguous log for the gap fixture');
      const [{ key }] = matching;
      await copyObject(key, key.replace(database.objectId, damaged.objectId));
    }
    const dir = await mkdtemp(join(tmpdir(), 'coworkerd-ox-gap-'));
    try {
      const active = await readRecord(brokenKey);
      const work = { requestId: 'broken', database: damaged, node: active.nodeId, attempt: 1,
        instance: active.instance, term: BigInt(active.term) };
      const position = oxPosition(work);
      const prefix = 'do/' + damaged.namespaceId + '/objects/' + damaged.objectId + '/00000000/';
      await withObservedBucket(port, wire => withBarriers('broken-history', async barriers => {
        barriers.observe(barriers.step(work.node, 'term-open', brokenKey, 1), active);
        const owner = { ...work, caseName: 'broken-history', sequence: barriers.events.at(-1).sequence };
        const bucket = { port: wire.port, name: options.bucket, ...credential, format, clusterId };
        await oxOpen(binary('coworkerd-data-ox-open'), barriers,
          { ...work, directory: dir, bucket, shards, broken: true });
        const visits = wire.lists.filter(row => row.key === prefix);
        let page = 0, scan = 1;
        const events = await Promise.all(barriers.events.map(async event => {
          if (event.step.operation !== 'listing') return event;
          const reply = visits[page++];
          assert.ok(reply, 'missing independent bucket reply');
          const pass = scan;
          if (!reply.next) ++scan;
          const listed = await oxKeys(keys, reply.names, { signal: options.signal });
          const ranges = listed.map(({ parsed }) => [BigInt(parsed.first), BigInt(parsed.last)]);
          return { ...event, detail: { ...event.detail, scan: pass, ok: true,
            cursor: reply.cursor, next: reply.next, ranges } };
        }));
        assert.equal(page, visits.length, 'missing native listing observation');
        assert.deepEqual(wire.puts, [], 'broken open changed the bucket');
        checkBroken(events, owner, position, 'cannot resolve database history');
      }, { signal: options.signal }));
      console.log('PASS native bucket broken history');
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  }

  const scenarios = [
    ['first-term', options => oxFirstTerm(channel, keys, options)],
    ['takeover', reopenTakenRoots],
    ['first-term-revoke-before', options => revokeFirstTerm(options, 'term-create-before')],
    ['first-term-revoke-after', options => revokeFirstTerm(options, 'term-create-after')],
    ['first-term-revoke-pinned', options => revokeFirstTerm(options, 'namespace-pinned')],
    ['takeover-remote', remoteAndRetire],
    ['takeover-autonomous', options => oxTakeover(channel, keys, { ...options, autonomous: true })],
    ['covered-prune', pruneCoveredRoot],
  ];
  const failures = [];
  for (const [scenario, run] of scenarios) {
    const bucket = 'ox-' + scenario + '-' + randomBytes(6).toString('hex');
    await eventually('create disposable bucket', async () => {
      control.signal.throwIfAborted();
      const { status, text } = await send(bucket, 'PUT');
      assert.ok(status === 200 || /<Code>BucketAlreadyOwnedByYou<\/Code>/.test(text), 'S3 HTTP ' + status);
    }, { timeout: 45_000 });
    const list = async () => {
      const { status, text } = await send(bucket, 'GET', { 'list-type': '2' });
      assert.equal(status, 200, 'independent bucket listing');
      const { keys, truncated } = parseListing(text);
      assert.equal(truncated, false, 'the fixture must fit in one page');
      return keys;
    };
    assert.deepEqual(await list(), [], 'new bucket already contains keys');
    const signal = AbortSignal.any([control.signal, AbortSignal.timeout(90_000)]);
    try {
      await run({ port, bucket, ...credential, list, signal });
      console.log('PASS native bucket ' + scenario);
    } catch (error) {
      failures.push(scenario);
      console.error('FAIL native bucket ' + scenario, error);
    }
  }
  assert.deepEqual(failures, [], 'failed native bucket scenarios');
} finally {
  await engine(['rm', '-f', '-v', id]);
}
