import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { mkdtemp, readFile, rm } from 'node:fs/promises';
import { request } from 'node:http';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { buffer } from 'node:stream/consumers';
import { promisify } from 'node:util';
import { eventually } from '../cluster.mjs';
import { parseListing } from '../storage/bucket-fill-client.mjs';
import { requestShape } from '../storage/s3-request.mjs';
import { rustfsImage } from '../storage/topology.mjs';
import { withBarriers } from './barriers.mjs';
import { checkPartnerRestart } from './native-partner-restart.mjs';
import { withObservedBucket } from './observed-bucket.mjs';
import { oxFirstTerm, oxKeys, oxPosition, oxTakeover } from './ox.mjs';
import { oxOpen } from './ox-open.mjs';
import { termName } from './ownership-chain.mjs';
import { checkBucketRecovery, checkOpening, checkPages, checkWaiting } from './takeover.mjs';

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
        files.set(entry.key, { size, etag: headers.etag });
      }
      assert.equal(files.size, 2, 'expected both predecessor logs');
      const directory = await mkdtemp(join(tmpdir(), 'coworkerd-ox-open-'));
      try {
        await withObservedBucket(port, wire => withBarriers('takeover-open', async barriers => {
          const bucket = { port: wire.port, name: options.bucket, ...credential, format, clusterId };
          const work = { requestId: suffix, database };
          const open = { case: 'takeover-open', node: 'owner', attempt: 1, term: 2n, instance, position: oxPosition(work) };
          const pages = new Map();
          await oxOpen(binary('coworkerd-data-ox-open'), barriers, {
            ...open, ...work, directory, bucket, shards, onListing: page => pages.set(page.pageId, page),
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
    assert.deepEqual(await options.list(), originalKeys, 'cold opens changed the bucket listing');

    // Put the verified predecessor in a fresh shard. The paired native
    // fixture uses shard zero and starts with its own term and journal.
    assert.ok(predecessorImage);
    const database = { namespaceId: next.parsed.namespaceId, objectId: '0'.repeat(16) + 'e'.repeat(48), number: 0 };
    const pairedTerm = { ...candidate, shard: 0, term: 1, instance: 'owner-fixture', nonce: randomBytes(16).toString('hex'),
      partners: ['second'], confirmations: 1 };
    const created = await send(options.bucket, 'PUT', {}, termName({ ...database, shard: 0 }, 1), JSON.stringify(pairedTerm));
    assert.equal(created.status, 200, 'isolated paired term');
    const predecessor = records.filter(({ parsed }) => parsed.objectId === confirmed[0] && parsed.term === '1');
    for (const { key, parsed } of predecessor) {
      if (parsed.kind !== 'cut' && parsed.kind !== 'small-log') continue;
      const from = await send(options.bucket, 'GET', {}, key);
      assert.equal(from.status, 200, 'independent predecessor read ' + key);
      const to = key.replace(confirmed[0], database.objectId);
      assert.equal((await send(options.bucket, 'PUT', {}, to, from.bytes)).status, 200, 'seed ' + to);
    }
    const listMetadata = async () => Promise.all((await options.list()).map(async key => {
      const { status, headers } = await send(options.bucket, 'HEAD', {}, key);
      assert.equal(status, 200, 'independent journal bucket metadata ' + key);
      return { key, etag: headers.etag, size: Number(headers['content-length']) };
    }));
    await checkPartnerRestart({ binary: binary('coworkerd-data-ox-open'), keys, database, shards,
      bucket: { port, name: options.bucket, ...credential, format, clusterId },
      image: predecessorImage, list: listMetadata, signal: options.signal });
    console.log('PASS native bucket partner restart');
  }

  const scenarios = [
    ['first-term', options => oxFirstTerm(channel, keys, options)],
    ['takeover', reopenTakenRoots],
  ];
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
    await run({ port, bucket, ...credential, list, signal });
    console.log('PASS native bucket ' + scenario);
  }
} finally {
  await engine(['rm', '-f', '-v', id]);
}
