// CTest supplies the native ObjectStore client. The fixture only serves
// one immutable key on loopback and never forwards a request.
import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { text } from 'node:stream/consumers';
import test from 'node:test';
import { promisify } from 'node:util';
import { withBarriers } from './barriers.mjs';
import { bucketOutage } from './bucket-outage.mjs';

async function run(barriers, control) {
  const bucket = bucketOutage(barriers);
  const step = (operation, attempt) => barriers.step('owner', operation, 'upload', attempt);
  const attempts = { PUT: 0, GET: 0 };
  let stored;
  function create(bytes) {
    if (stored !== undefined) return { status: 412 };
    stored = bytes;
    return { status: 200 };
  }

  async function handle(request, response) {
    const op = request.method;
    assert.ok(op === 'PUT' || op === 'GET');
    assert.equal(request.url.split('?')[0], '/coworkerd/do/upload');
    const attempt = ++attempts[op];
    const bytes = await text(request);
    if (op === 'PUT') {
      assert.equal(request.headers['if-none-match'], '*');
      assert.equal(bytes, 'owner');
      await barriers.reach(step('before-create', attempt));
    }
    const reply = await bucket.request(step(op, attempt), () => {
      if (op === 'PUT') return create(bytes);
      return stored === undefined ? { status: 404 } : { status: 200, bytes: stored };
    });
    if (!reply) return response.destroy();
    response.writeHead(reply.status, { 'content-length': reply.bytes?.length ?? 0 });
    response.end(reply.bytes);
  }

  const failure = Promise.withResolvers();
  const server = createServer((request, response) => {
    handle(request, response).catch(error => {
      failure.reject(error);
      response.destroy();
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  barriers.onCleanup(async () => {
    server.close();
    server.closeAllConnections();
    await once(server, 'close');
  });
  const start = async () => {
    const { stdout } = await promisify(execFile)(process.argv[2], [String(server.address().port)],
        { signal: barriers.signal });
    const result = JSON.parse(stdout);
    barriers.clientResult(step('result', 1), result);
    return result;
  };
  await Promise.race([failure.promise, control({ bucket, step, start, create, attempts })]);
  return stored;
}

test('a cut before dispatch leaves the key absent even after a conditional replay', () =>
  withBarriers('bucket-refusal', async barriers => {
    const bytes = await run(barriers, async ({ bucket, start, attempts }) => {
      bucket.set('write');
      assert.deepEqual(await start(), { outcome: 'unknown' });
      assert.deepEqual(attempts, { PUT: 2, GET: 2 });
      const puts = barriers.events.filter(e => e.step.operation === 'PUT');
      assert.deepEqual(puts.map(e => e.detail.outcome), ['refused', 'refused']);
      const reads = barriers.events.filter(e => e.step.operation === 'GET' && e.action === 'reach');
      assert.deepEqual(reads.map(e => e.detail.status), [404, 404]);
    });
    assert.equal(bytes, undefined);
  }, { timeoutMs: 10000 }));

for (const mode of ['write', 'both']) {
  test('committed upload loses its reply during a ' + mode + ' cut', () =>
    withBarriers('bucket-lost-reply', async barriers => {
      const bytes = await run(barriers, async ({ bucket, step, start, attempts }) => {
        const hold = barriers.hold(step('PUT', 1));
        const client = start();
        assert.deepEqual(await Promise.race([hold.reached, client]), { status: 200 });
        assert.deepEqual(barriers.clientResults, []);
        bucket.set(mode);
        hold.release();
        const result = await client;
        assert.equal(attempts.PUT, 1);
        assert.ok(attempts.GET > 0);
        assert.deepEqual(result, mode === 'write'
          ? { created: true, status: 200, readBack: true, retries: 0 } : { outcome: 'unknown' });
        assert.ok(barriers.events.some(e => e.step.operation === 'PUT' &&
            e.action === 'observe' && e.detail.outcome === 'lost' && e.detail.mode === mode));
        const reads = barriers.events.filter(e => e.step.operation === 'GET' && e.action === 'observe');
        assert.ok(reads.some(e => e.detail.mode === mode &&
            e.detail.outcome === (mode === 'write' ? 'returned' : 'refused')));
      });
      assert.equal(bytes, 'owner');
    }, { timeoutMs: 10000 }));
}

for (const first of ['owner', 'partner']) {
  test('timed-out create reaches storage ' + (first === 'owner' ? 'before' : 'after') + ' the partner', () =>
    withBarriers('bucket-late-create', async barriers => {
      const bytes = await run(barriers, async ({ step, start, create, attempts }) => {
        const late = barriers.hold(step('before-create', 1));
        const retry = barriers.hold(step('before-create', 2));
        const receipt = barriers.hold(step('PUT', 1));
        const client = start();
        // Only the real client's timeout, absent read-back and replay
        // can advance this schedule. No wait based on elapsed wall time.
        assert.equal(await Promise.race([retry.reached, client]), undefined);
        assert.equal(attempts.GET, 1);
        if (first === 'partner') assert.equal(create('partner').status, 200);
        late.release();
        assert.deepEqual(await Promise.race([receipt.reached, client]),
            { status: first === 'owner' ? 200 : 412 });
        if (first === 'owner') assert.equal(create('partner').status, 412);
        receipt.release();
        retry.release();
        assert.deepEqual(await client, {
          created: first === 'owner', status: first === 'owner' ? 200 : 412, readBack: true, retries: 1,
        });
        assert.deepEqual(attempts, { PUT: 2, GET: 2 });
      });
      assert.equal(bytes, first);
    }, { timeoutMs: 10000 }));
}
