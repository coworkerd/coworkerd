import assert from 'node:assert/strict';
import { get as httpGet } from 'node:http';
import { eventually } from './cluster.mjs';

// Select explicitly while the product pin is older than the paired kernel.
// Successful HTTP alone cannot distinguish the ordinary fallback from a hit.
export async function residentHttp(cluster, enabled) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('resident-http');
  // Use an unqualified host and a real path tenant. A dotted host such as
  // 127.0.0.1 needs a cached hostname miss. Its one-second expiry between
  // the warmup and a probe can legitimately select ordinary delivery.
  const address = new URL('/' + tenant.name + '/probe', cluster.urls[node]);
  address.hostname = 'localhost';
  const url = address.href;
  const read = async () => (await cluster.state(node)).residentHttp;
  const send = async (query, options) => {
    const response = await fetch(url + query, { signal: AbortSignal.timeout(5000), ...options });
    const text = await response.text();
    assert.equal(response.status, 200, text);
    return text;
  };
  const deploy = async version => {
    const change = await cluster.deploy(tenant, 'probe', `
      let release = false, completed = 0, started = 0;
      const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
      const encode = text => new TextEncoder().encode(text);
      export default {
        async fetch(request, env, ctx) {
          if (request.method === 'POST') return new Response(await request.text());
          const url = new URL(request.url);
          switch (url.search) {
            case '?cache':
              return await caches.default.match('https://example.com/x') || new Response('miss');
            case '?fake':
              throw new Error('jsg.Error: NOT_SUPPORTED: cache');
            case '?headers': {
              const size = Number(request.headers.get('x-size'));
              // 34 bytes for status, two one-letter field names, lengths
              // and terminator. Extended field lengths require four more.
              const x = 'a'.repeat(17408);
              const tail = size - 34 - x.length;
              const y = 'b'.repeat(tail - (tail >= 65535 ? 4 : 0));
              return new Response(encode('helloworld'), { headers: { x, y } });
            }
            case '?sse':
              return new Response(new ReadableStream({ async start(controller) {
                while (!release) await sleep(10);
                controller.enqueue(encode('event'));
                controller.close();
              } }), { headers: { 'content-type': 'text/event-stream' } });
            case '?release':
              release = true;
              return new Response('released');
            case '?slow':
              return new Response(new ReadableStream({ async start(controller) {
                controller.enqueue(encode('head'));
                await sleep(850);
                controller.enqueue(encode('tail'));
                controller.close();
              } }));
            case '?broken':
              ++started;
              ctx.waitUntil(sleep(900).then(() => { ++completed; }));
              return new Response(new ReadableStream({ async start(controller) {
                controller.enqueue(encode('chunk'));
                await sleep(100);
                controller.error(new Error('broken response'));
              } }));
            case '?count':
              return Response.json({ started, completed });
          }
          return new Response('${version}:' + url.search + ':' + request.headers.get('x-value'));
        }
      };`, { version });
    await cluster.waitForChange(tenant.path, change);
  };
  for (const version of enabled ? ['v1', 'v2'] : ['v1']) {
    await deploy(version);
    const before = await read();
    if (!enabled) {
      assert.equal(before?.limit ?? 0, 0);
      await send('?warm');
      break;
    }
    assert.equal(before.limit, 48);
    // An acknowledged rollout cannot serve a stale response, even once.
    if (version === 'v2') assert.equal(await send('?first'), 'v2:?first:null');
    await eventually('a confirmed GET on ' + version, async () => {
      const last = await read();
      assert.equal(await send('?warm'), version + ':?warm:null');
      const now = await read();
      assert.ok(now.responses > last.responses);
      assert.ok(now.starts > before.starts);
      assert.ok(now.cpuNs > before.cpuNs);
    });
    // Catch reuse of the installing request or of a previous lane's headers.
    await Promise.all(Array.from({ length: 16 }, async (_, i) => {
      const query = '?call=' + i;
      const actual = await send(query, { headers: { 'x-value': String(i) } });
      assert.equal(actual, version + ':' + query + ':' + i);
    }));
    const done = await eventually('completion of all confirmed GETs on ' + version, async () => {
      const sample = await read();
      assert.equal(sample.inFlight, 0);
      assert.equal(sample.starts, sample.responses);
      assert.equal(sample.sent, sample.starts);
      assert.ok(sample.sent > before.sent + 1);
      return sample;
    });
    assert.equal(done.unconfirmed + done.rejected + done.refused + done.failed, 0);
    assert.equal(await send('', { method: 'POST', body: 'not a GET' }), 'not a GET');
    assert.equal((await read()).sent, done.sent);
  }

  // A successful fallback must not mask a failure on the direct path.
  const checked = async (query, perform = () => fetch(url + query, { signal: AbortSignal.timeout(5000) })) => {
    if (!enabled) return perform();
    const before = await eventually('confirmed channel for ' + query, async () => {
      const last = await read();
      await send('?warm');
      const warm = await read();
      assert.equal(warm.sent, last.sent + 1);
      assert.equal(warm.starts, warm.sent);
      return warm;
    });
    const response = await perform();
    await eventually('one direct start for ' + query, async () => {
      const after = await read();
      assert.equal(after.sent, before.sent + 1, query + ' direct submissions');
      assert.equal(after.starts, before.starts + 1, query + ' Worker starts');
    });
    return response;
  };
  // Include the first extended 16-bit field and a head larger than the
  // whole per-lane credit window.
  for (const [size, yBytes] of [[32768, 15326], [32769, 15327], [34850, 17408],
      [65536, 48094], [82981, 65535], [163840, 146394]]) {
    // Use a per-client header bound above the largest fixture.
    const response = await checked('?headers', () => new Promise((resolve, reject) => {
      httpGet(url + '?headers', {
        headers: { 'x-size': size }, maxHeaderSize: 256 * 1024, signal: AbortSignal.timeout(5000),
      }, resolve).on('error', reject);
    }));
    assert.equal(response.statusCode, 200);
    assert.equal(response.headers.x, 'a'.repeat(17408));
    assert.equal(response.headers.y, 'b'.repeat(yBytes));
    let body = '';
    for await (const bytes of response) body += bytes;
    assert.equal(body, 'helloworld');
  }
  const unsupported = await checked('?cache');
  assert.equal(unsupported.status, 501);
  assert.equal(unsupported.statusText, 'Not Implemented');
  const evidence = await unsupported.json();
  assert.equal(evidence.code, 'NOT_SUPPORTED');
  assert.match(evidence.reason, /cache/);
  assert.equal(evidence.error, 'operation is not supported');
  const untrusted = await checked('?fake');
  assert.equal(untrusted.status, 503);
  assert.equal((await untrusted.json()).code, 'RESULT_UNCERTAIN');
  if (!enabled) return;

  const direct = async query => {
    const response = await checked(query);
    assert.equal(response.status, 200);
    return response;
  };
  const sse = await direct('?sse');
  assert.equal(sse.headers.get('content-type'), 'text/event-stream');
  // The producer waits until the client sees the status and headers.
  assert.equal(await send('?release'), 'released');
  assert.equal(await sse.text(), 'event');

  // The test node has a 500 ms admission deadline. Both the producer and
  // the connected reader outlive it.
  const slow = await direct('?slow');
  await new Promise(resolve => setTimeout(resolve, 950));
  assert.equal(await slow.text(), 'headtail');

  const priorFailures = (await read()).failed;
  const broken = await direct('?broken');
  const reader = broken.body.getReader();
  assert.equal(new TextDecoder().decode((await reader.read()).value), 'chunk');
  await assert.rejects(reader.read());
  await eventually('one background completion after truncation', async () => {
    assert.deepEqual(JSON.parse(await send('?count')), { started: 1, completed: 1 });
    const done = await read();
    assert.equal(done.inFlight, 0);
    assert.equal(done.failed, priorFailures + 1);
    assert.equal(done.unconfirmed, 0);
  });

  // Hold one admitted stream. The test node delays the forwarding-loop
  // notification so the second GET sees only the synchronous cutoff.
  const held = await direct('?slow');
  const beforeDrain = await read();
  assert.equal(beforeDrain.inFlight, 1);
  const start = performance.now();
  const drain = await fetch(cluster.urls[node] + '/__coworkerd/drain', {
    method: 'POST', headers: { authorization: 'Bearer ' + cluster.management },
    signal: AbortSignal.timeout(5000),
  });
  assert.equal(drain.status, 200, await drain.text());
  const rejected = await fetch(url + '?warm', { signal: AbortSignal.timeout(5000) });
  assert.equal(rejected.status, 503);
  const refusal = await rejected.json();
  assert.ok(performance.now() - start < 1500, 'must observe refusal before loop notification');
  assert.equal(refusal.code, 'SERVER_DRAINING');
  assert.equal(refusal.dispatched, false);
  assert.equal(refusal.retryable, true);
  const afterDrain = await read();
  assert.equal(afterDrain.sent, beforeDrain.sent);
  assert.equal(afterDrain.starts, beforeDrain.starts);
  assert.equal(await held.text(), 'headtail');
}
