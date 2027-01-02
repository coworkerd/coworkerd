import assert from 'node:assert/strict';
import { eventually } from './cluster.mjs';

// Select explicitly while the product pin is older than the paired kernel.
// Successful HTTP alone cannot distinguish the ordinary fallback from a hit.
export async function residentHttp(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('resident-http');
  const url = cluster.urls[node] + '/' + tenant.name + '/probe';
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
  for (const version of ['v1', 'v2']) {
    await deploy(version);
    const before = await read();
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

  // A fallback could pass all the streaming assertions. Confirm each dispatch.
  const direct = async query => {
    await eventually('confirmed channel for ' + query, async () => {
      const before = await read();
      await send('?warm');
      assert.equal((await read()).sent, before.sent + 1);
    });
    const before = await read();
    const response = await fetch(url + query, { signal: AbortSignal.timeout(5000) });
    assert.equal(response.status, 200);
    assert.equal((await read()).sent, before.sent + 1);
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

  const broken = await direct('?broken');
  const reader = broken.body.getReader();
  assert.equal(new TextDecoder().decode((await reader.read()).value), 'chunk');
  await assert.rejects(reader.read());
  await eventually('one background completion after truncation', async () => {
    assert.deepEqual(JSON.parse(await send('?count')), { started: 1, completed: 1 });
    const done = await read();
    assert.equal(done.inFlight, 0);
    assert.equal(done.failed, 1);
    assert.equal(done.unconfirmed, 0);
  });
}
