import assert from 'node:assert/strict';
import { eventually, request } from './cluster.mjs';

export const statelessOrigin = { tenant: 'stateless-waits', leaseMs: 30_000, delayMs: 1800 };

async function ordinary(cluster) {
  const { processes } = await cluster.state(cluster.nodes[0]);
  const child = processes.entries.find(entry => entry.processClass === 'ordinary');
  assert.ok(child?.lifecycle);
  return { child, rotation: processes.rotation };
}

export async function statelessWarmOwner(cluster) {
  const url = cluster.urls[cluster.nodes[0]];
  await eventually('the initial process has no ordinary copy owners', async () => {
    assert.equal((await ordinary(cluster)).child.lifecycle.copyThreads, 0);
  });
  const tenant = await cluster.tenant('stateless-warm');
  const workerId = `${tenant.name}/counter`;
  await cluster.deploy(tenant, 'counter', `
    let calls = 0;
    export default { fetch() { return new Response(String(++calls)); } };
  `);
  const call = () => request(url, '/' + workerId);
  const first = await call();
  assert.equal(first.status, 200);
  const second = await call();
  assert.deepEqual(second, { status: 200, text: String(Number(first.text) + 1) });
  const starts = await eventually('the owner exited and the evaluated isolate stayed warm', async () => {
    const { lifecycle } = (await ordinary(cluster)).child;
    assert.equal(lifecycle.copyThreads, 0);
    assert.ok(lifecycle.residentWorkers.some(copy => copy.workerId === workerId));
    return lifecycle.copyThreadStarts;
  }, { timeout: 5000, interval: 50 });
  assert.deepEqual(await call(), { status: 200, text: String(Number(second.text) + 1) });
  await eventually('the new owner start appears in the node lifecycle snapshot', async () => {
    assert.equal((await ordinary(cluster)).child.lifecycle.copyThreadStarts, starts + 1);
  }, { timeout: 5000, interval: 50 });
}

export async function statelessWaits(cluster) {
  const url = cluster.urls[cluster.nodes[0]];
  const tenant = await cluster.tenant(statelessOrigin.tenant);
  const path = `/${tenant.name}/worker`;
  await cluster.deploy(tenant, 'worker', `export default { async fetch(request) {
    const action = new URL(request.url).searchParams.get('action');
    if (action === 'slow') return new Response(await (await fetch('http://budget-origin:8080/')).text());
    if (action === 'sse') {
      return new Response(new ReadableStream({
        start(controller) {
          controller.enqueue(new TextEncoder().encode('data: ready\\n\\n'));
        },
        async pull(controller) {
          await scheduler.wait(3000);
          controller.close();
        },
      }), { headers: { 'content-type': 'text/event-stream' } });
    }
    return new Response('ready');
  } };`);
  await cluster.deploy(tenant, 'other', 'export default { fetch() { return new Response("other"); } };');
  const sameTenant = path.slice(1);
  const assertWaiting = async count => eventually(`${count} waiting calls share one copy`, async () => {
    const { child } = await ordinary(cluster);
    const copies = child.lifecycle.residentWorkers.filter(copy => copy.workerId === sameTenant && copy.active > 0);
    assert.equal(copies.length, 1);
    assert.ok(copies[0].active >= count);
  }, { timeout: 1500, interval: 40 });
  const replies = [];
  const abort = new AbortController();
  const readers = [];
  try {
    for (let i = 0; i < 2; ++i) {
      const response = await fetch(url + path + '?action=sse', { signal: abort.signal });
      assert.equal(response.status, 200);
      const reader = response.body.getReader();
      readers.push(reader);
      assert.match(new TextDecoder().decode((await reader.read()).value), /data: ready/);
    }
    await assertWaiting(2);
    assert.deepEqual(await request(url, path), { status: 200, text: 'ready' });
    assert.deepEqual(await request(url, `/${tenant.name}/other`), { status: 200, text: 'other' });
    await Promise.all(readers.map(async reader => assert.equal((await reader.read()).done, true)));
    for (let i = 0; i < 2; ++i) replies.push(request(url, path + '?action=slow'));
    await assertWaiting(2);
    assert.deepEqual(await request(url, path), { status: 200, text: 'ready' });
    assert.deepEqual(await request(url, `/${tenant.name}/other`), { status: 200, text: 'other' });
    for (const reply of await Promise.all(replies)) assert.deepEqual(reply, { status: 200, text: 'origin' });
  } finally {
    abort.abort();
    await Promise.allSettled(replies);
  }
}

export async function statelessRotation(cluster) {
  const url = cluster.urls[cluster.nodes[0]];
  const tenant = await cluster.tenant('stateless-rotation');
  const path = `/${tenant.name}/worker`;
  await cluster.deploy(tenant, 'worker', 'export default { fetch() { return new Response("ready"); } };');
  const { child: initial } = await ordinary(cluster);
  for (let n = 0; n < 2; ++n) {
    await eventually('quiet process has released its copy threads', async () => {
      const { child } = await ordinary(cluster);
      assert.equal(child.lifecycle.copyThreads, 0);
    });
    assert.deepEqual(await request(url, path), { status: 200, text: 'ready' });
    if ((await ordinary(cluster)).child.generation !== initial.generation) break;
  }
  await eventually('copy-thread counter requested and completed a rotation', async () => {
    const { child, rotation } = await ordinary(cluster);
    assert.ok(child.generation > initial.generation);
    assert.ok(rotation.requestedByReason['thread-starts'] >= 1);
  });
  assert.deepEqual(await request(url, path), { status: 200, text: 'ready' });
}
