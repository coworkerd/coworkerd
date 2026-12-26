import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { eventually } from './cluster.mjs';

export async function acceptingAssets(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('accepting-assets');
  const worker = `${tenant.name}/site`;
  const parent = `${tenant.name}/caller`;
  const root = cluster.urls[node];
  const publicBytes = 'public asset\n';
  const bindingBytes = 'binding asset\n';
  const coldBytes = 'cold asset reads while CONTROL is paused\n';
  const etag = `"${createHash('sha256').update(publicBytes).digest('hex')}"`;

  await cluster.deploy(tenant, 'site', `
    import { WorkerEntrypoint } from 'cloudflare:workers';
    export default class extends WorkerEntrypoint {
      fetch(request) {
        const path = new URL(request.url).pathname;
        if (path.endsWith('/from-assets')) return this.env.ASSETS.fetch('https://asset.test/binding.txt');
        return new Response('worker:' + path);
      }
      echo(value) { return 'worker:' + value; }
    }
  `, {
    wrangler: { assets: { directory: './assets', binding: 'ASSETS' } },
    files: {
      [`assets/${worker}/public.txt`]: publicBytes,
      [`assets/${worker}/cold.txt`]: coldBytes,
      'assets/binding.txt': bindingBytes,
    },
  });
  await cluster.deploy(tenant, 'caller', `export default { async fetch(request, env) {
    const path = new URL(request.url).pathname;
    if (path.endsWith('/rpc')) return new Response(await env.SITE.echo('method'));
    const file = path.endsWith('/hit') ? 'binding.txt' : 'missing';
    return env.SITE.fetch('https://asset.test/' + file);
  } };`, { wrangler: { services: [{ binding: 'SITE', service: 'site' }] } });

  let before;
  await eventually('both active routing entries were installed', async () => {
    const state = await cluster.state(node);
    assert.equal(state.deployment.activeVersions[worker]?.versionId, 'v1');
    assert.equal(state.deployment.activeVersions[parent]?.versionId, 'v1');
    before = Math.max(0, ...state.executions.map(row => row.sequence));
  });

  function call(path, { timeout = 15000, ...options } = {}) {
    return fetch(root + path, {
      ...options, signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(timeout)]),
    });
  }
  function owner(response) {
    const value = response.headers.get('x-coworkerd-forwarding-loop');
    assert.match(value ?? '', /^[01]$/);
    return Number(value) + 1;
  }
  async function matches(response, expected) {
    assert.equal(response.status, 200, await response.clone().text());
    const loop = owner(response);
    assert.equal(await response.text(), expected);
    return loop;
  }

  const publicPath = `/${worker}/public.txt`;
  const hit = await call(publicPath);
  assert.match(hit.headers.get('content-type') ?? '', /^text\/plain\b/);
  assert.equal(hit.headers.get('etag'), etag);
  assert.equal(hit.headers.get('cache-control'), 'public, max-age=0, must-revalidate');
  await matches(hit, publicBytes);
  const head = await call(publicPath, { method: 'HEAD' });
  assert.equal(head.headers.get('content-length'), String(Buffer.byteLength(publicBytes)));
  assert.equal(head.headers.get('etag'), etag);
  await matches(head, '');
  const conditional = await call(publicPath, { headers: { 'if-none-match': `W/${etag}` } });
  assert.equal(conditional.status, 304);
  assert.equal(conditional.headers.get('etag'), etag);
  owner(conditional);
  assert.equal(await conditional.text(), '');

  const missOwner = await matches(await call(`/${worker}/missing`), `worker:/${worker}/missing`);
  const assetsOwner = await matches(await call(`/${worker}/from-assets`), bindingBytes);
  await matches(await call(`/${parent}/hit`), bindingBytes);
  const bindingOwner = await matches(await call(`/${parent}/miss`), 'worker:/missing');
  const rpcOwner = await matches(await call(`/${parent}/rpc`), 'worker:method');

  await eventually('asset requests share the Worker counters and admit only Worker routes', async () => {
    const state = await cluster.state(node);
    const executions = state.executions.filter(row => row.sequence > before && row.target === `${worker}@v1`);
    assert.deepEqual(executions.map(row => [row.kind, row.openAttempts?.length, row.openAttempts?.[0]?.nodeOwner]),
      [['ingress', 1, missOwner], ['ingress', 1, assetsOwner], ['binding', 1, bindingOwner], ['binding', 1, rpcOwner]]);
    const stats = state.assets[worker];
    assert.equal(stats.requests, 8);
    assert.equal(stats.hits, 5);
    assert.equal(stats.misses, 3);
    assert.equal(stats.notModified, 1);
    assert.equal(stats.toWorker, 3);
    assert.equal(stats.bytes, Buffer.byteLength(publicBytes) + 2 * Buffer.byteLength(bindingBytes));
    // HEAD and 304 need no bytes, and a second request finds the file on the disk.
    const { entries, fetchSucceeded, hits } = state.bundles.assets;
    assert.deepEqual({ entries, fetchSucceeded, hits }, { entries: 2, fetchSucceeded: 2, hits: 1 });
    for (const [source, wanted] of [['ingress', [5, 3, 2]], ['binding', [2, 1, 1]], ['assetsBinding', [1, 1, 0]]]) {
      const counters = stats.sources[source];
      assert.deepEqual([counters.requests, counters.hits, counters.toWorker], wanted);
    }
  });

  const gate = '/tmp/control-gate';
  const command = (...args) => cluster.compose(['exec', '-T', node, ...args]);
  await command('mkdir', '-p', gate);
  await command('rm', '-f', `${gate}/state`, `${gate}/release`);
  const pause = call('/__coworkerd/test-control-pause', {
    method: 'POST', headers: { authorization: `Bearer ${cluster.management}`, connection: 'close' }, timeout: 25000,
  });
  void pause.catch(() => {});
  try {
    await eventually('CONTROL is inside its synchronous gate', async () => {
      assert.equal(await command('cat', `${gate}/state`), 'paused');
    }, { timeout: 5000, interval: 25 });
    // No previous call used these bytes. The loop has to read and verify the
    // asset as well as send its HTTP response while CONTROL is still paused.
    await matches(await call(`/${worker}/cold.txt`, { headers: { connection: 'close' }, timeout: 5000 }), coldBytes);
    assert.equal(await command('cat', `${gate}/state`), 'paused');
  } finally {
    await command('touch', `${gate}/release`);
    assert.equal(await (await pause).text(), 'resumed\n');
  }
}
