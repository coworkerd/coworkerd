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
      export default {
        async fetch(request) {
          if (request.method === 'POST') return new Response(await request.text());
          const url = new URL(request.url);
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
}
