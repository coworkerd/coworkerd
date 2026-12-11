import assert from 'node:assert/strict';
import { eventually } from './cluster.mjs';

// Product Gateway, real kernel and actual native receipts. A forwarding header
// alone only identifies the client socket, so compare it with the execution's
// independently reported nodeOwner for every upload/HEAD/GET. The kernel's
// execution owner uses a separate ID space and need not equal the node loop.
export async function acceptingNativeHttp(cluster, loops) {
  const node = cluster.nodes[0];
  const tenant = await cluster.tenant('accepting-native');
  const worker = `${tenant.name}/echo`;
  await cluster.deploy(tenant, 'echo', `export default { async fetch(request) {
    const text = request.method === 'POST' ? await request.text() : 'native-ready';
    return new Response(text);
  } };`);
  const url = cluster.urls[node] + '/' + worker;
  await eventually('the native HTTP route is published', async () => {
    const response = await fetch(url, { signal: cluster.signal, headers: { connection: 'close' } });
    assert.equal(response.status, 200);
    assert.equal(await response.text(), 'native-ready');
  });
  const seen = new Set();
  for (let round = 0; round < 32 && (round < 3 || seen.size < loops); ++round) {
    const before = (await cluster.state(node)).executions.reduce((n, row) => Math.max(n, row.sequence), 0);
    const method = ['POST', 'HEAD', 'GET'][round % 3];
    const text = method === 'POST' ? 'payload-'.repeat(8192) : 'native-ready';
    const response = await fetch(url, { method, ...(method === 'POST' && { body: text }),
      headers: { connection: 'close' }, signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]) });
    assert.equal(response.status, 200);
    const rawLoop = response.headers.get('x-coworkerd-forwarding-loop');
    assert.match(rawLoop ?? '', /^\d+$/);
    const loop = Number(rawLoop);
    assert.ok(loop >= 0 && loop < loops);
    assert.equal(await response.text(), method === 'HEAD' ? '' : text);
    await eventually('the exact HTTP execution reports its accepting owner and returns admission', async () => {
      const state = await cluster.state(node);
      const rows = state.executions.filter(row => row.sequence > before && row.target === `${worker}@v1`);
      assert.equal(rows.length, 1, JSON.stringify(rows));
      assert.equal(rows[0].openAttempts?.length, 1, JSON.stringify(rows));
      const [attempt] = rows[0].openAttempts;
      assert.equal(attempt.outcome, 'prepared', JSON.stringify(rows));
      assert.equal(attempt.nodeOwner, loop + 1, 'confirmed native nodeOwner must name the accepting loop, not CONTROL owner0');
      assert.ok(attempt.owner > 0 && attempt.ownerIncarnation > 0 && attempt.session > 0,
        'the independently assigned kernel execution owner/session must also be present');
      assert.equal(rows[0].httpStatus, 200);
      assert.equal(rows[0].resultUncertain, false);
      assert.equal(state.placement.inFlight.roots, 0);
      assert.equal(state.drain.inFlightNow.ingress, 0);
    });
    seen.add(loop);
  }
  assert.equal(seen.size, loops, `exercised accepting loops: ${[...seen]}`);
}
