import assert from 'node:assert/strict';
import { eventually, json, request } from './cluster.mjs';

async function* events(stream) {
  let pending = '';
  for await (const chunk of stream.pipeThrough(new TextDecoderStream())) {
    pending += chunk;
    while (pending.includes('\n\n')) {
      const end = pending.indexOf('\n\n');
      const block = pending.slice(0, end);
      pending = pending.slice(end + 2);
      const line = block.split('\n').find(line => line.startsWith('data: '));
      if (line) yield JSON.parse(line.slice(6));
    }
  }
}

// Exercise collect() with a live per-node cursor while one member leaves
// and restarts with its original data volume.
export async function workerHistory(cluster) {
  const tenant = await cluster.tenant('retained-logs');
  const worker = tenant.name + '/writer';
  const route = tenant.path + '/workers/writer/logs';
  const [first, second] = cluster.nodes;
  const source = `export default { fetch(request) {
    console.log(new URL(request.url).pathname.split('/').at(-1));
    return new Response('logged');
  } };`;
  for (const name of ['writer', 'other']) await cluster.deploy(tenant, name, source);
  const emit = async (node, name, message) => {
    const reply = await request(cluster.urls[node], '/' + tenant.name + '/' + name + '/' + message);
    assert.deepEqual(reply, { status: 200, text: 'logged' });
  };
  const direct = async (node, query = '') => json(await request(cluster.urls[node],
    '/__coworkerd/logs?worker=' + worker + query, { token: cluster.management }), 200, 'node history');
  const snapshot = async (node, messages) => eventually('attributed history on ' + node, async () => {
    const reply = await direct(node);
    assert.deepEqual(reply.lines.map(line => line.message), messages);
    for (const line of reply.lines) assert.equal(line.workerId, worker);
    return reply;
  });
  await emit(first, 'writer', 'one');
  await emit(second, 'writer', 'two');
  await emit(first, 'writer', 'three');
  await emit(first, 'other', 'sibling');
  await eventually('the sibling has advanced the tenant cursor', async () => {
    const sibling = json(await request(cluster.urls[first], '/__coworkerd/logs?worker=' + tenant.name + '/other',
      { token: cluster.management }), 200, 'sibling');
    assert.deepEqual(sibling.lines.map(line => line.message), ['sibling']);
  });
  const before = await snapshot(first, ['one', 'three']);
  const other = await snapshot(second, ['two']);
  const expected = [before, other].flatMap(node => node.lines.map(line => ({ ...line, nodeId: node.nodeId })))
    .sort((a, b) => a.atUnixMs - b.atUnixMs || a.nodeId.localeCompare(b.nodeId) || a.seq - b.seq).slice(-2);
  const latest = await cluster.api(route + '?limit=2', { token: tenant.token });
  assert.deepEqual(latest.lines, expected);

  const cancel = new AbortController();
  const response = await fetch(cluster.urls.apiserver + route + '?limit=2&follow=1', {
    headers: { authorization: 'Bearer ' + tenant.token },
    signal: AbortSignal.any([cancel.signal, AbortSignal.timeout(90000)]),
  });
  try {
    assert.equal(response.status, 200);
    const follow = events(response.body);
    const next = async () => (await follow.next()).value;
    const nodes = await next();
    assert.equal(nodes.find(row => row.nodeId === first).next, before.next);
    for (const line of expected) assert.deepEqual(await next(), line);
    await cluster.compose(['stop', '--timeout', '10', first]);
    await emit(second, 'writer', 'while-away');
    const live = await snapshot(second, ['two', 'while-away']);
    assert.deepEqual(await next(), { ...live.lines.at(-1), nodeId: second });
    await cluster.compose(['start', first]);
    await cluster.refreshUrl(first);
    const after = await snapshot(first, ['one', 'three']);
    assert.equal(after.epoch, before.epoch);
    assert.equal(after.next, before.next);
    assert.deepEqual(after.lines, before.lines);
    assert.equal(after.keptLines, 0);
    assert.deepEqual((await direct(first, '&after=' + before.next)).lines, []);
    await eventually('the returning node serves the deployed version', async () => {
      const state = await cluster.state(first);
      assert.equal(String(state.storage.appliedTenantsRevision), String((await cluster.api('/v1/status')).storage.tenantsRevision));
    });
    await emit(first, 'writer', 'after-restart');
    const saved = await snapshot(first, ['one', 'three', 'after-restart']);
    assert.ok(saved.lines.at(-1).seq > before.next);
    assert.deepEqual((await direct(first, '&after=' + before.next + '&limit=1')).lines,
      saved.lines.slice(-1));
    assert.deepEqual(await next(), { ...saved.lines.at(-1), nodeId: first });
  } finally {
    cancel.abort();
  }
}
