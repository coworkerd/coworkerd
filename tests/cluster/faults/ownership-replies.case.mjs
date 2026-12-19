import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { eventually, json, request } from '../cluster.mjs';
import { historyOf, readChains, termName } from './ownership-chain.mjs';
import { deploy, place } from './takeover-live.mjs';
import lookup from './owner-lookup.case.mjs';

export function checkRetry({ entries, traffic }, key, node, fault) {
  const rule = key.endsWith('.end') ? 'E5' : 'T4';
  const label = rule + ': ' + key;
  const body = entries.find(e => e.key === key)?.body;
  assert.ok(body, label + ' missing winner');
  const wanted = createHash('sha256').update(body).digest('hex');
  const requests = traffic.events.filter(e => e.key === key && e.node === node);
  const writes = requests.filter(e => e.method === 'PUT');
  const [initial, resend] = writes;
  assert.equal(initial?.fault, fault, label + ' fault not exercised');
  assert.equal(initial.status, 200, label + ' first create did not land');
  for (const put of writes) {
    assert.ok(put.conditional, label + ' unconditional create');
    assert.equal(put.digest, wanted, label + ' changed proposal');
  }
  assert.equal(writes.filter(e => e.status === 200).length, 1, label + ' multiple winners');
  if (fault === 'late') {
    assert.ok(resend && resend.start < initial.end, label + ' no overlapping retry');
    assert.ok(requests.some(e => e.method === 'GET' && e.status === 404 &&
      initial.lost < e.start && e.end < resend.start), label + ' did not read absence before resend');
  }
  assert.ok(requests.some(e => e.method === 'GET' && e.status === 200 &&
    e.start > initial.lost && e.digest === wanted), label + ' never read back the winner');
}

async function run(cluster, barriers) {
  const hosts = cluster.nodes.slice(0, 2);
  const root = place(await deploy(cluster, 'replies'), 'one', hosts);
  const [owner, successor] = root.order;
  const command = (...args) => cluster.compose(['exec', '-T', 'takeover-store', 'node',
    '/takeover-store.mjs', ...args]);
  async function ready(node, expected) {
    await eventually('S3: active members on ' + node, async () => {
      const { membership } = await cluster.state(node);
      assert.equal(membership.leaseStatus, 'active');
      assert.deepEqual(membership.members.filter(m => m.state === 'active' && m.durableProcesses > 0)
        .map(m => m.nodeId).sort(), [...expected].sort());
    }, { timeout: 50000 });
  }
  async function read(node, stage, expected) {
    let attempt = 0;
    const result = await eventually(stage, async () => {
      const reply = await request(cluster.urls[node], root.route, { timeout: 20000 });
      barriers.clientResult(barriers.step(node, 'client', stage, ++attempt), reply);
      assert.notEqual(reply.status, 503, 'owner is not ready');
      return reply;
    }, { timeout: 45000 });
    assert.deepEqual(json(result, 200, stage), { id: root.object, ...expected });
  }

  await ready(owner, hosts);
  await ready(successor, hosts);
  const one = termName(root, 1);
  const two = termName(root, 2);
  await command('arm', one, 'late');
  await read(owner, 'T4 late create', {});
  const write = await request(cluster.urls[owner], root.route, { method: 'POST', body: root.value, timeout: 20000 });
  barriers.clientResult(barriers.step(owner, 'client', 'write', 1), write);
  assert.deepEqual(json(write, 200, 'T4 write'), { id: root.object, value: root.value });
  await command('arm', one + '.end', 'lost');
  await command('arm', two, 'lost');
  await cluster.compose(['stop', '--timeout', '45', owner], { timeout: 70000 });
  await ready(successor, [successor]);
  try {
    await read(successor, 'E5/T4 after lost replies', { value: root.value });
  } catch (error) {
    const { events } = JSON.parse(await command('trace'));
    const shardEvents = events.filter(e => e.key.startsWith(one.slice(0, -8)));
    const writes = shardEvents.filter(e => e.method === 'PUT').slice(-8);
    const recent = shardEvents.slice(-8);
    throw new Error(error.message + ' ownership trace ' + JSON.stringify({ writes, recent }), { cause: error });
  }

  const snap = JSON.parse(await command('snapshot'));
  const chain = historyOf(readChains(snap.entries), root);
  assert.equal(chain.length, 2, 'T4: spurious new term after read-back');
  assert.equal(chain[0].record.nodeId, owner, 'T4: wrong first owner');
  assert.equal(chain[0].end?.kind, 'released', 'E5: lost release');
  assert.equal(chain[1].record.nodeId, successor, 'S2: wrong successor');
  assert.equal(chain[1].end, undefined, 'T4: winner stepped back');
  checkRetry(snap, one, owner, 'late');
  checkRetry(snap, one + '.end', owner, 'lost');
  checkRetry(snap, two, successor, 'lost');
}

export default { name: 'ownership-replies', options: lookup.options, run, timeoutMs: 180000 };
