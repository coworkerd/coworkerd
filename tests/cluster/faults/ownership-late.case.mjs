import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { eventually, json, request } from '../cluster.mjs';
import { historyOf, readChains, termName } from './ownership-chain.mjs';
import { active, deploy, place, stop } from './takeover-live.mjs';
import lookup from './owner-lookup.case.mjs';

async function run(cluster, barriers) {
  const hosts = cluster.nodes.slice(0, 2);
  const command = (...args) => cluster.compose(['exec', '-T', 'takeover-store', 'node',
    '/takeover-store.mjs', ...args]);
  const snapshot = async () => JSON.parse(await command('snapshot'));
  for (const mode of ['abandoned', 'membership']) {
    const root = place(await deploy(cluster, 'late-' + mode), mode, hosts);
    const [owner, partner] = root.order;
    const key = termName(root, 1);
    const original = await active(cluster, owner, hosts);
    await active(cluster, partner, hosts);
    await command('arm', key, 'defer');
    const read = node => request(cluster.urls[node], root.route, { timeout: 20000 });
    const refused = await read(owner);
    barriers.clientResult(barriers.step(owner, 'client', mode, 1), refused);
    assert.equal(refused.status, 503, 'T4: served without winning');
    const empty = await snapshot();
    const attempts = snap => snap.traffic.events.filter(e => e.key === key && e.method === 'PUT');
    const [first] = attempts(empty);
    assert.equal(first?.fault, 'defer');
    assert.ok(empty.traffic.events.some(e => e.node === owner && e.method === 'GET' &&
      e.key === key && e.status === 404 && e.start > first.lost), 'T4: no negative read-back');
    assert.ok(!empty.entries.some(e => e.key === key));
    const serve = node => eventually('T4 serving after ' + mode, async () => {
      const response = await read(node);
      assert.notEqual(response.status, 503);
      return response;
    }, { timeout: 50000 });
    if (mode === 'abandoned') {
      const gate = await stop(barriers, owner, 'late', mode, { key });
      await active(cluster, partner, [partner]);
      await command('arm', key, 'deliver');
      const landed = await snapshot();
      assert.ok(attempts(landed)[0].end > empty.traffic.seq);
      assert.equal(attempts(landed)[0].status, 200);
      assert.ok(!attempts(landed).some(e => e.competitor));
      assert.deepEqual(json(await serve(partner), 200, mode), { id: root.object });
      await gate.restore();
      const resumed = await active(cluster, owner, hosts);
      assert.ok(BigInt(resumed.epoch) > BigInt(original.epoch));
    } else {
      await cluster.compose(['stop', '--timeout', '45', partner], { timeout: 70000 });
      const changed = await active(cluster, owner, [owner]);
      assert.equal(changed.epoch, original.epoch);
      const boundary = (await snapshot()).traffic.seq;
      await command('arm', key, 'retry');
      const retried = await serve(owner);
      assert.deepEqual(json(retried, 200, mode), { id: root.object });
      await command('arm', key, 'deliver');
      const writes = attempts(await snapshot());
      assert.ok(writes.some(e => e.start > boundary && e.status === 200 && e.node === owner));
      assert.equal(writes[0].status, 412);
    }
    const final = await snapshot();
    const bytes = final.entries.find(e => e.key === key).body;
    assert.equal(createHash('sha256').update(bytes).digest('hex'), first.digest);
    for (const put of attempts(final)) {
      assert.ok(put.conditional);
      if (put.node === owner) assert.equal(put.digest, first.digest, 'T4: changed proposal');
    }
    const chain = historyOf(readChains(final.entries), root);
    assert.deepEqual(chain[0].record.partners, [partner]);
    assert.equal(chain[0].record.nodeEpoch, original.epoch);
    if (mode === 'abandoned') {
      assert.equal(chain[0].end.kind, 'taken');
      assert.equal(chain[1].record.nodeId, partner);
    }
  }
}

export default { name: 'ownership-late', options: lookup.options, run, timeoutMs: 300000 };
