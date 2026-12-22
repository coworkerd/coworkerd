import assert from 'node:assert/strict';
import { eventually, json, request } from '../cluster.mjs';
import lookup from './owner-lookup.case.mjs';
import { historyOf, readChains } from './ownership-chain.mjs';
import { coldFacetWorker } from './ox-facets.mjs';
import { active, place, stop } from './takeover-live.mjs';

async function run(cluster, barriers) {
  assert.equal(cluster.nodes.length, 1);
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('facet-return');
  const change = await cluster.deploy(tenant, 'probe', coldFacetWorker, { wrangler: {
    durable_objects: { bindings: [{ name: 'NOTES', class_name: 'Note' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Note'] }],
  } });
  await cluster.waitForChange(tenant.path, change);
  const { namespaceId, shards } = await cluster.api(tenant.path + '/workers/probe/namespaces/Note',
    { token: tenant.token });
  const root = place({ name: tenant.name, namespaceId, shards }, 'drop', [node]);
  const prefix = 'do/' + namespaceId + '/objects/' + root.object + '/';
  const mark = prefix + 'facets/00000001.deleted';
  const old = prefix + '00000001/';
  const command = (...args) => cluster.compose(['exec', '-T', 'takeover-store', 'node',
    '/takeover-store.mjs', ...args]);
  const snapshot = async () => JSON.parse(await command('snapshot'));
  const call = action => request(cluster.urls[node], '/' + tenant.name + '/probe/drop/' + action,
    { method: 'POST', timeout: 30000 });

  const initial = await active(cluster, node, [node]);
  assert.deepEqual(json(await call('seed'), 200, 'seed both facets').values, ['root', 'left', 'right']);

  // Let the permanent mark reach the bucket. Hold its reply and every
  // exact read-back so confirmFacetMarker cannot reach local settlement.
  await command('arm', mark, 'landed');
  const deletion = call('delete').catch(() => null);
  const held = await eventually('permanent facet mark stored with reply held', async () => {
    const { events } = JSON.parse(await command('trace'));
    const put = events.find(e => e.node === node && e.key === mark && e.held);
    assert.ok(put);
    return put;
  });
  assert.equal(held.status, 200);
  assert.equal(held.conditional, true);
  const gate = await stop(barriers, node, 'facet-mark', mark, held);
  await command('arm', mark, 'resume');
  await deletion;

  // Inspect the bucket independently while the only node is down.
  const before = await snapshot();
  const chain = historyOf(readChains(before.entries), root);
  assert.equal(chain.length, 1);
  assert.deepEqual(chain[0].record.partners, []);
  assert.equal(chain[0].record.nodeEpoch, initial.epoch);
  assert.equal(chain[0].end, undefined);
  const keys = before.entries.map(e => e.key);
  assert.ok(keys.includes(mark), 'missing permanent mark');
  assert.ok(keys.includes(prefix + 'facets/00000001.delete-00000001'), 'missing first-term deletion request');
  assert.ok(keys.some(key => key.startsWith(old + 'cut-')), 'left facet never opened');
  // Stopping the writer drains its log before the delete request. Only the
  // local deletion settlement is missing when the mark lands.
  const oldFiles = entries => entries.filter(e => e.key.startsWith(old) && e.key.endsWith('.ltx'));
  const published = oldFiles(before.entries);
  assert.ok(published.length, 'missing drained facet log');
  assert.ok(before.traffic.events.some(e => e.method === 'PUT' && e.status === 200 && e.end < held.start &&
    published.some(file => file.key === e.key)), 'missing publication before the mark');

  await gate.restore();
  const current = await active(cluster, node, [node]);
  assert.ok(BigInt(current.epoch) > BigInt(initial.epoch));
  // The worker writes "fresh" only if reusing the name returned an empty database.
  const reply = await call('reopen');
  if (reply.status !== 200) {
    const { events } = JSON.parse(await command('trace'));
    barriers.observe(barriers.step(node, 'return', mark, 1),
      events.filter(e => e.start > before.traffic.seq && (e.key.startsWith(old) || e.key === mark)));
  }
  assert.deepEqual(json(reply, 200, 'return after deletion').values, ['root', null, 'right']);
  assert.deepEqual(json(await call('read'), 200, 'read replacement').values, ['root', 'fresh', 'right']);
  const after = await snapshot();
  const history = historyOf(readChains(after.entries), root);
  assert.equal(history.length, 2);
  assert.equal(history[0].end?.kind, 'continued');
  assert.equal(history[1].record.nodeEpoch, current.epoch);
  assert.equal(history[1].end, undefined);
  assert.ok(after.entries.some(e => e.key === mark));
  const replacement = after.entries.find(e => e.key === prefix + 'facets/00000003');
  assert.ok(replacement, 'no new facet number');
  assert.equal(JSON.parse(replacement.body).name, 'left');
  assert.deepEqual(oldFiles(after.entries), published, 'deleted facet history changed');
  assert.deepEqual(after.traffic.events.filter(e => e.start > held.end &&
    e.key.startsWith(old) && ['PUT', 'POST'].includes(e.method)), [], 'republished deleted facet');
}

export default {
  name: 'writer-facet-deletion-return',
  options: { ...lookup.options, singleNode: true },
  run,
};
