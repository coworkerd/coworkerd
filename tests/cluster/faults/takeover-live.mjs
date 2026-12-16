// Run explicitly with the development build's coworkerd-data-ox-keys.
// node tests/cluster/faults/takeover-live.mjs <kernel> two|both|missing|four|sole|isolated
import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { eventually, json, request } from '../cluster.mjs';
import { withBarriers } from './barriers.mjs';
import { fixtureProcesses } from './register.mjs';
import { oxKeys } from './ox.mjs';
import { checkPublishedRoot } from './takeover-publish.mjs';
import { isolateReturn } from './takeover-isolated.mjs';
import { peerLinkOptions } from './peer-link.mjs';
import { checkReturn } from './takeover-return.mjs';
import { readTerms } from './takeover-terms.mjs';

const source = `import { DurableObject } from 'cloudflare:workers';
export class Root extends DurableObject {
  async fetch(req) {
    const store = this.ctx.storage;
    if (req.method === 'POST') await store.put('value', await req.json());
    return Response.json({ id: this.ctx.id.toString(), value: await store.get('value') });
  }
}
export default { fetch(req, env) { return env.DB.getByName('sole').fetch(req); } };`;

async function place(cluster) {
  const tenant = await cluster.tenant('takeover');
  await cluster.deploy(tenant, 'probe', source, { wrangler: {
    durable_objects: { bindings: [{ name: 'DB', class_name: 'Root' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Root'] }],
  } });
  const { namespaceId, shards } = await cluster.api(tenant.path + '/workers/probe/namespaces/Root',
    { token: tenant.token });
  assert.match(namespaceId, /^[a-f0-9]{64}$/);
  const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('namesole').digest();
  const shard = Number(id.readBigUInt64BE() % BigInt(shards));
  const score = node => createHash('sha256').update(namespaceId + '/' + shard + '\0' + node).digest().readBigUInt64BE();
  const order = [...cluster.nodes].sort((a, b) => score(a) > score(b) ? -1 :
    score(a) < score(b) ? 1 : a.localeCompare(b));
  return { order, namespaceId, shard, object: id.toString('hex') };
}

async function stop(barriers, node, operation, position, detail) {
  const step = barriers.step(node, operation, position, 1);
  const gate = barriers.hold(step);
  const reach = barriers.reach(step, detail);
  await gate.reached;
  try {
    await gate.stop('kill');
  } finally {
    gate.release();
    await reach;
  }
  return gate;
}

async function active(cluster, node, expected) {
  return eventually('active members on ' + node, async () => {
    const { membership } = await cluster.state(node);
    assert.equal(membership.selfExpired, false);
    assert.equal(membership.leaseStatus, 'active');
    const members = membership.members.filter(m => m.state === 'active' && m.durableProcesses > 0);
    assert.deepEqual(members.map(m => m.nodeId).sort(), [...expected].sort());
    const self = members.find(m => m.nodeId === node);
    assert.equal(self.epoch, membership.epoch);
    return { nodeId: node, epoch: self.epoch };
  }, { timeout: 50000, interval: 500 });
}

async function fence(cluster, node, term) {
  const name = [term.namespaceId, term.shard, 1, term.number].join('-') + '.fence';
  const text = 'COWPAR01\n' + name + '\n';
  const expected = Buffer.concat([Buffer.from(text), createHash('sha256').update(text).digest()]);
  const bytes = await cluster.compose(['exec', '-T', node, 'base64', '-w0',
    '/var/lib/coworkerd/partner-records/' + name]);
  return { node, fenced: Buffer.from(bytes, 'base64').equals(expected) };
}

async function run(cluster, barriers, mode) {
  const { order, namespaceId, shard, object } = await place(cluster);
  const [first, next, other, fourth] = order;
  const missing = mode === 'missing' || mode === 'four';
  const isolated = mode === 'isolated' && await isolateReturn(cluster, barriers, first, next);
  const initial = mode === 'sole' || isolated ? [first] : mode === 'two' ? [first, next] : order;
  const survivors = mode === 'two' ? [next] : [next, other];
  const position = namespaceId + '/' + shard + '/1';
  async function call(node, action, body, attempt = 1) {
    const result = await request(cluster.urls[node], '/takeover/probe', {
      ...(body !== undefined && { method: 'POST', body }), timeout: 20000,
    });
    barriers.clientResult(barriers.step(node, action, position, attempt), result);
    return result;
  }
  async function snapshot(label) {
    const snap = JSON.parse(await cluster.compose(['exec', '-T', 'takeover-store', 'node',
      '/takeover-store.mjs', 'snapshot']));
    const terms = readTerms(snap.entries);
    barriers.observe(barriers.step('storage', label, position, 1), { terms, keys: snap.keys });
    return snap;
  }

  // Deploy with every service running. Remove any extra members before
  // the namespace receives its first request.
  const parser = join(process.env.COWORKERD_CLUSTER_BIN_DIR ?? 'build', 'coworkerd-data-ox-keys');
  if (initial.length < 3) await stop(barriers, other, 'before-first-use', position, {});
  const standby = initial.length === 1 && await stop(barriers, next, 'before-first-use', position, {});
  const owner = await active(cluster, first, initial);
  const value = randomUUID();
  const confirmed = await call(first, 'confirmed', value);
  assert.deepEqual(json(confirmed, 200, 'original write'), { id: object, value });
  // With no partners, stop immediately after confirmation. A pre-existing
  // upload cannot prove that the returning node settled the retained log.
  const original = standby && await stop(barriers, first, 'after-confirmation', position, { owner, object });
  const before = await snapshot('before-takeover');
  const [old, extra] = readTerms(before.entries);
  assert.ok(old && !extra && old.start === 'open' && !old.released);
  assert.equal(old.owner, owner.nodeId);
  assert.equal(old.nodeEpoch, owner.epoch);
  assert.equal(old.shard, shard);
  assert.equal(old.namespaceId, namespaceId);
  assert.deepEqual([...old.partners].sort(), initial.slice(1).sort());
  if (standby) await standby.restore();
  else await stop(barriers, first, 'after-confirmation', position, { owner, old });
  // For P=3,Q=2 one of the original partners remains absent even
  // after the second answer becomes available.
  if (fourth) await stop(barriers, fourth, 'absent-through-open', position, { old });
  const gate = original || (missing && await stop(barriers, other, 'before-takeover', position, { old }));
  const successor = await active(cluster, next, gate ? [next] : survivors);
  let pending;
  if (gate) {
    const rejected = await call(next, 'blocked-write', randomUUID());
    const waiting = await snapshot('blocked');
    const history = readTerms(waiting.entries);
    assert.equal(history.length, 2);
    assert.deepEqual(history[0], old);
    assert.equal(history[1].owner, next);
    assert.equal(history[1].nodeEpoch, successor.epoch);
    assert.equal(history[1].start, undefined);
    assert.equal(history[1].released, false);
    assert.equal(json(rejected, 503, 'blocked write').code, 'DO_SHARD_WAITING');
    const read = await call(next, 'blocked-read');
    assert.equal(json(read, 503, 'blocked read').code, 'DO_SHARD_WAITING');
    const held = await snapshot('before-return');
    pending = held.entries;
    assert.deepEqual(pending, waiting.entries, 'changed the pending term on retry');
    if (original) {
      assert.deepEqual(history[1].partners, []);
      for (const entry of before.entries) {
        assert.deepEqual(pending.find(row => row.key === entry.key), entry, 'changed the original term');
      }
      const files = snap => snap.keys.filter(key => key.includes('/objects/'));
      assert.deepEqual(files(waiting), files(before));
      assert.deepEqual(files(held), files(before));
      assert.ok(!held.traffic.events.some(e => e.start > before.traffic.seq && e.key.includes('/objects/') &&
        ['PUT', 'POST', 'DELETE'].includes(e.method)), 'object mutation while waiting');
      await original.restore();
      const returned = await active(cluster, first, [first, next]);
      assert.deepEqual(await active(cluster, next, [first, next]), successor);
      const baseline = isolated && await isolated.baseline(returned, successor);
      // Read only the old release key. No object request drives the return.
      const key = before.entries.find(row => row.key.endsWith('/0000000000000001')).key + '.released';
      let release;
      for (let attempt = 1; attempt <= 60; ++attempt) {
        release = JSON.parse(await cluster.compose(['exec', '-T', 'takeover-store', 'node',
          '/takeover-store.mjs', 'snapshot', key]));
        if (release) break;
        await delay(1000, undefined, { signal: barriers.signal });
      }
      assert.equal(release?.key, key, 'missing release for the original OPEN');
      assert.deepEqual(readTerms([...pending, release]), [{ ...old, released: true }, history[1]]);
      barriers.observe(barriers.step('storage', 'released', position, 1), { returned, key });
      const recovered = await call(next, 'successor-read');
      assert.deepEqual(json(recovered, 200, 'first read after release'), { id: object, value });
      const after = await snapshot('after-read');
      const parsed = await oxKeys(parser, after.keys, { signal: barriers.signal });
      checkReturn({ pending: held, returned, release, after, parsed, object });
      console.log('Sole return', { shard, owner, successor, returned, key });
      if (isolated) {
        await isolated.confirm(baseline, call);
        return () => isolated.restored({ id: object, value });
      }
      return;
    }
    await gate.restore();
    await active(cluster, other, [next, other]);
    assert.deepEqual(await active(cluster, next, [next, other]), successor);
  } else if (mode === 'both') {
    await active(cluster, other, survivors);
  }
  let recovered = await call(next, 'successor-read');
  if (gate) {
    // Mutual membership can precede a usable data session. Only retry
    // a named wait on this read. Never retry either write.
    for (let attempt = 2; recovered.status === 503 && attempt <= 31; ++attempt) {
      assert.equal(json(recovered, 503, 'pending finish').code, 'DO_SHARD_WAITING');
      await delay(1000, undefined, { signal: barriers.signal });
      recovered = await call(next, 'successor-read', undefined, attempt);
    }
  }
  const after = await snapshot('after-read');
  if (pending) {
    const start = pending.find(row => row.key.endsWith('/0000000000000002')).key + '.start';
    assert.deepEqual(after.entries.filter(row => row.key !== start), pending, 'replaced the waiting proposal');
  }
  const journals = await Promise.all(survivors.map(node => fence(cluster, node, old)));
  const parsed = await oxKeys(parser, after.keys, { signal: barriers.signal });
  checkPublishedRoot({ before, after, parsed, owner, successor, confirmed, recovered, journals,
    members: initial.length, absent: fourth });
  console.log('Takeover', { shard, owner, successor, journals });
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const { runSuite } = await import('../run.mjs');
  const [kernel, mode] = process.argv.slice(2);
  assert.ok(kernel && ['two', 'both', 'missing', 'four', 'sole', 'isolated'].includes(mode), 'expected kernel directory and case');
  const name = 'takeover-' + mode;
  const probe = async cluster => {
    const restored = await withBarriers(name, b => run(cluster, b, mode),
      { signal: cluster.signal, processes: fixtureProcesses(cluster) });
    if (restored) await restored();
  };
  const overlay = mode === 'isolated' ? './takeover-isolated.yml' : './takeover-store.yml';
  const options = {
    fourNodes: mode === 'four',
    nodeComposeResources: { cpus: 2 },
    membership: { ttlSeconds: 6, heartbeatIntervalMs: 1000, livenessGraceMs: 3000, listIntervalMs: 200 },
    composeOverlay: fileURLToPath(new URL(overlay, import.meta.url)),
    configureNode: node => ({ ...(mode === 'isolated' && peerLinkOptions().configureNode(node)),
      storage: { endpoint: 'http://takeover-store:' + (8334 + Number(node.at(-1))),
      credentialsFile: '/var/lib/coworkerd-secrets/server.json' } }),
  };
  process.exitCode = await runSuite([[name, probe]], kernel, new AbortController().signal, options);
}
