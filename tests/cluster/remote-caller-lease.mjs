import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { writeFile, unlink } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, json, request } from './cluster.mjs';

function objectOn(nodes, namespaceId, shards, owner) {
  for (let i = 0; i < 128; ++i) {
    const name = 'record-' + i;
    const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(name).digest();
    const shard = Number(id.readBigUInt64BE() % BigInt(shards));
    const scores = nodes.map(node => ({ node, score: createHash('sha256')
      .update(`${namespaceId}/${shard}\0${node}`).digest().readBigUInt64BE() }));
    scores.sort((a, b) => a.score > b.score ? -1 : a.score < b.score ? 1 : a.node.localeCompare(b.node));
    if (scores[0].node === owner) return { name, shard, owner };
  }
  assert.fail(`an object belongs to ${owner}`);
}

// One caller node and a different execution node. The standard cluster also
// has a third member. Both placements below are checked against the two selected nodes.
export async function remoteCallerLease(cluster, kind, loops) {
  const [caller, target] = cluster.nodes;
  const tenant = await cluster.tenant(`remote-drain-${kind}-${loops}`);
  for (const node of [caller, target]) {
    const cpuMax = await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.max']);
    const [quota, period] = cpuMax.trim().split(/\s+/).map(Number);
    assert.equal(quota / period, 2, `${node} must run under the two-CPU limit: ${cpuMax}`);
  }
  // API registration precedes the membership update on each execution node.
  await eventually('both nodes see the full set of durable owners', async () => {
    for (const node of [caller, target]) {
      const { membership } = await cluster.state(node);
      const active = membership.members.filter(m => m.state === 'active' && m.durableProcesses > 0);
      assert.deepEqual(active.map(m => m.nodeId).sort(), cluster.nodes);
    }
  });
  const binding = kind === 'service' ? await deployRemoteService(cluster, tenant, caller, target) : null;
  await cluster.deploy(tenant, 'caller', `
    import { DurableObject } from 'cloudflare:workers';
    export class Records extends DurableObject {
      async fetch(request) {
        const url = new URL(request.url);
        if (url.pathname === '/call') {
          const sequence = Number(url.searchParams.get('sequence'));
          await this.ctx.storage.put('call-' + sequence, Date.now());
          return Response.json({ sequence });
        }
        if (request.method === 'PUT') {
          await this.ctx.storage.put(url.pathname.slice(1), await request.json());
          return new Response(null, { status: 204 });
        }
        return Response.json(Object.fromEntries(await this.ctx.storage.list()));
      }
    }
    export default { async fetch(request, env, ctx) {
      const url = new URL(request.url);
      if (url.pathname.endsWith('/ready')) return new Response(request.cf.nodeId);
      const ledger = env.RECORDS.getByName(url.searchParams.get('ledger'));
      if (url.pathname.endsWith('/markers')) return ledger.fetch('https://records.test/');
      const object = env.RECORDS.getByName(url.searchParams.get('object'));
      if (url.pathname.endsWith('/object')) return object.fetch('https://records.test/');
      const record = async (key, value) => {
        const response = await ledger.fetch('https://records.test/' + key,
          { method: 'PUT', body: JSON.stringify(value) });
        if (response.status !== 204) throw new Error('local marker ' + key + ': ' + response.status);
      };
      const departure = new Promise(resolve => request.signal.addEventListener('abort', resolve, { once: true }));
      ctx.waitUntil((async () => {
        await departure;
        // Begin well inside the drain, away from the sender's transition turn.
        await scheduler.wait(100);
        const started = Date.now();
        await record('departure', started);
        const call = async sequence => {
          const binding = ${JSON.stringify(kind)} === 'object' ? object : env.TARGET;
          const response = await binding.fetch('https://target.test/call?sequence=' + sequence +
            '&ledger=' + url.searchParams.get('serviceLedger'));
          const body = await response.text();
          if (response.status !== 200) throw new Error('call ' + sequence + ': ' + response.status + ' ' + body);
          const answer = JSON.parse(body);
          if (answer.sequence !== sequence) throw new Error('wrong response sequence: ' + body);
          await record('reply-' + sequence, { ...answer, elapsed: Date.now() - started });
        };
        try {
          for (let sequence = 0; sequence < 32; ++sequence) await call(sequence);
          await record('first-batch', true);
          await scheduler.wait(Math.max(0, started + 22000 - Date.now()));
          await call(32);
          await record('near-deadline', true);
          await scheduler.wait(Math.max(0, started + 34000 - Date.now()));
          await call(33);
          await record('after-deadline', true);
        } catch (error) {
          await record('failure', String(error));
        }
      })());
      await record('registered', { nodeId: request.cf.nodeId, invocationId: request.cf.invocationId });
      // Keep the incoming request pending, so its AbortSignal reports the
      // disconnect instead of relying on cancellation of an answered body.
      await scheduler.wait(60000, { signal: request.signal });
      return new Response('unexpectedly answered');
    } };
  `, { wrangler: {
    compatibility_flags: ['enable_request_signal'],
    durable_objects: { bindings: [{ name: 'RECORDS', class_name: 'Records' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Records'] }],
    ...(binding && { services: [{ binding: 'TARGET', service: binding.service }] }),
  } });
  const base = cluster.urls[caller], path = `/${tenant.name}/caller`;
  await eventually('caller is ready on its ingress node', async () => {
    assert.equal((await request(base, path + '/ready')).text, caller);
  });
  const namespace = () => cluster.api(`${tenant.path}/workers/caller/namespaces/Records`, { token: tenant.token });
  const { namespaceId, shards } = await namespace();
  const ledger = objectOn(cluster.nodes, namespaceId, shards, caller);
  const object = objectOn(cluster.nodes, namespaceId, shards, target);
  const query = '?' + new URLSearchParams({ ledger: ledger.name, object: object.name, ...(binding && { serviceLedger: binding.serviceLedger.name }) });
  const markers = () => request(base, path + '/markers' + query).then(r => json(r, 200, 'local markers'));
  assert.deepEqual(await markers(), {});
  const checkOwners = async () => {
    const { owners } = await namespace();
    for (const row of kind === 'object' ? [ledger, object] : [ledger]) {
      const actual = owners.find(owner => owner.shard === row.shard && !owner.released);
      assert.equal(actual?.nodeId, row.owner, JSON.stringify(owners));
    }
  };
  // Use the cluster network so a host port proxy cannot turn the reset into a
  // half-close. This is the same client transport as disconnected-request-lease.
  const client = cluster.project + '-departing-client';
  const clientSource = `
    const client = require('node:http').get(process.argv[1], response => {
      console.log('unexpected headers ' + response.statusCode);
      response.on('error', () => {});
    });
    client.on('error', () => {});
    process.once('SIGUSR2', () => {
      if (!client.socket || client.socket.destroyed) process.exit(1);
      client.socket.resetAndDestroy();
    });
    setInterval(() => {}, 1000);
  `;
  await cluster.command('docker', ['run', '--rm', '--detach', '--network', cluster.project + '_backend',
    '--name', client, 'node:22-trixie', 'node', '-e', clientSource, `http://${caller}-peer:8930${path}/start${query}`]);
  try {
    const registered = await eventually('the pending caller registered background work', async () => {
      const rows = await markers();
      assert.ok(rows.registered, JSON.stringify(rows));
      return rows.registered;
    }, { timeout: 8000, interval: 100 });
    assert.equal(registered.nodeId, caller);
    const state = await cluster.state(caller);
    const parent = state.executions.find(row => row.invocationId === registered.invocationId);
    assert.ok(parent?.openAttempts?.length, JSON.stringify(state.executions));
    const owner = parent.openAttempts[0].nodeOwner;
    assert.ok(loops ? owner === 1 || owner === 2 : owner === 0, JSON.stringify(parent));
    assert.equal(await cluster.command('docker', ['logs', client]), '');
    const gate = cluster.objectDrainGate;
    if (gate) {
      await writeFile(join(gate, 'notice'), '');
      await writeFile(join(gate, 'registration'), '');
    }
    const disconnectedAt = performance.now();
    await cluster.command('docker', ['kill', '--signal=SIGUSR2', client]);
    const waitFor = async (key, timeout) => {
      const rows = await eventually(key, async () => {
        const result = await markers();
        assert.ok(result[key] || result.failure, JSON.stringify(result));
        return result;
      }, { timeout, interval: 100 });
      assert.equal(rows.failure, undefined, JSON.stringify(rows));
      return rows;
    };
    await waitFor('departure', 3000);
    if (gate) {
      // Keep the first remote object registration pending across the real
      // abandonment notice. Neither the lease nor the RPC result is mocked.
      const logs = () => cluster.compose(['logs', '--no-color', '--no-log-prefix', caller, target]);
      await eventually('the first object open and its drain reply are both pending', async () => {
        const text = await logs();
        assert.ok(text.includes('[object-drain-test] holding notice'));
        assert.ok(text.includes('[native-shared-transport-test] durable registration-held'));
      }, { timeout: 2500, interval: 50 });
      await unlink(join(gate, 'notice'));
      await eventually('the origin released its drain reply', async () => {
        assert.ok((await logs()).includes('[object-drain-test] released notice'));
      }, { timeout: 1000, interval: 50 });
      await delay(100, undefined, { signal: cluster.signal });
      await unlink(join(gate, 'registration'));
    }
    await waitFor('first-batch', 10000);
    const rows = await waitFor('near-deadline', 24000);
    for (let sequence = 0; sequence <= 32; ++sequence) {
      assert.equal(rows['reply-' + sequence]?.sequence, sequence, JSON.stringify(rows));
      assert.ok(rows['reply-' + sequence].elapsed < 30000);
      if (kind === 'service') assert.equal(rows['reply-' + sequence].nodeId, target);
    }
    await delay(Math.max(0, disconnectedAt + 36000 - performance.now()), undefined, { signal: cluster.signal });
    const final = await markers();
    assert.equal(final.failure, undefined, JSON.stringify(final));
    assert.equal(final['reply-33'], undefined, 'a late child cannot buy a new tree drain');
    assert.equal(final['after-deadline'], undefined);
    if (kind === 'object') {
      const calls = json(await request(base, path + '/object' + query), 200, 'remote object calls');
      assert.deepEqual(Object.keys(calls).sort(), Array.from({ length: 33 }, (_, i) => 'call-' + i).sort());
    } else {
      const { service, serviceLedger, serviceNamespace } = binding;
      const calls = json(await request(cluster.urls[target], `/${tenant.name}/${service}/calls?ledger=${serviceLedger.name}`),
        200, 'service target-side calls');
      assert.deepEqual(calls.sort((a, b) => Number(a) - Number(b)), Array.from({ length: 33 }, (_, i) => String(i)));
      const { owners } = await serviceNamespace();
      assert.equal(owners.find(row => row.shard === serviceLedger.shard && !row.released)?.nodeId, target);
    }
    await checkOwners();
    console.log(JSON.stringify({ kind, loops, caller, target, calls: 33,
      firstBatch: 32, lateInsideDrain: rows['reply-32'].elapsed, beyondDeadline: 'absent' }));
  } finally {
    await cluster.command('docker', ['stop', '-t', '1', client], { cleanup: true });
  }
}

async function deployRemoteService(cluster, tenant, caller, target) {
  const candidates = Array.from({ length: 64 }, (_, i) => `${tenant.name}/target-${i}`);
  const homes = json(await request(cluster.urls[caller],
    '/__coworkerd/placement?workers=' + candidates.join(','), { token: cluster.management }), 200, 'target homes');
  const service = homes.find(row => row.home === target)?.workerId.split('/')[1];
  assert.ok(service, `a Service Binding target has home ${target}`);
  await cluster.deploy(tenant, service, `
    import { DurableObject } from 'cloudflare:workers';
    export class Calls extends DurableObject {
      async fetch(request) {
        if (request.method === 'PUT') {
          await this.ctx.storage.put(new URL(request.url).searchParams.get('sequence'), true);
          return new Response(null, { status: 204 });
        }
        return Response.json(Array.from((await this.ctx.storage.list()).keys()));
      }
    }
    export default { async fetch(request, env) {
      const url = new URL(request.url);
      const ledger = env.CALLS.getByName(url.searchParams.get('ledger'));
      if (url.pathname.endsWith('/calls')) return ledger.fetch('https://records.test/');
      const sequence = Number(url.searchParams.get('sequence'));
      const recorded = await ledger.fetch('https://records.test/?sequence=' + sequence, { method: 'PUT' });
      if (recorded.status !== 204) throw new Error('target-side marker: ' + recorded.status);
      return Response.json({ sequence, nodeId: request.cf.nodeId });
    } };
  `, { wrangler: {
    durable_objects: { bindings: [{ name: 'CALLS', class_name: 'Calls' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Calls'] }],
  } });
  const serviceNamespace = () => cluster.api(`${tenant.path}/workers/${service}/namespaces/Calls`, { token: tenant.token });
  const serviceNs = await serviceNamespace();
  const serviceLedger = objectOn(cluster.nodes, serviceNs.namespaceId, serviceNs.shards, target);
  return { service, serviceLedger, serviceNamespace };
}
