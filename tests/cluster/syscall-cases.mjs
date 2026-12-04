import assert from 'node:assert/strict';
import { eventually, json, request } from './cluster.mjs';

export async function syscallRequests(cluster) {
  const tenant = await cluster.tenant('syscall-profile');
  await cluster.deploy(tenant, 'probe', `
    import { DurableObject } from 'cloudflare:workers';
    export class Counter extends DurableObject {
      async fetch() {
        await this.ctx.storage.put('value', 42);
        return Response.json(await this.ctx.storage.get('value'));
      }
    }
    export default { fetch(request, env) {
      if (new URL(request.url).pathname.endsWith('/object')) return env.COUNTER.getByName('one').fetch(request);
      return new Response('worker ready');
    } };
  `, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Counter'] }],
    durable_objects: { bindings: [{ name: 'COUNTER', class_name: 'Counter' }] },
  } });

  const worker = `/${tenant.name}/probe`;
  await eventually('the stateless Worker serves from every node', async () => {
    for (const node of cluster.nodes) {
      assert.deepEqual(await request(cluster.urls[node], worker), { status: 200, text: 'worker ready' }, node);
    }
  });
  const ingress = cluster.urls[cluster.nodes[0]];
  assert.equal(json(await request(ingress, `${worker}/object`, { timeout: 30000 }), 200, 'Durable Object'), 42);

  const database = `${tenant.path}/databases/probe`;
  await cluster.api(database, { method: 'POST', token: tenant.token });
  await eventually('the database serves SQL after its catalog propagates', async () => {
    const result = await cluster.api(`${database}/query`, {
      method: 'POST', token: tenant.token, body: { sql: 'SELECT 42 AS value' }, timeout: 30000,
    });
    assert.deepEqual(result.results, [{ value: 42 }]);
  });
}

export async function assertLauncherProcesses(cluster, startup, steady) {
  return eventually('every process class is ready through the launcher', () => Promise.all(cluster.nodes.map(async node => {
    const { processes: { configuration, entries, sandbox } } = await cluster.state(node);
    const { syscalls } = sandbox;
    assert.equal(sandbox.mode, 'launcher', node);
    assert.equal(sandbox.active, true, node);
    assert.equal(syscalls.mode, startup, node);
    assert.equal(syscalls.active, startup !== 'off', node);
    assert.equal(syscalls.steady.mode, steady, node);
    assert.equal(syscalls.steady.active, steady !== 'off', node);
    assert.deepEqual([...new Set(entries.map(entry => entry.processClass))].sort(),
      ['durable', 'ordinary', 'quarantine'], node);
    for (const entry of entries) {
      const label = `${node}/${entry.processId}`;
      assert.equal(entry.state, 'ready', label);
      assert.equal(entry.sandbox.launched, true, label);
      assert.equal(entry.sandbox.launch.systemCalls.mode, startup, label);
      for (const layer of ['user', 'mount', 'network', 'ipc', 'uts', 'capabilities', 'noNewPrivs', 'nonDumpable',
        'parentDeathSignal']) {
        assert.equal(entry.sandbox.launch.layers[layer], true, `${label}: ${layer}`);
      }
      const observed = entry.sandbox.observed;
      assert.equal(observed.layers.capabilities, true, label);
      assert.equal(observed.layers.noNewPrivs, true, label);
      assert.equal(observed.seccompFilters, Number(startup !== 'off') + Number(steady !== 'off'), label);
    }
    return { node, entries, syscalls, protectionKeys: configuration.v8Sandbox?.protectionKeys ?? null };
  })));
}

export async function syscallRegression(cluster, enforce) {
  const modes = enforce ? ['enforce', 'enforce'] : ['observe', 'off'];
  const report = (phase, nodes) => {
    for (const { node, entries, syscalls, protectionKeys } of nodes) {
      const { notifications, errors, observed, denied } = syscalls;
      console.log(JSON.stringify({ phase, node, protectionKeys, notifications, errors, observed, denied,
        processes: entries.map(({ processId, processClass, pid, generation, exitCount, sandbox }) => ({
          processId, processClass, pid, generation, exitCount, observed: sandbox.syscalls.observed,
        })) }));
    }
  };
  const started = await assertLauncherProcesses(cluster, ...modes);
  report('startup', started);
  await syscallRequests(cluster);
  const served = await assertLauncherProcesses(cluster, ...modes);
  report('requests', served);
  for (const { node, entries, syscalls } of served) {
    const log = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node]);
    const observations = log.split('\n').filter(line => line.startsWith('[syscall-observed] '));
    console.log(`${node}: ${observations.length} syscall observation log lines`);
    assert.deepEqual(observations, [], node);
    assert.equal(syscalls.notifications, 0, `${node}: ${JSON.stringify(syscalls.observed)}`);
    assert.equal(syscalls.errors, 0, node);
    assert.equal(syscalls.denied, 0, node);
    for (const entry of entries) {
      assert.equal(entry.exitCount, 0, `${node}/${entry.processId}`);
      assert.equal(entry.launchFailures, 0, `${node}/${entry.processId}`);
    }
  }
}
