import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';

import { eventually, json, request } from './cluster.mjs';

const CORES = 4;
const BURN_LIMIT_MS = 1000;

function cpusInList(list) {
  return list.split(',').reduce((count, range) => {
    assert.match(range, /^\d+(?:-\d+)?$/);
    const [first, last = first] = range.split('-').map(Number);
    return count + last - first + 1;
  }, 0);
}

export async function statelessCpuNeighbor(cluster) {
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const [node] = cluster.nodes;
  const ingress = cluster.urls[node];
  const tenant = await cluster.tenant('stateless-turn');
  const path = '/' + tenant.name + '/worker';
  await cluster.deploy(tenant, 'worker', `
    let lastTurn = 'open';
    export default { fetch(request) {
      const mode = new URL(request.url).searchParams;
      if (mode.has('burn')) {
        console.log('stateless-cpu-neighbor-start ' + Date.now());
        for (;;) { /* the per-call CPU limit terminates this turn */ }
      }
      if (mode.has('compute')) {
        return Promise.resolve().then(() => {
          lastTurn = 'compute';
          let value = 0.5;
          for (let i = 0; i < 6_000_000; ++i) value = Math.sin(value + i);
          return new Response(String(value));
        });
      }
      if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket') {
        return new Response(lastTurn);
      }
      const [client, server] = Object.values(new WebSocketPair());
      server.accept();
      server.addEventListener('message', () => server.send(lastTurn));
      server.addEventListener('close', event => server.close(event.code, event.reason));
      return new Response(null, { status: 101, webSocket: client });
    } };
  `);
  const neighborPath = '/' + tenant.name + '/neighbor';
  await cluster.deploy(tenant, 'neighbor', `export default { fetch() {
    return Response.json({ name: 'neighbor', enteredAt: Date.now() });
  } };`);
  const neighbor = async () => {
    const start = performance.now();
    const result = json(await request(ingress, neighborPath), 200, 'CPU neighbor');
    assert.equal(result.name, 'neighbor');
    assert.ok(Number.isSafeInteger(result.enteredAt));
    return { elapsedMs: performance.now() - start, enteredAt: result.enteredAt };
  };
  const ordinary = async () => {
    const state = await cluster.state(node);
    const copies = state.processes.entries.filter(child => child.processClass === 'ordinary');
    assert.equal(copies.length, 1);
    return copies[0];
  };
  const setLimit = async cpuMs => {
    await cluster.api(`${tenant.path}/workers/worker`, {
      token: tenant.token, method: 'PATCH', body: { limits: { cpuMs } },
    });
    await eventually('the stateless budget is applied', async () => {
      const state = await cluster.state(node);
      const limits = state.tenants.tenants[tenant.name]?.workerLimits ?? [];
      assert.equal(limits.find(row => row.workerId === tenant.name + '/worker')?.applied?.cpuMs, cpuMs);
    });
  };

  await setLimit(BURN_LIMIT_MS);
  await neighbor();
  assert.deepEqual(await request(ingress, path), { status: 200, text: 'open' });
  const before = await ordinary();
  assert.ok(Number.isSafeInteger(before.pid) && before.pid > 1);
  const cpu = await cluster.compose(['exec', '-T', node, 'sh', '-ec',
    'cat /sys/fs/cgroup/cpu.max; grep "^Cpus_allowed_list:" "/proc/$1/status"', 'sh', String(before.pid)]);
  const [quotaLine, affinityLine] = cpu.trim().split('\n');
  const [quota, period] = quotaLine.split(/\s+/).map(Number);
  const affinity = affinityLine.split(':')[1].trim();
  const effectiveCores = Math.min(quota / period, cpusInList(affinity));
  assert.equal(effectiveCores, CORES, 'the tested child must have the four-CPU fixture capacity');
  assert.ok(period > 0 && Number.isSafeInteger(period));

  const quiet = [];
  for (let i = 0; i < 15; ++i) quiet.push((await neighbor()).elapsedMs);
  const quietP90Ms = quiet.toSorted((a, b) => a - b)[Math.ceil(quiet.length * 0.9) - 1];
  // The burner and neighbor need two runnable copy threads. On four effective
  // CPUs, leave a full cgroup replenishment period for node and kernel work
  // above the warmed quiet p90. A noisy baseline cannot consume the burn window.
  const boundMs = quietP90Ms + period / 1000;
  assert.ok(boundMs <= BURN_LIMIT_MS / 4, `neighbor baseline too noisy for a ${BURN_LIMIT_MS} ms burn: ${boundMs} ms`);
  let ended = false;
  const burn = request(ingress, path + '?burn').then(
    reply => ({ reply }), error => ({ error })).finally(() => { ended = true; });
  const busy = [];
  try {
    const burner = await eventually('the CPU burner owns a running copy', async () => {
      const child = await ordinary();
      assert.equal(child.pid, before.pid);
      assert.equal(child.generation, before.generation);
      const active = child.lifecycle.residentWorkers.filter(copy =>
        copy.workerId === tenant.name + '/worker' && copy.active > 0);
      assert.equal(active.length, 1);
      assert.equal(active[0].active, 1);
      return active[0].instance;
    }, { timeout: 650, interval: 10 });
    assert.equal(ended, false, 'the burner has not completed when neighbor probes begin');
    for (let i = 0; i < 3; ++i) {
      busy.push(await neighbor());
      assert.equal(ended, false, 'the neighbor completed while the burner was still running');
    }
    const child = await ordinary();
    assert.equal(child.pid, before.pid);
    assert.equal(child.generation, before.generation);
    const copies = child.lifecycle.residentWorkers;
    assert.ok(copies.some(copy => copy.workerId === tenant.name + '/worker' && copy.instance === burner));
    const light = copies.filter(copy => copy.workerId === tenant.name + '/neighbor');
    assert.equal(light.length, 1);
    assert.notEqual(light[0].instance, burner, 'the two workers use different copies of the same process');
  } finally {
    await burn;
  }
  const { reply, error } = await burn;
  if (error) throw error;
  assert.equal(json(reply, 503, 'long stateless CPU turn').code, 'CPU_LIMIT_EXCEEDED');
  const start = await eventually('burn start is visible in the child log', async () => {
    const log = await cluster.compose(['exec', '-T', node, 'cat', '/var/lib/coworkerd/logs/workerd.log']);
    const matches = [...log.matchAll(/^stateless-cpu-neighbor-start (\d+)$/gm)];
    assert.equal(matches.length, 1);
    return Number(matches[0][1]);
  });
  console.log(JSON.stringify({ event: 'stateless-cpu-neighbor', quota, period, affinity, effectiveCores,
    burnLimitMs: BURN_LIMIT_MS, quiet, quietP90Ms, boundMs, burnerEnteredAt: start, busy }));
  for (const row of busy) {
    assert.ok(row.enteredAt >= start, 'the neighbor entered after the CPU turn started');
    assert.ok(row.elapsedMs <= boundMs, `neighbor took ${row.elapsedMs} ms with ${effectiveCores} CPUs, bound ${boundMs} ms`);
  }
  await setLimit(30);

  const url = new URL(path, ingress);
  url.protocol = 'ws:';
  const socket = new WebSocket(url);
  socket.on('error', () => {});
  const resting = [];
  const event = name => once(socket, name, { signal: AbortSignal.timeout(5000) });
  const read = async () => {
    const echoed = event('message');
    socket.send('read');
    return (await echoed)[0].toString();
  };
  try {
    await event('open');
    assert.equal(await read(), 'open');
    for (let i = 0; i < 5; ++i) {
      const idle = new WebSocket(url);
      idle.on('error', () => {});
      resting.push(idle);
      await once(idle, 'open', { signal: AbortSignal.timeout(5000) });
    }
    await eventually('six idle WebSockets share one owner', async () => {
      const state = await cluster.state(node);
      const ordinary = state.processes.entries.find(child => child.processClass === 'ordinary');
      const copies = ordinary.lifecycle.residentWorkers.filter(copy =>
        copy.workerId === tenant.name + '/worker' && copy.active > 0);
      assert.equal(copies.length, 1);
      assert.equal(copies[0].active, 6);
      const owners = ordinary.lifecycle.copyOwners.filter(owner => owner.instance === copies[0].instance);
      assert.equal(owners.length, 1);
      assert.equal(owners[0].inFlight, 6);
    }, { timeout: 4000, interval: 50 });
    const compute = request(ingress, path + '?compute');
    await neighbor();
    const limited = await compute;
    assert.equal(json(limited, 503, 'bounded stateless compute').code, 'CPU_LIMIT_EXCEEDED');
    // The socket has its own IoContext and no shared promise. The module
    // variable proves the surviving invocation used the very same isolate.
    assert.equal(await read(), 'compute');
    const closed = event('close');
    socket.close(1000);
    assert.equal((await closed)[0], 1000);
  } finally {
    for (const idle of resting) idle.terminate();
    socket.terminate();
  }
}
