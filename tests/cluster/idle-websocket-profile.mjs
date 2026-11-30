import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { appendFile, mkdtemp, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';
import { Cluster, eventually, json, request } from './cluster.mjs';
import { parkedWorker, parkedWorkerOptions, setParkedHomeHold } from './parked-websocket.mjs';

// The ordinary setup follows websocket-memory.mjs. The hibernating receiver and
// residency checks follow websocket-frame-memory.mjs and durable-wake-measure.mjs.
const [kernel, mode, output, countArg = '3072'] = process.argv.slice(2);
const modes = ['local', 'forwarded', 'threaded', 'threaded-phases', 'upstream', 'wake-cpu', 'local-slots', 'forwarded-slots'];
const count = Number(countArg);
const warmCount = 32;
assert.ok(kernel && output && modes.includes(mode) && Number.isSafeInteger(count) && count > warmCount &&
  count <= 8192, 'Usage: node tests/cluster/idle-websocket-profile.mjs <kernel> <mode> <new-jsonl> [connections]');
const upstream = mode === 'upstream';
const cpu = mode === 'wake-cpu';
const phases = mode === 'threaded-phases';
const durable = upstream || mode === 'threaded' || phases || cpu;
const forwarded = mode.startsWith('forwarded');
const fillSlots = mode.endsWith('-slots');
const processLimit = count + (fillSlots ? 0 : warmCount);
const upstreamRoot = process.env.COWORKERD_74_UPSTREAM_CHECKOUT;
const profiler = process.env.COWORKERD_74_HEAP_PROFILE;
assert.ok(!upstream || upstreamRoot, 'Pass the pre-#161 checkout in COWORKERD_74_UPSTREAM_CHECKOUT');
assert.ok(!profiler || (!upstream && !cpu), 'Profile heap allocations in a separate RSS or slot run');
const ClusterClass = upstream ? (await import(pathToFileURL(resolve(upstreamRoot,
  'tests/cluster/cluster.mjs')))).Cluster : Cluster;
const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');

const controller = new AbortController();
for (const name of ['SIGINT', 'SIGTERM']) {
  process.once(name, () => controller.abort(new Error('Interrupted by ' + name)));
}
const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(360_000)]);
const sockets = [];
await writeFile(output, '', { flag: 'wx' });
const cluster = new ClusterClass(await mkdtemp(join(tmpdir(), 'coworkerd-idle-ws-')), resolve(kernel), signal, {
  singleNode: !forwarded,
  nodeEnvironment: node => ({
    ...(profiler && {
      PATH: '/tmp/issue74-profile:/opt/coworkerd/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin',
      ISSUE74_PROFILE_NODE: node,
    }),
  }),
  ...(profiler && {
    nodeVolumes: () => [{ type: 'bind', source: resolve(profiler), target: '/tmp/issue74-profile' }],
  }),
  configureNode: node => ({
    processPool: { count: 1, inFlightLimit: processLimit },
    quarantineProcesses: 0,
    durableObjects: { processes: durable ? 1 : 0, peers: 0 },
    ...(node === 'node-1' && { ingress: { webSocketsPerNode: count } }),
    ...(node === 'node-1' && forwarded && { ingressPlacement: true, placement: { homeProbability: 1 } }),
  }),
});
const [ingress, peer] = cluster.nodes;
const executing = forwarded ? peer : ingress;
const measuredNodes = [...new Set([ingress, executing])];
const record = (stage, reading) => appendFile(output,
  JSON.stringify({ stage, at: new Date().toISOString(), ...reading }) + '\n');

const ordinaryWorker = `
  export default { fetch(request) {
    if (request.headers.get('upgrade') !== 'websocket') return new Response('available');
    const [client, socket] = Object.values(new WebSocketPair());
    socket.accept();
    let messages = 0;
    socket.addEventListener('message', event => socket.send(++messages + ':' + event.data));
    socket.addEventListener('close', event => socket.close(event.code, event.reason));
    return new Response(null, { status: 101, webSocket: client });
  } };
`;
const durableWorker = `
  import { DurableObject } from 'cloudflare:workers';
  export class Receiver extends DurableObject {
    actor = crypto.randomUUID();
    fetch() {
      const [client, socket] = Object.values(new WebSocketPair());
      this.ctx.acceptWebSocket(socket);
      return new Response(null, { status: 101, webSocket: client, headers: { 'x-actor': this.actor } });
    }
    webSocketMessage(socket, message) {
      const bytes = new Uint8Array(message);
      socket.send([this.actor, bytes.length, bytes[0], bytes.at(-1)].join(':'));
    }
  }
  export default { fetch(request, env) {
    const suffix = new URL(request.url).pathname.split('/').at(-1);
    const id = env.RECEIVER.idFromString(BigInt(suffix).toString(16).padStart(64, '0'));
    return env.RECEIVER.get(id).fetch(request);
  } };
`;

const next = (ws, event) => once(ws, event, { signal: AbortSignal.any([signal, AbortSignal.timeout(20_000)]) });
async function exchange(ws, payload) {
  const reply = next(ws, 'message');
  ws.send(payload);
  return (await reply)[0].toString();
}

async function openTo(endpoint, size) {
  const holdIndex = sockets.length;
  while (sockets.length < size) {
    signal.throwIfAborted();
    const batch = Math.min(16, size - sockets.length);
    await Promise.all(Array.from({ length: batch }, async () => {
      const index = sockets.length;
      const url = durable ? new URL(String(cpu ? index + 1 : 0), endpoint) : endpoint;
      if (phases && index === holdIndex) url.searchParams.set('hold', '1');
      const ws = new WebSocket(url, { handshakeTimeout: 20_000, perMessageDeflate: false });
      const entry = { ws };
      sockets.push(entry);
      ws.on('error', () => {});
      ws.once('upgrade', response => { entry.actor = response.headers['x-actor']; });
      await next(ws, 'open').catch(error => { throw new Error('Opening socket ' + (index + 1), { cause: error }); });
    }));
  }
  assert.ok(sockets.every(({ ws }) => ws.readyState === WebSocket.OPEN), 'all sockets must still be open');
}

function processEntries(state, node) {
  if (forwarded && node === ingress) return { daemon: { pid: state.server.pid } };
  const entries = Object.fromEntries(['ordinary', ...(durable ? ['durable'] : [])].map(role => {
    const child = state.processes.entries.find(row => row.processClass === role && row.state === 'ready');
    assert.ok(child?.pid > 0, role + ' child must be ready');
    return [role, child];
  }));
  return { daemon: { pid: state.server.pid }, ...entries };
}

async function verifiedStates(total, activeHome = false) {
  return eventually('verify ' + total + ' idle sockets' + (activeHome ? ' with a resident home' : ''), async () => {
    const states = {};
    for (const node of measuredNodes) {
      const state = await cluster.state(node);
      const entries = processEntries(state, node);
      assert.equal(state.webSockets.ingress.open, node === ingress ? total : 0, node + ' ingress');
      // The DO route adds a binding execution relay behind the ordinary Worker.
      const executions = durable ? 2 * total : total;
      assert.equal(state.webSockets.execution.open, node === executing ? executions : 0, node + ' execution');
      if (entries.ordinary) assert.equal(entries.ordinary.inFlight, 0, node + ' node-side ordinary in-flight');
      if (upstream) {
        const resident = state.durableLog.resident.find(row => row.processId === 'd0-' + entries.durable.generation);
        assert.equal(resident?.objects, 0, 'old host has hibernated its actor');
        assert.equal(entries.durable.sandbox?.durableServer, 'upstream');
      } else if (durable) {
        const admission = entries.durable.lifecycle.durableAdmission;
        assert.equal(state.webSockets.parked, activeHome ? 0 : total);
        assert.equal(admission.residentRoots, activeHome ? 1 : 0);
        if (!activeHome) assert.equal(admission.homeSessions, 0);
        assert.equal(entries.durable.sandbox.durableServer, 'threaded');
        if (phases) {
          assert.equal(state.webSockets.inUse, total);
          assert.equal(state.webSockets.homeFrames.reservedBytes, 0);
        }
      }
      states[node] = state;
    }
    return states;
  }, { timeout: 35_000 });
}

const readingScript = `
  if [ "$1" = rss ]; then
    shift
    for pid do
      printf '%s ' "$pid"
      awk '/^(Rss|Pss|Pss_Anon|Anonymous|Private_Dirty):/ {printf "%s%s ", $1, $2}' "/proc/$pid/smaps_rollup"
      awk '/^Threads:/ {printf "Threads:%s ", $2}' "/proc/$pid/status"
      printf 'Fds:%s\n' "$(ls -U "/proc/$pid/fd" | wc -l)"
    done
  else
    shift
    for pid do
      awk -v pid="$pid" '{sub(/^.*[)] /, ""); print pid, $12, $13}' "/proc/$pid/stat"
    done
  fi
`;
async function read(node, entries, kind) {
  const roles = Object.keys(entries);
  const pids = roles.map(role => String(entries[role].pid));
  const raw = await cluster.compose(['exec', '-T', node, 'sh', '-ec', readingScript,
    'sample-proc', kind, ...pids]);
  const rows = raw.split('\n').map(line => line.trim().split(/\s+/));
  assert.deepEqual(rows.map(row => row[0]), pids);
  return Object.fromEntries(rows.map(([, ...fields], i) => [roles[i], kind === 'rss' ?
    Object.fromEntries(fields.map(field => { const [key, val] = field.split(':'); return [key, Number(val)]; })) :
    { userTicks: Number(fields[0]), systemTicks: Number(fields[1]) }]));
}

async function samples(stage, total, activeHome = false) {
  const states = await verifiedStates(total, activeHome);
  const entries = Object.fromEntries(measuredNodes.map(node => [node, processEntries(states[node], node)]));
  const rows = [];
  for (let i = 0; i < 5; ++i) {
    const readings = await Promise.all(measuredNodes.map(async node => [node, await read(node, entries[node], 'rss')]));
    const row = Object.fromEntries(readings);
    for (const roles of Object.values(row)) {
      for (const { Rss, Pss, Pss_Anon, Anonymous, Private_Dirty, Threads, Fds } of Object.values(roles)) {
        assert.ok([Rss, Pss, Pss_Anon, Anonymous, Private_Dirty, Threads, Fds].every(Number.isFinite));
        assert.ok(Rss > 0 && Pss > 0 && Threads > 0 && Fds > 0);
      }
    }
    rows.push(row);
    await delay(200, undefined, { signal });
  }
  if (phases) {
    const after = await verifiedStates(total, activeHome);
    const afterEntries = Object.fromEntries(measuredNodes.map(node => [node, processEntries(after[node], node)]));
    assert.deepEqual(identifiers(entries), identifiers(afterEntries), 'measured generations stay stable during sampling');
  }
  const state = Object.fromEntries(measuredNodes.map(node => {
    const { server, configuration, webSockets, placement, durableLog } = states[node];
    const { tenants, ...socketCounts } = webSockets;
    return [node, { server, processPool: configuration.processPool, entries: entries[node],
      webSockets: socketCounts, placement, ...(upstream && { residency: durableLog.resident }) }];
  }));
  if (profiler) {
    await Promise.all(measuredNodes.map(node => cluster.compose(['exec', '-T', node,
      'sh', '-ec', 'kill -USR2 "$1"', 'dump-heap', String(entries[node].daemon.pid)])));
  }
  await record(stage, { total, state, samples: rows, heapProfile: Boolean(profiler) });
  return entries;
}

function identifiers(entries) {
  return measuredNodes.map(node => Object.values(entries[node]).map(({ pid, generation }) => [pid, generation]));
}

async function samplePlateau(stage, count, endpoint) {
  if (!phases) return samples(stage, count);
  const active = await samples(stage + '-resident', count, true);
  await setParkedHomeHold(endpoint, false, signal);
  const parked = await samples(stage, count);
  assert.deepEqual(identifiers(parked), identifiers(active), 'parking keeps the measured generations');
  return parked;
}

async function ordinaryLoopWaits(ordinary) {
  const channels = await cluster.compose(['exec', '-T', executing, 'sh', '-ec', `
    for task in "/proc/$1/task/"*; do
      read -r comm < "$task/comm"
      if [ "$comm" = cwkd-call ]; then cat "$task/wchan"; printf '\\n'; fi
    done | sort | uniq -c
  `, 'sample-call-loops', String(ordinary.pid)]);
  return Object.fromEntries(channels.split('\n').filter(Boolean).map(line => {
    const [count, name] = line.trim().split(/\s+/);
    return [name, Number(count)];
  }));
}

async function checkCpu() {
  const node = ingress;
  const startState = (await verifiedStates(count))[node];
  const entries = processEntries(startState, node);
  const readCpu = () => read(node, entries, 'cpu');
  const userHz = Number(await cluster.compose(['exec', '-T', node, 'getconf', 'CLK_TCK']));
  assert.ok(userHz > 0);
  let wakes = startState.webSockets.socketWakes;
  for (let wave = 0; wave < 3; ++wave) {
    const idleBefore = await readCpu();
    const idleStart = performance.now();
    await delay(1000, undefined, { signal });
    const idleAfter = await readCpu();
    const idleMs = performance.now() - idleStart;
    const payload = Buffer.alloc(1024, 42);
    const before = await readCpu();
    const start = performance.now();
    const replies = [];
    for (let i = 0; i < sockets.length; i += 16) {
      await Promise.all(sockets.slice(i, i + 16).map(async (entry, offset) => {
        const sent = performance.now();
        const [actor, ...body] = (await exchange(entry.ws, payload)).split(':');
        assert.notEqual(actor, entry.actor, 'each message reconstructs its retired object');
        assert.deepEqual(body, ['1024', '42', '42']);
        entry.actor = actor;
        replies[i + offset] = performance.now() - sent;
      }));
    }
    const after = await readCpu();
    const wakeMs = performance.now() - start;
    const state = await cluster.state(node);
    assert.equal(state.webSockets.socketWakes - wakes, count);
    wakes = state.webSockets.socketWakes;
    const parked = (await verifiedStates(count))[node];
    const afterEntries = processEntries(parked, node);
    assert.deepEqual(Object.values(afterEntries).map(entry => entry.pid), Object.values(entries).map(entry => entry.pid));
    await record('wake-cpu', { wave, count, userHz, idleBefore, idleAfter, idleMs, before, after, wakeMs, replies, wakes });
  }
}

try {
  await record('setup', { mode, count, warmCount, processLimit, project: cluster.project, kernel,
    host: { platform: process.platform, architecture: process.arch, node: process.version } });
  await cluster.start();
  const tenant = await cluster.tenant('websocket-profile');
  let name = 'idle';
  if (forwarded) {
    const score = id => node => createHash('sha256').update(id).update('\0').update(node).digest().readBigUInt64BE();
    for (let i = 0; ; ++i) {
      name = 'peer-' + i;
      const rank = score(tenant.name + '/' + name);
      if (cluster.nodes.every(node => node === executing || rank(executing) > rank(node))) break;
    }
  }
  const source = durable ? durableWorker : ordinaryWorker;
  const options = durable ? {
    wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['Receiver'] }],
      durable_objects: { bindings: [{ name: 'RECEIVER', class_name: 'Receiver' }] } },
  } : {};
  await cluster.deploy(tenant, name, phases ? parkedWorker : source, phases ? parkedWorkerOptions : options);
  if (forwarded) {
    const workerId = tenant.name + '/' + name;
    await eventually('ingress can place upgrades on their execution peer', async () => {
      const result = await request(cluster.urls[ingress], '/__coworkerd/placement?workers=' + workerId,
        { token: cluster.management });
      const [placement] = json(result, 200, 'WebSocket placement');
      assert.deepEqual([...placement.candidates].sort(), cluster.nodes);
      assert.equal(placement.home, executing);
    });
  }
  const endpoint = new URL('/' + tenant.name + '/' + name + (durable ? '/' : ''), cluster.urls[ingress]);
  endpoint.protocol = 'ws:';
  await openTo(endpoint, warmCount);
  if (durable) assert.ok(sockets.every(entry => typeof entry.actor === 'string'), 'record initial actor identities');
  const baseline = await samplePlateau('baseline', warmCount, endpoint);
  if (fillSlots) await record('baseline-call-loops', { waits: await ordinaryLoopWaits(baseline[executing].ordinary) });
  await openTo(endpoint, count);
  await delay(2000, undefined, { signal });
  const loaded = await samplePlateau('loaded', count, endpoint);
  if (fillSlots) await record('loaded-call-loops', { waits: await ordinaryLoopWaits(loaded[executing].ordinary) });
  assert.deepEqual(identifiers(loaded), identifiers(baseline), 'measured generations must remain stable');
  if (cpu) {
    await checkCpu();
  } else if (phases) {
    const health = await request(cluster.urls[ingress], endpoint.pathname + 'health');
    assert.deepEqual(health, { status: 200, text: 'ready' });
    await setParkedHomeHold(endpoint, true, signal);
    const adopted = await samples('loaded-adopted', count, true);
    assert.deepEqual(identifiers(adopted), identifiers(loaded), 'adoption keeps the measured generations');
    const reply = JSON.parse(await exchange(sockets.at(-1).ws, Buffer.from([0, 128, 255])));
    assert.notEqual(reply.actor, sockets.at(-1).actor);
    assert.deepEqual(reply.data, [0, 128, 255]);
    assert.deepEqual(reply.attachment, { attached: true });
    await record('wake-proof', { wokeDifferentActor: true, acknowledgedBytes: 3, healthStatus: health.status });
    await setParkedHomeHold(endpoint, false, signal);
    for (const { ws } of sockets) ws.terminate();
    const released = await samples('released', 0);
    assert.deepEqual(identifiers(released), identifiers(loaded), 'cleanup keeps the measured generations');
  } else if (durable) {
    const reply = await exchange(sockets[0].ws, Buffer.alloc(1024, 42));
    const [actor, ...body] = reply.split(':');
    assert.notEqual(actor, sockets[0].actor);
    assert.deepEqual(body, ['1024', '42', '42']);
    await record('wake-proof', { wokeDifferentActor: true, acknowledgedBytes: 1024 });
  } else {
    const http = new URL(endpoint);
    http.protocol = 'http:';
    const probe = async () => {
      try {
        const response = await fetch(http, { signal: AbortSignal.timeout(3000) });
        return { status: response.status, body: await response.text() };
      } catch (error) {
        if (error.name !== 'TimeoutError') throw error;
        return { status: null, timeoutMs: 3000 };
      }
    };
    const held = await probe();
    await record('http-while-open', held);
    if (fillSlots) {
      assert.ok(held.status === null || held.status === 503, JSON.stringify(held));
    } else {
      assert.deepEqual(held, { status: 200, body: 'available' });
    }
    assert.equal(await exchange(sockets[0].ws, 'idle'), '1:idle');
    assert.equal(await exchange(sockets[0].ws, 'again'), '2:again');
    if (fillSlots) {
      const { ws } = sockets.pop();
      const closed = next(ws, 'close');
      ws.close(1000);
      assert.equal((await closed)[0], 1000);
      const recovered = await eventually('closing one socket makes an ordinary call possible', async () => {
        const result = await probe();
        assert.deepEqual(result, { status: 200, body: 'available' });
        return result;
      });
      await record('http-after-close', recovered);
      await record('after-close-call-loops', { waits: await ordinaryLoopWaits(loaded[executing].ordinary) });
    }
  }
  await record('complete', { ok: true });
} catch (error) {
  await record('error', { error: error.stack, cause: error.cause?.stack, opened: sockets.length });
  if (cluster.management) {
    const states = await Promise.allSettled(cluster.nodes.map(node => cluster.state(node)));
    await record('error-state', { nodes: states.map((result, i) => {
      const state = result.value;
      return { node: cluster.nodes[i], webSockets: state?.webSockets, placement: state?.placement };
    }) });
  }
  throw error;
} finally {
  for (const { ws } of sockets) ws.terminate();
  await cluster.close();
}
