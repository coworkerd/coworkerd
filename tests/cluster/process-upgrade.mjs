// Run in an isolated Linux network namespace. The two arguments are release bin/
// directories, followed by the pinned SeaweedFS executable. See docs/releases/0.7.17.md.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { copyFile, mkdir, mkdtemp, readFile, rename, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { assertLauncherProcesses } from './syscall-cases.mjs';
import { Cluster, eventually, request, waitForDurableMembership } from './cluster.mjs';

const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
const [old, candidate, weed] = process.argv.slice(2).map(p => resolve(p));
assert.ok(weed, 'usage: node tests/cluster/process-upgrade.mjs OLD_BIN NEW_BIN WEED');
const secret = () => randomBytes(32).toString('hex');
const loopback = port => '127.0.0.1:' + port;
const endpoint = 'http://' + loopback(8333);
const root = await mkdtemp(join(tmpdir(), 'cw-roll-'));
const env = { ...process.env, AWS_ACCESS_KEY_ID: secret(), AWS_SECRET_ACCESS_KEY: secret() };
const running = new Map();

function start(id, executable, args, extra = {}) {
  assert.ok(!running.has(id));
  const child = spawn(executable, args, { cwd: root, env: { ...env, ...extra }, stdio: ['ignore', 'pipe', 'pipe'] });
  child.done = once(child, 'close');
  child.log = '';
  for (const stream of [child.stdout, child.stderr]) {
    stream.on('data', d => { child.log = (child.log + d).slice(-100000); });
  }
  running.set(id, child);
  return child;
}

async function stop(id, signal = 'SIGTERM') {
  const child = running.get(id);
  if (!child) return;
  if (child.exitCode === null && child.signalCode === null) child.kill(signal);
  const timer = setTimeout(() => child.kill('SIGKILL'), 45000);
  try {
    const result = await child.done;
    running.delete(id);
    return result;
  } finally { clearTimeout(timer); }
}

const worker = `
import { DurableObject } from 'cloudflare:workers';
export class Ledger extends DurableObject {
  async fetch(request) {
    const n = await this.ctx.storage.get('n') ?? 0;
    if (request.method === 'GET') return new Response(String(n));
    await this.ctx.storage.put('n', n + 1);
    return new Response(String(n + 1));
  }
}
export default { async fetch(request, env, ctx) {
  const path = new URL(request.url).pathname.split('/').pop();
  if (request.headers.get('upgrade') === 'websocket') {
    const [client, server] = Object.values(new WebSocketPair());
    server.accept();
    server.addEventListener('message', e => server.send(e.data));
    return new Response(null, { status: 101, webSocket: client });
  }
  if (path === 'hold') {
    await request.text();
    return env.CHILD.fetch('https://child/');
  }
  if (path === 'background') {
    const direction = new URL(request.url).search.slice(1);
    ctx.waitUntil(scheduler.wait(500).then(async () => {
      const started = Date.now();
      const result = await env.CHILD.fetch('https://child/');
      console.log('background-' + await result.text() + '-' + direction + '-' + started);
    }));
    return new Response('accepted');
  }
  if (path === 'do') return env.LEDGER.getByName('counter').fetch(request);
  if (path === 'sql') {
    if (request.method === 'POST') await env.DB.prepare('UPDATE counter SET n=n+1').run();
    return new Response(String(await env.DB.prepare('SELECT n FROM counter').first('n')));
  }
  if (path === 'binding') return env.CHILD.fetch('https://child/');
  return new Response('ok');
} };`;
const wrangler = {
  services: [{ binding: 'CHILD', service: 'child' }],
  migrations: [{ tag: 'v1', new_sqlite_classes: ['Ledger'] }],
  durable_objects: { bindings: [{ name: 'LEDGER', class_name: 'Ledger' }] },
  d1_databases: [{ binding: 'DB', database_name: 'ledger' }],
};
const childSource = value => 'export default { fetch() { return new Response("' + value + '") } };';

async function exercise(singleNode) {
  const directory = join(root, singleNode ? 'single' : 'three');
  await mkdir(directory);
  const cluster = new Cluster(directory, '', AbortSignal.timeout(300000), { singleNode });
  cluster.cowctl = join(old, 'cowctl');
  cluster.admin = secret();
  cluster.management = secret();
  const bucket = singleNode ? 'single' : 'three';
  await eventually('initialize ' + bucket, () => cluster.command(join(old, 'coworkerd-apiserver'), ['tool', 'init', '--storage-endpoint', endpoint,
    '--storage-bucket', bucket, '--setup-file', join(directory, 'proposal')], { env }));
  const configFile = async (name, object) => {
    const path = join(directory, name + '.json');
    await writeFile(path, JSON.stringify(object), { mode: 0o600 });
    return path;
  };
  const peerAuth = { keyFile: await configFile('peer', { keys: [{ id: 'local', secret: secret() }] }) };
  const common = {
    storage: { endpoint, bucket }, secrets: { keyFile: await configFile('key', { key: secret() }) },
    membership: { ttlSeconds: 5, heartbeatIntervalMs: 500, livenessGraceMs: 3000, listIntervalMs: 500 },
    management: { token: cluster.management },
  };
  cluster.urls.apiserver = 'http://' + loopback(8940);
  const apiConfig = await configFile('api', { ...common,
    control: { listenAddress: loopback(8940), adminCredential: cluster.admin, pollIntervalMs: 250 } });
  async function control(bin) {
    start('api', join(bin, 'coworkerd-apiserver'), ['--config', apiConfig]);
    await eventually('API ready', () => cluster.api('/v1/status'));
  }
  async function boot(node, bin) {
    const i = cluster.nodes.indexOf(node);
    const listenAddress = loopback(8930 + i), peer = loopback(8950 + i);
    cluster.urls[node] = 'http://' + listenAddress;
    const stackDirectory = join(directory, node);
    await mkdir(stackDirectory, { recursive: true });
    const kernel = join(bin, 'coworkerd-threaded');
    let threadedExecutable = kernel;
    if (singleNode && bin === candidate) {
      // Later replace this disposable path while the live node keeps its original descriptor.
      threadedExecutable = join(directory, 'coworkerd-threaded');
      await copyFile(kernel, threadedExecutable);
    }
    const config = await configFile(node, { ...common, peerAuth, nodeId: node, stackDirectory, listenAddress,
      advertisedAddress: peer, peerListenAddress: peer, ingressPlacement: false,
      processPool: { count: 1, threadedExecutable },
      memoryBudgetBytes: 2147483648, quarantineProcesses: 1, hostCheck: { intervalMs: 0 },
      durableObjects: { processes: 1, peers: singleNode ? 0 : 1, versionDrainTimeoutMs: 1000, confirmTimeoutMs: 3000 },
      sandbox: { mode: 'launcher', syscalls: { mode: 'enforce', steady: { mode: 'enforce' } } } });
    const began = performance.now();
    start(node, join(bin, 'coworkerd'), ['--config', config], bin === candidate ? {
      COWORKERD_HOLD_PEER_ACK_FOR_TEST: join(directory, 'hold'),
      COWORKERD_DO_TEST_LIFECYCLE_DIR: directory,
      COWORKERD_CUT_DURABLE_CHANNEL_FOR_TEST: join(directory, 'loss'),
    } : {});
    await eventually(node + ' ready', async () => {
      assert.equal((await request(cluster.urls[node], '/__coworkerd/ready')).status, 200);
      const { processes } = await cluster.state(node);
      assert.ok(processes.entries.length === 3 && processes.entries.every(p => p.state === 'ready'));
    }, { interval: 30 });
    return Math.round(performance.now() - began);
  }
  await control(old);
  await Promise.all(cluster.nodes.map(node => boot(node, old)));
  await waitForDurableMembership(cluster);
  await assertLauncherProcesses(cluster, 'enforce', 'enforce');
  const tenant = await cluster.tenant('upgrade', { maxWorkerMemoryMiB: 256 });
  const db = tenant.path + '/databases/ledger';
  const post = body => ({ method: 'POST', token: tenant.token, body, timeout: 15000 });
  await cluster.waitForChange(tenant.path, (await cluster.api(db, post({}))).change);
  await cluster.api(db + '/query', post([{ sql: 'CREATE TABLE counter (n INTEGER)' }, { sql: 'INSERT INTO counter VALUES (0)' }]));
  await cluster.deploy(tenant, 'child', childSource('child'));
  await cluster.deploy(tenant, 'app', worker, { wrangler });
  const url = node => cluster.urls[node] + '/upgrade/app/';
  const primary = cluster.nodes[0];
  const checked = async (node, path, method = 'GET') => {
    const result = await request(url(node), path, { method, timeout: 8000 });
    assert.equal(result.status, 200, JSON.stringify(result));
    return result.text;
  };
  await eventually('application ready', async () => {
    assert.equal(await checked(primary, 'binding'), 'child');
    for (const kind of ['sql', 'do']) assert.equal(await checked(primary, kind), '0');
  });
  if (singleNode) {
    await cluster.deploy(tenant, 'growth', growth);
    await checkGrowth(cluster, old);
  }
  console.log('ready', bucket);
  await roll(cluster, tenant, url, checked, boot, control);
  if (singleNode) {
    assert.deepEqual(await stop(primary), [0, null]);
    await boot(primary, candidate);
    await eventually('ready for changed-path test', async () => assert.equal(await checked(primary, 'binding'), 'child'));
    await changedPath(cluster, primary, checked);
  }
  for (const result of await Promise.all([...cluster.nodes, 'api'].map(id => stop(id)))) {
    assert.deepEqual(result, [0, null]);
  }
}

async function socket(base) {
  const ws = new WebSocket(base.replace('http:', 'ws:') + 'echo', { handshakeTimeout: 5000 });
  await once(ws, 'open');
  const closed = once(ws, 'close');
  const echo = once(ws, 'message', { signal: AbortSignal.timeout(5000) });
  ws.send('connected');
  assert.equal((await echo)[0].toString(), 'connected');
  return { ws, closed };
}

async function roll(cluster, tenant, url, checked, boot, control) {
  const ack = { do: 0, sql: 0 };
  const primary = cluster.nodes[0];
  async function verify(node) {
    for (const kind of Object.keys(ack)) {
      await eventually(kind + ' acknowledged writes recovered', async () => {
        const n = Number(await checked(node, kind));
        assert.ok(n >= ack[kind], kind + ' lost acknowledged writes');
      });
      const value = Number(await checked(node, kind, 'POST'));
      assert.ok(value > ack[kind]);
      ack[kind] = value;
    }
  }
  await verify(primary);
  for (const bin of [candidate, old]) {
    const direction = bin === candidate ? 'upgrade' : 'rollback';
    for (const node of cluster.nodes) {
      const other = cluster.nodes.find(n => n !== node) ?? node;
      const { closed } = await socket(url(node));
      const log = running.get(node);
      const stream = new TransformStream();
      const writer = stream.writable.getWriter();
      const held = fetch(url(node) + 'hold', { method: 'POST', body: stream.readable, duplex: 'half',
        signal: AbortSignal.timeout(10000) }).then(r => r.text()).catch(e => String(e));
      await writer.write(Buffer.from('begin'));
      await eventually('accepted incomplete request', async () => {
        const { processes } = await cluster.state(node);
        assert.ok(processes.entries.some(p => p.processId === 'p0' && p.inFlight > 0));
      }, { interval: 20, timeout: 4000 });
      const stats = { http: 0, binding: 0, do: 0, sql: 0, unavailable: {}, transport: 0 };
      let done = false, lastOK, gapMs, firstFailure, failure;
      const load = async (target, path, method) => {
        while (!done) {
          // Each iteration is a fresh operation. Never resubmit a failed write.
          const response = await request(url(target), path, { method, timeout: 4000 }).catch(() => null);
          const now = performance.now();
          if (!response) ++stats.transport;
          else if (response.status !== 200) {
            stats.unavailable[response.status] = (stats.unavailable[response.status] ?? 0) + 1;
          } else {
            ++stats[path];
            if (method === 'POST') {
              const value = Number(response.text);
              assert.ok(Number.isSafeInteger(value) && value > ack[path]);
              ack[path] = value;
            } else assert.equal(response.text, path === 'binding' ? 'child' : 'ok');
          }
          if (path === 'http') {
            if (response?.status === 200) {
              if (firstFailure && !gapMs) gapMs = Math.round(now - lastOK);
              lastOK = now;
            } else if (!firstFailure) firstFailure = now;
          }
          await delay(method === 'POST' ? 120 : 25);
        }
      };
      const traffic = Promise.all([load(node, 'http'), load(other, 'binding'),
        load(other, 'do', 'POST'), load(other, 'sql', 'POST')]).catch(e => { failure = e; });
      try {
        await eventually('live traffic', () => assert.ok(stats.http && stats.binding && stats.do && stats.sql));
        assert.equal(await checked(node, 'background?' + direction), 'accepted');
        const began = performance.now();
        const stopped = stop(node);
        const announced = await eventually('drain started', () => {
          const line = log.log.split('\n').slice(0, -1).find(l => l.startsWith('[server-drain] '));
          assert.ok(line);
          const event = JSON.parse(line.slice('[server-drain] '.length));
          assert.equal(event.event, 'announce');
          return event.atUnixMs;
        }, { interval: 10, timeout: 3000 });
        await writer.close();
        assert.equal(await held, 'child', 'accepted subcall during drain');
        assert.deepEqual(await stopped, [0, null]);
        const closeCode = (await closed)[0];
        assert.equal(closeCode, 1001);
        const output = await readFile(join(cluster.directory, node, 'logs', 'workerd.log'), 'utf8');
        const task = output.match(new RegExp('background-child-' + direction + '-([0-9]+)'));
        assert.ok(task, 'waitUntil subcall missing: ' + output.slice(-500));
        const backgroundAfterDrainMs = Number(task[1]) - announced;
        assert.ok(backgroundAfterDrainMs > 0, 'waitUntil started its subcall before the drain announcement');
        const readyMs = await boot(node, bin);
        const elapsedMs = Math.round(performance.now() - began);
        await waitForDurableMembership(cluster);
        await assertLauncherProcesses(cluster, 'enforce', 'enforce');
        await eventually('first successful request', () => assert.ok(gapMs));
        const again = await socket(url(node));
        again.ws.close();
        await again.closed;
        console.log(JSON.stringify({ nodes: cluster.nodes.length, direction, node, readyMs, elapsedMs, gapMs,
          closeCode, reconnect: true, backgroundAfterDrainMs, ...stats }));
      } finally {
        done = true;
        await traffic;
      }
      if (failure) throw failure;
      assert.ok(Object.keys(stats.unavailable).every(code => code === '503'), JSON.stringify(stats));
      await verify(node);
      await eventually('mixed summaries', async () => {
        const { nodes } = await cluster.api('/v1/nodes');
        for (const id of cluster.nodes) {
          const member = nodes.find(n => n.nodeId === id);
          assert.ok(member?.reachable && member.processes.length === 3);
          assert.equal(typeof member.rotation, 'object');
          for (const p of member.processes) {
            assert.ok(Number.isSafeInteger(p.rotationCount) && p.rotationCount >= 0);
            if (bin === candidate && id === node) assert.equal(p.rotationCount, 0);
          }
        }
      });
    }
    console.log('Verified counters', JSON.stringify({ nodes: cluster.nodes.length, direction, ...ack }));
    await stop('api');
    await control(bin);
    if (bin === candidate) {
      if (cluster.nodes.length === 1) await checkGrowth(cluster, candidate);
      await applicationChanges(cluster, tenant, checked);
      await storageFaults(cluster, tenant, checked);
      await verify(primary);
    }
  }
}

// Run before raising any Worker limit. The old process cap could
// reject a growth before the isolate allocator saw it.
const growth = `
export default { fetch(request) {
  const path = new URL(request.url).pathname.split('/').pop();
  const memory = new WebAssembly.Memory({ initial: 1, maximum: path === 'declared' ? 2048 : 65536 });
  try {
    memory.grow(path === 'within' ? 1536 : 2048);
  } catch (err) {
    if (!(err instanceof RangeError)) throw err;
    memory.grow(15);
  }
  return new Response(String(memory.buffer.byteLength));
} };`;

async function checkGrowth(cluster, bin) {
  const node = cluster.nodes[0];
  const { configuration, entries } = (await cluster.state(node)).processes;
  assert.equal(configuration.memoryLimitMiB, 128);
  const cap = bin === old ? 128 : configuration.v8Sandbox?.mode === 'guard-regions' ? 1024 : 4096;
  assert.equal(entries.find(p => p.processId === 'p0').sandbox.wasmMemoryCapMiB, cap);
  const run = path => request(cluster.urls[node], '/upgrade/growth/' + path);
  const fallback = { status: 200, text: '1048576' };
  const over = await run('over');
  if (bin === old) assert.deepEqual(over, fallback);
  else {
    assert.equal(over.status, 503);
    assert.equal(JSON.parse(over.text).code, 'MEMORY_LIMIT_EXCEEDED');
  }
  const declared = await run('declared');
  assert.deepEqual(declared, fallback);
  const within = await run('within');
  assert.deepEqual(within, { status: 200, text: String(1537 * 65536) });
  const pids = list => list.map(p => [p.processId, p.pid, p.generation]);
  assert.deepEqual(pids((await cluster.state(node)).processes.entries), pids(entries));
  console.log('Wasm growth', JSON.stringify({ cap, over: bin === old ? over.text : JSON.parse(over.text).code,
    declared: declared.text, within: within.text }));
}

async function applicationChanges(cluster, tenant, checked) {
  const processes = () => Promise.all(cluster.nodes.map(async node =>
    (await cluster.state(node)).processes.entries.map(p => [p.processId, p.pid, p.generation, p.state])));
  const before = await processes();
  // (module (func (export "add") (param i32 i32) (result i32) local.get 0 local.get 1 i32.add)
  //         (memory (export "memory") 1 4096))
  const binary = Buffer.from('0061736d0100000001070160027f7f017f0302010005050101018020' +
    '071002036164640000066d656d6f727902000a09010700200020016a0b', 'hex');
  const wasm = `
    import code from './add.wasm';
    export default { fetch() {
      const {add, memory} = new WebAssembly.Instance(code).exports;
      memory.grow(add(7, 8));
      return new Response(String(memory.buffer.byteLength));
    } };`;
  await cluster.waitForChange(tenant.path, await cluster.deploy(tenant, 'wasm', wasm, { files: { 'add.wasm': binary } }));
  const verify = async value => {
    for (const node of cluster.nodes) {
      assert.deepEqual(await request(cluster.urls[node], '/upgrade/wasm'), { status: 200, text: '1048576' });
      const { processes: { configuration, entries } } = await cluster.state(node);
      const ceiling = configuration.v8Sandbox?.mode === 'guard-regions' ? 1024 : 4096;
      assert.equal(configuration.wasmMemoryCapMiB, ceiling);
      assert.ok(entries.every(p => p.sandbox.wasmMemoryCapMiB === ceiling));
      assert.equal(await checked(node, 'binding'), value);
    }
    assert.deepEqual(await processes(), before);
  };
  await verify('child');
  await cluster.waitForChange(tenant.path, await cluster.deploy(tenant, 'child', childSource('v2'), { version: 'v2' }));
  await verify('v2');
  const path = tenant.path + '/workers/child';
  for (const [suffix, method, body] of [['/versions/v1:activate', 'POST'], ['', 'PATCH', { limits: { memoryMiB: 256 } }]]) {
    const { change } = await cluster.api(path + suffix, { method, body, token: tenant.token });
    await cluster.waitForChange(tenant.path, change);
    await verify('child');
  }
  for (const node of cluster.nodes) {
    const limits = (await cluster.state(node)).tenants.tenants[tenant.name].workerLimits;
    assert.equal(limits.find(row => row.workerId === 'upgrade/child')?.applied?.memoryMiB, 256);
  }
  console.log('Stable application processes', JSON.stringify(before));
}

async function storageFaults(cluster, tenant, checked) {
  const node = cluster.nodes[0];
  const base = cluster.urls[node] + '/upgrade/app/';
  const state = async owner => (await cluster.state(owner)).processes.entries.find(p => p.processId === 'd0');
  const log = owner => running.get(owner).log;
  const recovered = async (owner, before, reason) => {
    const after = await eventually('ready after ' + reason, async () => {
      const current = await state(owner);
      assert.equal(current.state, 'ready');
      assert.equal(current.generation, before.generation + 1);
      return current;
    }, { timeout: 50000 });
    assert.equal(after.lastExitedGeneration, before.generation);
    assert.equal(after.restartCount, before.restartCount + 1);
    assert.notEqual(after.pid, before.pid);
    if (reason !== 'crash') assert.ok(after.lastReason.startsWith(reason), after.lastReason);
    const events = log(owner).split('\n').filter(l => l.startsWith('[process] ')).map(l => JSON.parse(l.slice(10)))
      .filter(e => e.processId === 'd0' && ['exit', 'reap', 'storage-released', 'spawn', 'ready'].includes(e.event))
      .slice(-5).map(e => [e.event, e.generation]);
    assert.deepEqual(events, ['exit', 'reap', 'storage-released', 'spawn', 'ready'].map(
      (name, i) => [name, i < 3 ? before.generation : after.generation]));
    console.log(JSON.stringify({ owner, reason: after.lastReason, events }));
    return after;
  };
  let value = Number(await checked(node, 'do', 'POST'));
  const check = async () => {
    await eventually('recover acknowledged writes', async () => assert.equal(Number(await checked(node, 'do')), value));
    assert.equal(Number(await checked(node, 'do', 'POST')), ++value);
  };
  if (cluster.nodes.length > 1) {
    // Stop the owner between a real replicated WAL append and the reply.
    const gate = join(cluster.directory, 'hold');
    await writeFile(gate, '');
    const pending = request(base, 'do', { method: 'POST', timeout: 12000 }).catch(e => ({ error: e.message }));
    let owner, before;
    try {
      await eventually('replica holding a positive acknowledgement', async () => {
        const all = await Promise.all(cluster.nodes.map(n => cluster.state(n)));
        assert.ok(all.some(s => s.durableLog.peers.heldAcksForTest > 0));
        const owners = cluster.nodes.filter((_, i) => all[i].processes.entries.some(p => p.processId === 'd0' && p.inFlight > 0));
        assert.equal(owners.length, 1);
        owner = owners[0];
        before = await state(owner);
      }, { interval: 20, timeout: 2500 });
      process.kill(before.pid, 'SIGKILL');
      await eventually('writer reaped', async () => assert.equal((await state(owner)).lastExitedGeneration, before.generation));
    } finally { await rm(gate); }
    const response = await pending;
    console.log('Interrupted write', JSON.stringify(response).slice(0, 300));
    assert.equal(response.status, 503);
    assert.equal(JSON.parse(response.text).code, 'RESULT_UNCERTAIN');
    const after = await recovered(owner, before, 'crash');
    assert.equal(after.dispatchedCount, 0, 'the successor did not replay the interrupted request');
    const found = await eventually('read after uncertain write', async () => Number(await checked(node, 'do')));
    assert.ok(found === value || found === value + 1);
    value = found;
    await check();
    console.log('Recovered uncertain write', JSON.stringify({ found, nextAcknowledged: value, successorDispatches: after.dispatchedCount }));
    return;
  }

  const loss = join(cluster.directory, 'loss');
  let child = await state(node);
  for (const stopped of [false, true]) {
    // The write response can reach the client before dispatch accounting settles.
    const before = await eventually('acknowledged writer is idle', async () => {
      const current = await state(node);
      assert.equal(current.generation, child.generation);
      assert.equal(current.state, 'ready');
      assert.equal(current.inFlight, 0);
      return current;
    }, { interval: 20, timeout: 3000 });
    if (stopped) process.kill(before.pid, 'SIGSTOP');
    const start = performance.now();
    try {
      await writeFile(loss, 'd0-' + before.generation);
      child = await recovered(node, before, 'channel');
    } finally {
      await rm(loss, { force: true });
      if (stopped && (await state(node)).pid === before.pid) process.kill(before.pid, 'SIGCONT');
    }
    // A lost channel removes only the online close wait. A stopped
    // writer still cannot provide a fresh local drain observation.
    assert.equal(child.lastReason, stopped ? 'channel: drain timeout' : 'channel');
    await check();
    const elapsedMs = Math.round(performance.now() - start);
    console.log('WAL cut through read and write', JSON.stringify({ stopped, elapsedMs, value }));
    if (stopped) assert.ok(elapsedMs >= 30000 && elapsedMs < 45000);
    else assert.ok(elapsedMs < 10000, 'idle writer waited for an impossible close acknowledgement');
  }
  const report = join(cluster.directory, 'unconfirmed-close-d0-' + child.generation);
  await writeFile(report, '');
  child = await recovered(node, child, 'unconfirmed-close');
  await check();
  await writeFile(report, '');
  await delay(1000);
  assert.equal((await state(node)).pid, child.pid);
  await rm(report);

  // Activation changes the definition of the same object. Its old writer
  // cannot acknowledge close while stopped, even after the definition deadline.
  await cluster.deploy(tenant, 'app', worker.replace("new Response('ok')", "new Response('v2')"),
    { wrangler, version: 'v2', activate: false });
  const activate = async version => {
    const { change } = await cluster.api(tenant.path + '/workers/app/versions/' + version + ':activate',
      { method: 'POST', token: tenant.token });
    await cluster.waitForChange(tenant.path, change);
  };
  await check();
  process.kill(child.pid, 'SIGSTOP');
  try {
    await activate('v2');
    await eventually('old definition cannot confirm close', async () => {
      assert.equal(await checked(node, 'http'), 'v2');
      const refused = await request(base, 'do', { timeout: 1500 });
      assert.notEqual(refused.status, 200);
      assert.match(log(node), /DO_VERSION_DRAINING/);
      assert.equal((await state(node)).lastReason, 'object-definition-drain');
    }, { timeout: 15000 });
    assert.equal((await state(node)).pid, child.pid);
    await recovered(node, child, 'object-definition-drain');
  } finally {
    if ((await state(node)).pid === child.pid) process.kill(child.pid, 'SIGCONT');
  }
  await check();
  await activate('v1');
  await check();
}

async function changedPath(cluster, node, checked) {
  // A sandbox bind needs a path to the pinned inode. Refuse each affected
  // slot permanently if it disappears. The other children keep serving.
  const executable = join(cluster.directory, 'coworkerd-threaded');
  const original = (await cluster.state(node)).processes.entries;
  await assertLauncherProcesses(cluster, 'enforce', 'enforce');
  await copyFile('/bin/false', executable + '.new');
  await rename(executable + '.new', executable);
  await delay(1200);
  for (const id of ['q0', 'd0', 'p0']) {
    const p = original.find(row => row.processId === id);
    const slot = async () => (await cluster.state(node)).processes.entries.find(row => row.processId === id);
    assert.ok(Number.isSafeInteger(p.pid) && p.pid > 1);
    assert.equal((await slot()).pid, p.pid);
    process.kill(p.pid, 'SIGKILL');
    await eventually('refuse a different executable for ' + id, async () => {
      const next = await slot();
      assert.equal(next.generation, p.generation);
      assert.equal(next.pid, 0);
      assert.equal(next.lastExitCategory, 'configuration');
      assert.match(next.lastReason, /restart the node/);
    });
    if (id !== 'p0') assert.equal(await checked(node, 'binding'), 'child');
    if (id === 'q0') assert.ok(Number(await checked(node, 'do', 'POST')) > 0);
  }
  await delay(1200);
  for (const p of (await cluster.state(node)).processes.entries) {
    assert.equal(p.pid, 0);
    assert.equal(p.generation, original.find(row => row.processId === p.processId).generation);
  }
  console.log('All three launcher slots refused a changed executable without retrying');
}

try {
  start('store', weed, ['mini', '-ip=127.0.0.1', '-ip.bind=127.0.0.1', '-dir=' + root, '-bucket=three,single',
    '-admin.ui=false', '-volume.max=20', '-master.volumeSizeLimitMB=128']);
  await eventually('local S3', async () => assert.ok((await fetch(endpoint)).status < 500));
  await exercise(false);
  await exercise(true);
} catch (error) {
  for (const [id, child] of running) console.error(id, child.log.slice(-2400));
  throw error;
} finally {
  await Promise.all([...running.keys()].map(id => stop(id, 'SIGKILL')));
  await rm(root, { recursive: true, force: true });
}
