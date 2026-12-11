import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { appendFile, mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { get } from 'node:http';
import { createRequire } from 'node:module';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { Cluster, eventually, request } from './cluster.mjs';

const routes = ['local-websocket', 'forwarded-websocket', 'durable-websocket',
  'stateless-upstream', 'durable-upstream'];
const [kernelArg, route, output, limitArg = '8192', ...extra] = process.argv.slice(2);
const limit = Number(limitArg);
assert.ok(kernelArg && routes.includes(route) && output && !extra.length &&
  Number.isSafeInteger(limit) && limit >= 128 && limit <= 8192,
  'Usage: node tests/cluster/waiting-route-capacity.mjs <verified-kernel> <route> <new-jsonl> [128–8192 offers]');

const slow = route.endsWith('upstream');
const durable = route.startsWith('durable');
const forwarded = route === 'forwarded-websocket';
const tenantName = 'waiting-capacity';
const originAlias = 'waiting-origin';
const originImage = 'node:22-trixie';
const nodeBytes = 2 * 1024 ** 3;
const nofile = Number(process.env.COWORKERD_FILL_NOFILE ?? 0);
assert.ok(Number.isSafeInteger(nofile) && nofile >= 0, 'Invalid container descriptor limit');
const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
const controller = new AbortController();
for (const name of ['SIGINT', 'SIGTERM']) {
  process.once(name, () => controller.abort(new Error('Interrupted by ' + name)));
}
const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(360_000)]);
const timed = () => AbortSignal.any([signal, AbortSignal.timeout(4000)]);
const cluster = new Cluster(await mkdtemp(join(tmpdir(), 'coworkerd-waiting-route-')), resolve(kernelArg), signal, {
  singleNode: !forwarded,
  nodeComposeResources: { mem_limit: nodeBytes, memswap_limit: nodeBytes, cpus: 2,
    ...(nofile && { ulimits: { nofile: { soft: nofile, hard: nofile } } }) },
  configureNode: () => ({
    ingressPlacement: undefined,
    processPool: undefined,
    ...(slow && { egress: {
      clusterAddresses: ['apiserver:8940'],
    } }),
  }),
});
const [ingress, peer] = cluster.nodes;
const execution = forwarded ? peer : ingress;
const originName = cluster.project + '-origin';
const sockets = new Map();
const httpClients = new Map();
const closing = new Set();
const releaseCloses = [];
const replies = [];
const unexpected = [];
const probeCloses = [];
let originUrl, probeUrl, loadUrl, probeSocket, originStarted = false;
let offered = 0;
let socketReceipts = 0;

await writeFile(output, '', { flag: 'wx' });
const record = (stage, data) => appendFile(output, JSON.stringify({ stage, at: new Date().toISOString(), ...data }) + '\n');

const handlers = `
function socketResponse(owner) {
  const [client, server] = Object.values(new WebSocketPair());
  server.accept();
  server.addEventListener('message', event => server.send(event.data));
  server.addEventListener('close', event => server.close(event.code, event.reason));
  return new Response(null, { status: 101, webSocket: client, headers: { 'x-owner': owner } });
}
async function serve(request, owner) {
  const path = new URL(request.url).pathname;
  if (path.includes('/wait/')) {
    try {
      return await fetch('http://${originAlias}:8080/hold/' + path.split('/').at(-1));
    } catch (error) {
      return Response.json({
        code: 'WORKER_SUBREQUEST_FAILED', exception: error.name, reason: error.message, dispatched: true,
      }, { status: 502 });
    }
  }
  if (request.headers.get('Upgrade') === 'websocket') return socketResponse(owner);
  return new Response(owner);
}
`;
const worker = durable ? handlers + `
import { DurableObject } from 'cloudflare:workers';
export class Home extends DurableObject {
  id;
  fetch(request) {
    this.id ??= crypto.randomUUID();
    return serve(request, this.id);
  }
}
export default { fetch(request, env) {
  return env.HOME.getByName('warm-home').fetch(request);
} };
` : handlers + `
export default { fetch(request) { return serve(request, request.cf.nodeId); } };
`;
const bindings = { wrangler: { migrations: [{ tag: 'v1', new_sqlite_classes: ['Home'] }],
  durable_objects: { bindings: [{ name: 'HOME', class_name: 'Home' }] } } };

const origin = `
const { createServer } = require('node:http');
const waiting = new Map();
let arrivals = 0;
let releases = 0;
let dropped = 0;
createServer((req, res) => {
  const [, action, id] = req.url.split('/');
  if (action === 'hold' && /^\\d+$/.test(id) && !waiting.has(id)) {
    arrivals++;
    waiting.set(id, { res, at: Date.now() });
    res.once('close', () => { if (waiting.delete(id)) dropped++; });
    return;
  }
  if (action === 'release') {
    for (const [heldId, { res: held }] of waiting) {
      waiting.delete(heldId);
      releases++;
      held.end(heldId);
    }
  }
  res.setHeader('Content-Type', 'application/json');
  res.end(JSON.stringify({ arrivals, releases, dropped,
    held: [...waiting].map(([id, { at }]) => ({ id: Number(id), at })) }));
}).listen(8080, '0.0.0.0');
`;

function workerName() {
  if (!forwarded) return 'load';
  const rank = (name, node) => createHash('sha256').update(`${tenantName}/${name}\0${node}`).digest().readBigUInt64BE();
  for (let i = 0; ; i++) {
    const name = 'load-' + i;
    if (cluster.nodes.every(node => node === execution || rank(name, execution) > rank(name, node))) return name;
  }
}

function openSocket(url, id) {
  return new Promise(resolveOpen => {
    const started = performance.now();
    const socket = new WebSocket(url.replace(/^http/, 'ws'), { handshakeTimeout: 4000, perMessageDeflate: false });
    let owner, settled = false;
    const finish = data => {
      if (settled) return;
      settled = true;
      resolveOpen({ id, sequence: ++socketReceipts, at: Date.now(),
        elapsedMs: performance.now() - started, ...data });
    };
    socket.once('upgrade', response => { owner = response.headers['x-owner']; });
    socket.once('open', () => {
      if (id !== null) {
        sockets.set(id, { socket, owner });
        socket.once('close', (code, reason) => {
          if (!closing.has(id)) unexpected.push({ id, code, reason: reason.toString(), at: Date.now() });
        });
      }
      finish({ outcome: 'open', owner, ...(id === null && { socket }), heldAtReceipt: sockets.size });
    });
    socket.on('error', error => {
      finish({ outcome: 'error', error: error.message, heldAtReceipt: sockets.size });
    });
    socket.once('unexpected-response', (_request, response) => {
      response.setEncoding('utf8');
      let body = '';
      response.on('data', chunk => { body += chunk; });
      response.once('end', () => {
        finish({ outcome: 'http', status: response.statusCode, body, heldAtReceipt: sockets.size });
        socket.terminate();
      });
      response.once('error', error => {
        finish({ outcome: 'error', error: error.message, heldAtReceipt: sockets.size });
        socket.terminate();
      });
    });
  });
}

function openWait(id) {
  const started = performance.now();
  const client = get(loadUrl + '/wait/' + id, { agent: false, signal }, response => {
    response.setEncoding('utf8');
    let body = '';
    response.on('data', chunk => { body += chunk; });
    response.on('end', () => replies.push({
      id, at: Date.now(), status: response.statusCode, body, elapsedMs: performance.now() - started,
    }));
    response.on('error', error => unexpected.push({ id, error: error.message }));
  });
  client.on('error', error => { if (!signal.aborted) unexpected.push({ id, error: error.message }); });
  httpClients.set(id, client);
}

async function upstream(action) {
  const response = await fetch(originUrl + '/' + action, { signal: timed() });
  assert.equal(response.status, 200);
  return response.json();
}

async function echo(socket, text) {
  assert.equal(socket.readyState, WebSocket.OPEN);
  const message = once(socket, 'message', { signal: timed() });
  socket.send(text);
  const [data, binary] = await message;
  assert.equal(binary, false);
  assert.equal(data.toString(), text);
}

async function openProbe() {
  const result = await openSocket(probeUrl, null);
  assert.equal(result.outcome, 'open', JSON.stringify(result));
  result.socket.once('close', (code, reason) =>
    probeCloses.push({ code, reason: reason.toString(), at: Date.now() }));
  return result.socket;
}

async function probes(label) {
  const [plain, sameRoute, socket] = await Promise.allSettled([
    request(probeUrl, '/', { timeout: 4000 }),
    request(loadUrl, '/', { timeout: 4000 }),
    echo(probeSocket, label),
  ]);
  const result = item => item.status === 'fulfilled' ? item.value ?? { echo: label } : { error: String(item.reason) };
  return { plain: result(plain), sameRoute: result(sameRoute), socket: result(socket) };
}

const resourceCommand = `
  for metric in memory.max memory.current memory.swap.max memory.events; do
    printf '%s ' "$metric"; tr '\\n' ';' < "/sys/fs/cgroup/$metric"; printf '\\n'
  done
  for pid do
    printf 'pid %s ' "$pid"
    awk '/^(Rss|Pss):/ {printf "%s%s ", $1, $2}' "/proc/$pid/smaps_rollup"
    awk '/^Threads:/ {printf "Threads:%s ", $2}' "/proc/$pid/status"
    printf 'Fds:%s ' "$(ls -U "/proc/$pid/fd" | wc -l)"
    awk '/^Max open files / {printf "FdsSoft:%s FdsHard:%s\\n", $4, $5}' "/proc/$pid/limits"
  done
`;

async function nodeSample(node, repeats) {
  const state = await cluster.state(node);
  const entries = state.processes.entries.filter(entry =>
    entry.state === 'ready' && ['ordinary', 'durable'].includes(entry.processClass));
  const identities = [{ processClass: 'daemon', ...state.server }, ...entries]
    .map(({ processClass, processId, pid, generation, binarySha256 }) =>
      ({ processClass, processId, pid, generation, binarySha256 }));
  const raw = [];
  for (let i = 0; i < repeats; i++) {
    const text = await cluster.compose(['exec', '-T', node, 'sh', '-ec', resourceCommand,
      'sample', ...identities.map(entry => String(entry.pid))]);
    const processes = {};
    const cgroup = {};
    for (const line of text.split('\n')) {
      if (line.startsWith('pid ')) {
        const [, pid, ...fields] = line.trim().split(/\s+/);
        processes[pid] = Object.fromEntries(fields.map(field => {
          const [key, value] = field.split(':');
          return [key, Number(value)];
        }));
      } else {
        const split = line.indexOf(' ');
        cgroup[line.slice(0, split)] = line.slice(split + 1);
      }
    }
    assert.equal(cgroup['memory.max'], nodeBytes + ';');
    assert.equal(cgroup['memory.swap.max'], '0;');
    assert.match(cgroup['memory.events'], /(?:^|;)oom_kill 0;/);
    assert.deepEqual(Object.keys(processes).map(Number).sort((a, b) => a - b),
      identities.map(item => item.pid).sort((a, b) => a - b));
    for (const values of Object.values(processes)) {
      for (const name of ['Rss', 'Pss', 'Threads', 'Fds', 'FdsSoft', 'FdsHard']) {
        assert.ok(Number.isFinite(values[name]), 'Invalid process metric ' + name);
      }
    }
    raw.push({ processes, cgroup });
  }
  return { node, identities, raw, placement: state.placement.inFlight,
    nativeMemory: state.processes.nativeExecutionMemory, memory: state.memory,
    webSockets: state.webSockets, egress: state.egress?.tenants?.[tenantName],
    children: entries.map(({ pid, openContexts, lifecycle }) =>
      ({ pid, openContexts, resourceBudget: lifecycle?.resourceBudget, durableAdmission: lifecycle?.durableAdmission })) };
}

function replacedProcess({ code, reason }) {
  return code === 1001 && reason === 'the process is being replaced';
}

async function sample(stage, held, repeats = 3, allowRetirement = false) {
  const relevantNodes = forwarded ? [ingress, execution] : [ingress];
  const snapshots = await Promise.all(relevantNodes.map(node => nodeSample(node, repeats)));
  assert.deepEqual(allowRetirement ? unexpected.filter(item => !replacedProcess(item)) : unexpected, []);
  if (!slow) {
    const ingressSample = snapshots[0];
    const executionSample = snapshots.at(-1);
    const open = ingressSample.webSockets.ingress.open;
    if (allowRetirement) {
      assert.ok(open <= held + 1, 'retirement can close measured sockets');
    } else {
      assert.equal(open, held + 1, 'load plus the independent ingress socket');
    }
    assert.equal(ingressSample.webSockets.parked, 0);
    if (!allowRetirement) {
      assert.ok(executionSample.webSockets.execution.open >= held, 'load reached the execution node');
    }
  } else {
    const after = await upstream('snapshot');
    assert.equal(after.held.length, held, 'the origin waits stayed live during sampling');
    assert.equal(after.dropped, 0);
  }
  await record(stage, { held, snapshots });
  return snapshots;
}

function namedRefusal(response) {
  if (![502, 503].includes(response.status)) return null;
  try {
    const receipt = JSON.parse(response.body);
    const matches = [receipt, ...(receipt.attempts ?? []).map(attempt => attempt.failure)]
      .filter(failure => {
        const reason = failure?.reason ?? '';
        return receipt.code === 'WORKER_SUBREQUEST_FAILED'
          ? /EGRESS_FAILED: node (?:egress memory|descriptors)/.test(reason)
          : /memory|descriptor|mailbox-bytes/i.test(reason);
      });
    return matches.length ? { receipt, matches } : null;
  } catch {
    return null;
  }
}

async function peerRefusal(name, since) {
  const logs = await cluster.compose(['logs', '--since', since, '--no-color', '--no-log-prefix', execution],
    { maxBuffer: 16 * 1024 * 1024 });
  return logs.split('\n').filter(line => line.startsWith('[refusal] ')).map(line => JSON.parse(line.slice(10)))
    .find(row => row.source === 'peerIngress' && row.target?.startsWith(tenantName + '/' + name + '@') &&
      row.failure.dispatched === false && /memory|descriptor/i.test(row.failure.reason));
}

async function processEvents() {
  const observers = forwarded ? [ingress, execution] : [ingress];
  for (const node of observers) {
    let events = [];
    let captureError;
    try {
      await eventually('retiring ordinary processes logged their exit', async () => {
        const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node],
          { maxBuffer: 32 * 1024 * 1024, cleanup: true });
        events = logs.split('\n').flatMap(line => {
          const prefix = ['[process] ', '[process-rotation] '].find(value => line.startsWith(value));
          return prefix ? [{ type: prefix.trim(), ...JSON.parse(line.slice(prefix.length)) }] : [];
        });
        const exits = new Set(events.filter(event => event.type === '[process]' && event.event === 'exit')
          .map(event => `${event.processId}/${event.generation}`));
        const ordinaryRotations = events.filter(event =>
          event.type === '[process-rotation]' && event.event === 'start' && /^p\d+$/.test(event.processId));
        assert.ok(ordinaryRotations.every(event => exits.has(`${event.processId}/${event.oldGeneration}`)));
      }, { timeout: 15_000, interval: 500 });
    } catch (error) {
      captureError = String(error);
    }
    await record('process-events', { node, events, captureError });
  }
}

async function closeOneLoadSocket(id, socket) {
  if (socket.readyState === WebSocket.CLOSED) {
    sockets.delete(id);
    return;
  }
  closing.add(id);
  const closed = once(socket, 'close', { signal: timed() });
  socket.close(1000, 'done');
  const [code, reason] = await closed;
  const outcome = { id, code, reason: reason.toString() };
  if (code !== 1000) releaseCloses.push(outcome);
  assert.ok(code === 1000 || replacedProcess(outcome), JSON.stringify(outcome));
  sockets.delete(id);
}

async function closeLoadSockets() {
  const live = [...sockets].filter(([, value]) => value.socket.readyState === WebSocket.OPEN);
  for (let i = 0; i < live.length; i += 64) {
    await Promise.all(live.slice(i, i + 64).map(([id, { socket }]) => closeOneLoadSocket(id, socket)));
  }
}

async function waitBatch(count) {
  const ids = Array.from({ length: count }, () => ++offered);
  ids.forEach(openWait);
  return eventually('every offered call reached the origin or returned a receipt', async () => {
    const state = await upstream('snapshot');
    const observed = new Set([...state.held, ...replies].map(call => call.id));
    assert.deepEqual(unexpected, []);
    assert.equal(state.dropped, 0, 'no waiting call expired during fill');
    assert.ok(ids.every(id => observed.has(id)));
    return state;
  }, { timeout: 4000, interval: 30 });
}

try {
  const testSha = createHash('sha256').update(await readFile(new URL(import.meta.url))).digest('hex');
  const image = cluster.releaseImage ?? cluster.image;
  const engine = await cluster.command('docker', ['info', '--format',
    '{{.OSType}} {{.Architecture}} {{.MemTotal}} {{.NCPU}} {{.KernelVersion}} {{.ServerVersion}}']);
  assert.ok(engine.startsWith('linux '));
  await record('setup', { route, execution, ingress, project: cluster.project, testSha, engine, nodeBytes, limit, nofile });
  await cluster.start();
  await record('images', { product: await cluster.command('docker', ['image', 'inspect', '--format', '{{.Id}}', image]) });
  if (slow) {
    // Publish the sampler on loopback. The Worker resolves the origin's alias
    // on the backend network, whose isolated bridge has no host route.
    await cluster.command('docker', ['run', '--detach', '--rm', '--name', originName,
      '--network', cluster.project + '_frontend', '--publish', '127.0.0.1::8080',
      originImage, 'node', '-e', origin]);
    originStarted = true;
    await cluster.command('docker', ['network', 'connect', '--alias', originAlias,
      cluster.project + '_backend', originName]);
    originUrl = 'http://' + await cluster.command('docker', ['port', originName, '8080/tcp']);
    const used = await cluster.command('docker', ['inspect', '--format', '{{.Image}}', originName]);
    await record('origin', { image: used, sourceSha256: createHash('sha256').update(origin).digest('hex') });
    await eventually('private upstream ready', () => upstream('snapshot'));
  }
  const tenant = await cluster.tenant(tenantName);
  if (slow) await cluster.grantPrivateNetwork(tenant);
  const name = workerName();
  await cluster.deploy(tenant, name, worker, durable ? bindings : {});
  await cluster.deploy(tenant, 'probe', handlers + 'export default { fetch(req) { return serve(req, "probe"); } };');
  loadUrl = cluster.urls[ingress] + '/' + tenant.name + '/' + name;
  probeUrl = cluster.urls[ingress] + '/' + tenant.name + '/probe';
  const warm = await eventually('load route ready on its intended owner', async () => {
    const response = await request(loadUrl, '/');
    assert.equal(response.status, 200);
    if (durable) assert.match(response.text, /^[a-f0-9-]{36}$/);
    else assert.equal(response.text, execution);
    return response.text;
  });
  probeSocket = await eventually('independent WebSocket ready', openProbe);
  const initial = await probes('baseline');
  assert.equal(initial.plain.status, 200);
  assert.deepEqual(initial.socket, { echo: 'baseline' });
  await record('baseline', { warm, initial });
  const since = new Date().toISOString();
  let boundary, held = 0, lastGood = 0, originState, nextProbe = 128;
  let warmSamples, loadedSamples;
  while (offered < limit && !boundary) {
    const target = offered < 32 ? 32 : offered < 128 ? 128 : limit;
    const width = Math.min(target - offered, slow ? 48 : 16);
    if (slow) {
      originState = await waitBatch(width);
      held = originState.held.length;
      const first = replies[0];
      if (first) boundary = { first, heldAtClientReceipt: originState.held.filter(call => call.at <= first.at).length,
        refusal: namedRefusal(first) };
    } else {
      const results = await Promise.all(Array.from({ length: width }, () => openSocket(loadUrl, ++offered)));
      results.sort((a, b) => a.sequence - b.sequence);
      held = [...sockets.values()].filter(value =>
        value.owner === warm && value.socket.readyState === WebSocket.OPEN).length;
      const first = results.find(result => result.outcome !== 'open' || result.owner !== warm);
      if (first) boundary = { first, refusal: namedRefusal(first),
        ...(forwarded && { peerReceipt: await peerRefusal(name, since) }) };
      if (unexpected.length && !boundary) boundary = { existingConnectionClosed: unexpected[0] };
    }
    if (!boundary) {
      lastGood = held;
      if (held === 32) warmSamples = await sample('warm', held);
      if (held === 128) loadedSamples = await sample('loaded', held);
      if (held >= nextProbe) {
        const status = await probes('below-' + held);
        await record('progress', { held, status });
        for (const probe of [status.plain, status.sameRoute]) {
          if (probe.status !== 200) {
            assert.ok(namedRefusal({ status: probe.status, body: probe.text }),
              'Plain traffic stopped for an unnamed reason');
          }
        }
        assert.equal(status.socket.echo, 'below-' + held);
        nextProbe += 256;
      }
      if (!slow) await delay(100, undefined, { signal });
    }
  }
  const status = await probes('first-refusal');
  const firstSocket = [...sockets.values()].find(value =>
    value.owner === warm && value.socket.readyState === WebSocket.OPEN);
  if (firstSocket) {
    status.loadSocket = await echo(firstSocket.socket, 'first-refusal-load-socket')
      .then(() => ({ echo: 'first-refusal-load-socket' }), error => ({ error: String(error) }));
  }
  await record('boundary', { offered, lastGood, held, boundary, status, origin: originState,
    unexpected, probeCloses });
  assert.ok(boundary?.refusal || boundary?.peerReceipt, 'Fill must end in a named memory or descriptor refusal');
  if (slow) {
    assert.ok(held > 0);
    assert.deepEqual(unexpected, []);
  } else if (forwarded) {
    await closeLoadSocketsOutsideOwner(warm);
  }
  const mayReplace = Boolean(boundary.peerReceipt ||
    (route === 'local-websocket' && boundary.refusal.matches.some(failure => /memory/i.test(failure.reason))));
  const full = await sample('full', held, 1, mayReplace);
  if (warmSamples && loadedSamples) {
    await record('slopes', { added: 96, values: slopes(warmSamples, loadedSamples, 96) });
  }
  const releasedAt = performance.now();
  if (slow) {
    await upstream('release');
    await eventually('all confirmed upstream waits replied', async () => {
      for (const { id } of originState.held) {
        assert.ok(replies.some(reply => reply.id === id && reply.status === 200 && reply.body === String(id)));
      }
    }, { timeout: 6000, interval: 50 });
  } else {
    await closeLoadSockets();
  }
  const originalProbe = probeSocket;
  const recovery = await eventually('HTTP and fresh routed waiter work after drain', async () => {
    if (probeSocket.readyState !== WebSocket.OPEN) probeSocket = await openProbe();
    const status = await probes('recovered');
    assert.equal(status.plain.status, 200);
    assert.equal(status.sameRoute.status, 200);
    if (durable) assert.match(status.sameRoute.text, /^[a-f0-9-]{36}$/);
    else if (mayReplace) assert.ok(cluster.nodes.includes(status.sameRoute.text));
    else assert.equal(status.sameRoute.text, warm);
    assert.deepEqual(status.socket, { echo: 'recovered' });
    if (slow) {
      const [front] = full;
      if (front.memory.daemonOrdinaryRefusal) assert.equal((await cluster.state(ingress)).memory.daemonOrdinaryRefusal, null);
    } else {
      const opened = await openSocket(loadUrl, 0);
      await closeLoadSockets();
      if (mayReplace) assert.ok(cluster.nodes.includes(opened.owner), JSON.stringify(opened));
      else assert.equal(opened.owner, status.sameRoute.text);
      status.resumedUpgradeOwner = opened.owner;
    }
    return status;
  });
  if (slow) {
    const next = await waitBatch(1);
    assert.deepEqual(next.held.map(call => call.id), [offered], 'fresh wait reached the same upstream');
    await upstream('release');
    await eventually('fresh wait replied after recovery', () => {
      assert.ok(replies.some(reply => reply.id === offered && reply.status === 200 && reply.body === String(offered)));
    });
  }
  await record('recovery', { recovery, millisecondsFromRelease: performance.now() - releasedAt,
    replacedProbe: probeSocket !== originalProbe, probeCloses, releaseCloses, unexpected,
    replies: replies.map(({ id, status }) => ({ id, status })) });
  await sample('drained', 0, 1, mayReplace);
} catch (error) {
  await cluster.diagnostics(`waiting-${route}`, error);
  await record('failure', { error: String(error), offered, unexpected, probeCloses, replies });
  try {
    const failure = await Promise.all((forwarded ? [ingress, execution] : [ingress])
      .map(node => nodeSample(node, 1)));
    await record('failure-resources', { snapshots: failure });
  } catch (sampleError) {
    await record('failure-sample-error', { error: String(sampleError) });
  }
  throw error;
} finally {
  if (cluster.started) await processEvents();
  for (const { socket } of sockets.values()) socket.terminate();
  probeSocket?.terminate();
  for (const client of httpClients.values()) client.destroy();
  try {
    if (originStarted) await cluster.command('docker', ['rm', '--force', originName], { cleanup: true });
  } finally {
    await cluster.close();
  }
}

async function closeLoadSocketsOutsideOwner(owner) {
  for (const [id, value] of sockets) {
    if (value.owner !== owner) await closeOneLoadSocket(id, value.socket);
  }
}

function slopes(warm, loaded, added) {
  const median = values => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)];
  return loaded.map((high, index) => {
    const low = warm[index];
    const processes = high.identities.map(identity => {
      const { pid } = identity;
      const match = low.identities.find(entry => entry.pid === pid &&
        entry.binarySha256 === identity.binarySha256 && entry.generation === identity.generation);
      const perWait = match ? Object.fromEntries(['Rss', 'Pss', 'Fds', 'Threads'].map(key => [
        key, (median(high.raw.map(row => row.processes[pid][key])) -
          median(low.raw.map(row => row.processes[pid][key]))) / added,
      ])) : null;
      return { identity, perWait };
    });
    return { node: high.node, sameGenerationSet: JSON.stringify(low.identities) === JSON.stringify(high.identities), processes };
  });
}
