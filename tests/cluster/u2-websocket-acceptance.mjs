import assert from 'node:assert/strict';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { appendFile, mkdir, mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { createServer } from 'node:net';
import { join, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { Cluster, eventually, request, waitForDurableMembership } from './cluster.mjs';
import { fixtureStore } from './fixture-store.mjs';
import { worker, deployment } from './u2-websocket-worker.mjs';

const { values } = parseArgs({ options: {
  'target-image': { type: 'string' }, 'target-commit': { type: 'string' }, 'target-hashes': { type: 'string' },
  'old-image': { type: 'string' }, 'old-hashes': { type: 'string' }, 'run-dir': { type: 'string' },
  scenario: { type: 'string', multiple: true }, 'history-rounds': { type: 'string', default: '110' },
  smoke: { type: 'boolean', default: false }, 'self-check': { type: 'boolean' }, help: { type: 'boolean' },
} });

if (values.help) {
  console.log(`node tests/cluster/u2-websocket-acceptance.mjs --target-image LOCAL_TAG --target-commit SHA --target-hashes SHA256_JSON
    --old-image OLD_RELEASE_IMAGE --old-hashes SHA256_JSON --run-dir NEW_DIRECTORY
    [--scenario kill] [--scenario history] [--scenario upgrade] [--smoke --history-rounds 3]
The driver starts isolated three-node Linux arm64 Podman projects. Full history uses at least 110
publication rounds for each of two objects. --smoke only validates the fixture and earns no history acceptance.
--self-check verifies the acknowledgement and readback oracles without a cluster.`);
  process.exit(0);
}

function hash(value) {
  return createHash('sha256').update(value).digest('hex');
}

function checkAcknowledgement(ledger, token, reply) {
  assert.equal(reply.token, token, 'acknowledged message identity');
  assert.equal(reply.number, ledger.rows.length + 1, 'acknowledged row number');
  assert.match(reply.objectId, /^[0-9a-f]{64}$/);
  assert.equal(ledger.objectId ?? reply.objectId, reply.objectId, 'same object after reconnect');
  assert.match(reply.actor, /^[0-9a-f-]{36}$/);
}

function checkReadback(saved, ledger) {
  assert.equal(saved.id, ledger.objectId);
  assert.ok(Array.isArray(saved.rows), 'database rows');
  assert.equal(saved.rows.length, ledger.rows.length, `${ledger.name} row count`);
  for (let i = 0; i < ledger.rows.length; ++i) {
    const expected = ledger.rows[i], actual = saved.rows[i];
    assert.equal(actual.number, expected.number, `row position ${i}`);
    assert.equal(actual.token, expected.token, `row identity ${i}`);
    assert.equal(typeof actual.content, 'string', `row content type ${i}`);
    assert.ok(actual.content === expected.content,
      `row content ${i}: expected ${hash(expected.content)}, got ${hash(actual.content)}`);
  }
}

if (values['self-check']) {
  const id = 'a'.repeat(64);
  const first = { number: 1, token: 'one', content: 'value-one' };
  const second = { number: 2, token: 'two', content: 'value-two' };
  const item = { name: 'oracle', objectId: id, rows: [first, second] };
  const reply = { number: 3, token: 'three', objectId: id, actor: 'a'.repeat(36) };
  checkAcknowledgement(item, 'three', reply);
  checkReadback({ id, rows: [first, second] }, item);
  for (const wrong of [{ ...reply, number: 2 }, { ...reply, token: 'other' }, { ...reply, objectId: 'b'.repeat(64) }]) {
    assert.throws(() => checkAcknowledgement(item, 'three', wrong));
  }
  for (const wrong of [[], [first], [first, second, second], [second, first],
    [first, { ...second, token: 'other' }], [first, { ...second, content: 'different' }]]) {
    assert.throws(() => checkReadback({ id, rows: wrong }, item));
  }
  assert.throws(() => checkReadback({ id: 'b'.repeat(64), rows: [first, second] }, item));
  console.log('U2 acknowledgement/readback self-check: all 12 cases passed');
  process.exit(0);
}

const target = { image: values['target-image'], commit: values['target-commit'] };
const old = { image: values['old-image'] };
const scenarios = values.scenario ?? ['kill', 'history', 'upgrade'];
const rounds = Number(values['history-rounds']);
assert.match(target.image ?? '', /^localhost\/cowc1051u2-[a-z0-9.-]+:[a-z0-9.-]+$/);
assert.ok(values['run-dir'], 'fresh run directory is required');
assert.match(target.commit ?? '', /^[0-9a-f]{40}$/);
assert.ok(new Set(scenarios).size === scenarios.length && scenarios.every(s => ['kill', 'history', 'upgrade'].includes(s)));
assert.ok(Number.isSafeInteger(rounds) && rounds >= (values.smoke ? 2 : 110));
const nodeFiles = ['coworkerd', 'coworkerd-launcher', 'coworkerd-threaded',
  'coworkerd-syscalls-startup.txt', 'coworkerd-syscalls-steady.txt'];
const allFiles = [...nodeFiles, 'coworkerd-apiserver'];
async function loadHashes(path) {
  const hashes = JSON.parse(await readFile(path, 'utf8'));
  for (const file of allFiles) assert.match(hashes[file] ?? '', /^[0-9a-f]{64}$/, `${file} required in hash record`);
  return hashes;
}
target.hashes = await loadHashes(values['target-hashes']);
if (scenarios.includes('upgrade')) {
  assert.match(old.image ?? '', /^(?:ghcr\.io\/coworkerd\/coworkerd@sha256:[0-9a-f]{64}|localhost\/cowc1051u2-0\.7\.2:[a-z0-9.-]+)$/);
  old.hashes = await loadHashes(values['old-hashes']);
}

const root = resolve(values['run-dir']);
await mkdir(root, { recursive: false, mode: 0o700 });
const controller = new AbortController();
process.once('SIGINT', () => controller.abort(new Error('interrupted')));
process.once('SIGTERM', () => controller.abort(new Error('terminated')));
const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');

async function record(event, details = {}) {
  const data = { at: new Date().toISOString(), event, ...details };
  await appendFile(join(root, 'events.jsonl'), JSON.stringify(data) + '\n');
  console.log(JSON.stringify(data));
}

// Reuse the existing cluster fixture while dispatching every container command
// directly to Podman. Do not invoke the Docker executable or change the shared runner.
class LocalCluster extends Cluster {
  constructor(directory, initial) {
    super(directory, undefined, controller.signal, {
      nodeComposeResources: { cpus: 2 },
      configureNode: () => ({ durableObjects: { processes: 1, peers: 2 } }),
    });
    this.project = `cowc1051u2-${randomBytes(5).toString('hex')}`;
    this.image = `localhost/${this.project}:initial`;
    this.releaseImage = initial.image;
    this.env.COWORKERD_VERSION = this.project;
    this.env.COWORKERD_BIND = '127.0.0.1';
    this.env.PODMAN_COMPOSE_PROVIDER = '/opt/homebrew/bin/podman-compose';
    this.env.WRANGLER_SEND_METRICS = 'false';
    this.portReservations = [];
  }

  async commandWithOutput(program, args, options) {
    if (program !== 'docker') return super.commandWithOutput(program, args, options);
    if (args[0] === 'compose') {
      // podman-compose lacks the Docker Compose pull --policy interface.
      // Its up command supports a missing-only pull and resolves all actual services.
      const pull = args.indexOf('pull');
      if (pull !== -1 && args.includes('--policy')) return { stdout: '', stderr: '' };
      const up = args.indexOf('up');
      if (up !== -1) {
        if (!this.backendPrepared) {
          // The shipped backend is internal. Its Docker-specific gateway mode is
          // not a Podman bridge option. Pre-create the same project network with
          // Podman's internal-network semantics and verify that property.
          const backend = `${this.project}_backend`;
          await super.commandWithOutput('podman', ['network', 'create', '--internal',
            '--label', `io.podman.compose.project=${this.project}`,
            '--label', `com.docker.compose.project=${this.project}`, backend], options);
          const result = await super.commandWithOutput('podman', ['network', 'inspect', '--format', '{{.Internal}}', backend], options);
          assert.equal(result.stdout, 'true', 'Podman backend must be internal');
          this.backendPrepared = true;
        }
        if (args.includes('--wait')) {
          // Compose starts by creating every container. The secrets volume
          // subpaths exist only after the one-shot initializer completes.
          // Split startup at that boundary, and check healthy node processes
          // explicitly because Podman Compose waits for exited one-shots to run.
          const prefix = args.slice(0, up + 1);
          const bootstrap = await super.commandWithOutput('podman', [...prefix,
            '--pull', 'missing', '-d', 'secrets', 'storage', 'init'], options);
          await eventually('fresh cluster initialization completes', async () => {
            for (const service of ['secrets', 'init']) {
              const id = await this.containerId(service);
              const state = JSON.parse(await this.command('podman', ['inspect', '--format', '{{json .State}}', id]));
              assert.equal(state.Running, false, `${service} completed`);
              assert.equal(state.ExitCode, 0, `${service} successful`);
            }
          }, { timeout: 120000, interval: 500 });
          await this.releasePorts();
          const services = [...this.nodes, 'apiserver'];
          const running = await super.commandWithOutput('podman', [...prefix,
            '--pull', 'missing', '-d', '--no-deps', ...services], options);
          await eventually('all three nodes and API server are healthy', async () => {
            for (const service of services) {
              const id = await this.containerId(service);
              await this.command('podman', ['exec', id, 'coworkerd-entrypoint', 'healthcheck',
                service === 'apiserver' ? 'apiserver' : 'node'], { timeout: 10000 });
            }
          }, { timeout: 120000, interval: 1000 });
          return { stdout: `${bootstrap.stdout}\n${running.stdout}`, stderr: `${bootstrap.stderr}\n${running.stderr}` };
        }
        if (!args.includes('--pull')) args = [...args.slice(0, up + 1), '--pull', 'missing', ...args.slice(up + 1)];
      }
    } else {
      args = args.map(arg => arg === 'node:22-trixie' ? 'docker.io/library/node:22-trixie' : arg.replace('volume-subpath=', 'subpath='));
    }
    return super.commandWithOutput('podman', args, options);
  }

  async prepareImage() {
    await this.command('podman', ['image', 'inspect', this.releaseImage]);
    await this.command('podman', ['tag', this.releaseImage, this.image]);
    this.built = true;
    // The base Compose file derives the default image from COWORKERD_VERSION.
    this.env.COWORKERD_IMAGE_REPOSITORY = this.image.split(':')[0];
    this.env.COWORKERD_VERSION = 'initial';
    // The repository fixture uses literal host port 0, which Podman rejects.
    // Reserve separate OS-assigned loopback ports and release them immediately
    // before creating our ingress and control containers.
    for (const variable of ['COWORKERD_HTTP_PORT', 'COWORKERD_HTTP_PORT_2', 'COWORKERD_HTTP_PORT_3', 'COWORKERD_CONTROL_PORT']) {
      const server = createServer();
      this.portReservations.push(server);
      server.listen(0, '127.0.0.1');
      await once(server, 'listening');
      this.env[variable] = String(server.address().port);
    }
  }

  async releasePorts() {
    const reservations = this.portReservations.splice(0);
    await Promise.all(reservations.map(server => new Promise((resolve, reject) => {
      if (!server.listening) return resolve();
      server.close(error => error ? reject(error) : resolve());
    })));
  }

  async close() {
    try { await this.releasePorts(); }
    finally { await super.close(); }
  }

  async diagnosticsFor(name, error) {
    const path = join(root, `${name}-failure.txt`);
    let log = `${error.stack ?? error}\n`;
    if (this.started) {
      const options = { cleanup: true, timeout: 15000 };
      try { log += `\n${await this.command('podman', ['ps', '-a', '--filter', `label=com.docker.compose.project=${this.project}`], options)}\n`; }
      catch (capture) { log += `\n${capture.message}\n`; }
      try { log += `\n${await this.compose(['logs', '--no-color', '--tail', '300'], options)}\n`; }
      catch (capture) { log += `\n${capture.message}\n`; }
    }
    await writeFile(path, log, { mode: 0o600 });
  }

  async verifyBinaries(node, expected) {
    const files = node === 'apiserver' ? ['coworkerd-apiserver'] : nodeFiles;
    const output = await this.compose(['exec', '-T', node, 'sha256sum', ...files.map(file => `/opt/coworkerd/bin/${file}`)]);
    const observed = Object.fromEntries(output.split('\n').map(line => {
      const [, sha, file] = /^([0-9a-f]{64})\s+\S*\/([^/]+)$/.exec(line) ?? [];
      assert.ok(sha && file, line);
      return [file, sha];
    }));
    assert.deepEqual(observed, Object.fromEntries(files.map(file => [file, expected.hashes[file]])), `${node} exact release files`);
  }

  async changeImage(node, candidate) {
    const config = JSON.parse(await readFile(this.override, 'utf8'));
    config.services[node] ??= {};
    config.services[node].image = candidate.image;
    await writeFile(this.override, JSON.stringify(config));
    await this.compose(['up', '-d', '--no-deps', '--force-recreate', node], { timeout: 180000 });
    await eventually(`${node} publishes its new loopback port`, () => this.refreshUrl(node), { timeout: 45000 });
    if (node !== 'apiserver') await eventually(`${node} serves management state`, () => this.state(node), { timeout: 90000 });
  }

  async killed(node) {
    const id = await this.containerId(node);
    await this.compose(['kill', '-s', 'SIGKILL', node]);
    await eventually(`${node} is stopped`, async () => {
      const state = JSON.parse(await this.command('podman', ['inspect', '--format', '{{json .State}}', id]));
      assert.equal(state.Running, false);
      assert.equal(state.ExitCode, 137);
    });
    return id;
  }

  async containerId(node) {
    assert.ok(this.nodes.includes(node) || ['apiserver', 'secrets', 'init', 'storage'].includes(node));
    const id = await this.command('podman', ['ps', '-a', '-q',
      '--filter', `label=com.docker.compose.project=${this.project}`,
      '--filter', `label=com.docker.compose.service=${node}`]);
    assert.ok(id && !id.includes('\n'), `one container for ${node}`);
    return id;
  }

  async startNode(node) {
    await this.compose(['up', '-d', '--no-deps', node], { timeout: 120000 });
    await eventually(`${node} publishes its loopback port`, () => this.refreshUrl(node), { timeout: 45000 });
    await eventually(`${node} returns`, () => this.state(node), { timeout: 90000 });
    await waitForDurableMembership(this);
  }

  async nodeLogs(node, since) {
    const id = await this.containerId(node);
    return this.command('podman', ['logs', '--since', since, id], { maxBuffer: 16 * 1024 * 1024 });
  }
}

function urlFor(cluster, node, name, action) {
  const url = new URL(`/u2/ledger/${action}`, cluster.urls[node]);
  url.searchParams.set('name', name);
  return url;
}

function signal(timeout) {
  return AbortSignal.any([controller.signal, AbortSignal.timeout(timeout)]);
}

async function openSocket(cluster, node, name) {
  const url = urlFor(cluster, node, name, 'socket');
  url.protocol = 'ws:';
  const socket = new WebSocket(url, { handshakeTimeout: 15000, perMessageDeflate: false });
  socket.on('error', () => {});
  try {
    await once(socket, 'open', { signal: signal(20000) });
    return socket;
  } catch (error) {
    socket.terminate();
    throw error;
  }
}

async function connect(cluster, node, ledger, transition = false) {
  ledger.socket?.terminate();
  const open = () => openSocket(cluster, node, ledger.name);
  ledger.socket = transition ? await eventually(`reconnect ${ledger.name}`, open, { timeout: 90000, interval: 1000 }) : await open();
}

function nextMessage(socket) {
  return new Promise((resolve, reject) => {
    const timeout = signal(30000);
    timeout.throwIfAborted();
    const finish = (error, data) => {
      socket.off('message', onMessage);
      socket.off('close', onClose);
      socket.off('error', onError);
      timeout.removeEventListener('abort', onAbort);
      if (error) reject(error);
      else resolve(data);
    };
    const onMessage = data => finish(null, data);
    const onClose = code => finish(new Error(`socket closed before acknowledgement: ${code}`));
    const onError = error => finish(error);
    const onAbort = () => finish(timeout.reason);
    socket.once('message', onMessage);
    socket.once('close', onClose);
    socket.once('error', onError);
    timeout.addEventListener('abort', onAbort, { once: true });
  });
}

function ledger(name, payloadBytes = 64) {
  return { name, payloadBytes, rows: [], files: new Set(), socket: null, objectId: null, actor: null };
}

async function write(ledger) {
  const token = `${ledger.name}-${ledger.rows.length + 1}-${randomBytes(8).toString('hex')}`;
  const content = randomBytes(ledger.payloadBytes).toString('base64');
  const pending = nextMessage(ledger.socket);
  ledger.socket.send(JSON.stringify({ token, content }));
  const reply = JSON.parse((await pending).toString());
  checkAcknowledgement(ledger, token, reply);
  ledger.objectId = reply.objectId;
  ledger.actor = reply.actor;
  const row = { number: reply.number, token, content };
  ledger.rows.push(row);
  await appendFile(join(root, 'acknowledged.jsonl'), JSON.stringify({ object: ledger.name, ...row }) + '\n');
  return reply;
}

async function rows(cluster, node, ledger, transition = false) {
  const read = async () => {
    const response = await request(cluster.urls[node], urlFor(cluster, node, ledger.name, 'rows').pathname +
      `?name=${encodeURIComponent(ledger.name)}`, { timeout: 25000 });
    assert.equal(response.status, 200, `read ${ledger.name} via ${node}: ${response.text.slice(0, 500)}`);
    return JSON.parse(response.text);
  };
  // Retry reachability only. A successful read with any different data is a failure immediately.
  const saved = transition ? await eventually(`read ${ledger.name}`, read, { timeout: 90000, interval: 1000 }) : await read();
  checkReadback(saved, ledger);
  await record('verified-rows', { object: ledger.name, node, count: ledger.rows.length,
    sha256: hash(JSON.stringify(saved.rows)), actor: saved.actor });
  return saved;
}

async function namespace(cluster, tenant) {
  return cluster.api(`${tenant.path}/workers/ledger/namespaces/Ledger`, { token: tenant.token });
}

async function owner(cluster, tenant, ledger) {
  const view = await namespace(cluster, tenant);
  const shard = Number(BigInt('0x' + ledger.objectId.slice(0, 16)) % BigInt(view.shards));
  const found = view.owners.filter(item => item.shard === shard);
  assert.equal(found.length, 1, `one owner for ${ledger.name} shard ${shard}`);
  return found[0];
}

async function parked(cluster, tenant, ledgers) {
  const holders = await Promise.all(ledgers.map(l => owner(cluster, tenant, l)));
  const counts = new Map();
  for (const holder of holders) counts.set(holder.nodeId, (counts.get(holder.nodeId) ?? 0) + 1);
  await eventually('all test sockets are hibernating', async () => {
    for (const [node, count] of counts) {
      assert.ok((await cluster.state(node)).webSockets.parked >= count, `${node} parked ${count} sockets`);
    }
  }, { timeout: 120000, interval: 1000 });
  await record('hibernated', { objects: ledgers.map(l => l.name), holders });
  return holders;
}

async function seed(cluster, tenant, ledgers, count) {
  for (const item of ledgers) await connect(cluster, cluster.nodes[0], item);
  for (let i = 0; i < count; ++i) await Promise.all(ledgers.map(write));
  return parked(cluster, tenant, ledgers);
}

async function killScenario(cluster, tenant, ledgers) {
  const item = ledger('owner-kill');
  ledgers.push(item);
  const [before] = await seed(cluster, tenant, [item], 8);
  const id = await cluster.killed(before.nodeId);
  await record('owner-killed', { before, container: id });
  const survivor = cluster.nodes.find(node => node !== before.nodeId);
  await connect(cluster, survivor, item, true);
  await rows(cluster, survivor, item, true);
  const after = await eventually('a surviving owner took over', async () => {
    const next = await owner(cluster, tenant, item);
    assert.notEqual(next.nodeId, before.nodeId);
    assert.ok(BigInt(next.epoch) > BigInt(before.epoch));
    return next;
  }, { timeout: 90000 });
  await write(item);
  await rows(cluster, survivor, item);
  const state = JSON.parse(await cluster.command('podman', ['inspect', '--format', '{{json .State}}', id]));
  assert.equal(state.Running, false, 'original owner stayed down through data checks');
  await record('takeover-confirmed', { before, after, acknowledged: item.rows.length });
}

async function snapshotFiles(cluster, namespaceId, item) {
  const prefix = `do/${namespaceId}/objects/${item.objectId}/00000000/`;
  const { keys } = await fixtureStore(cluster, 'list', prefix);
  for (const key of keys) if (/\/(?:log[01]|snapshot)-[^/]+\.ltx$/.test(key)) item.files.add(key);
  return keys;
}

async function observeHistoryFiles(cluster, namespaceId, ledgers) {
  const { keys } = await fixtureStore(cluster, 'list', `do/${namespaceId}/objects/`);
  for (const item of ledgers) {
    const prefix = `do/${namespaceId}/objects/${item.objectId}/00000000/`;
    for (const key of keys) if (key.startsWith(prefix) && /\/(?:log[01]|snapshot)-[^/]+\.ltx$/.test(key)) item.files.add(key);
  }
}

async function historyScenario(cluster, tenant, ledgers) {
  const small = ledger('long-merged');
  const large = ledger('long-snapshot', 48 * 1024);
  ledgers.push(small, large);
  for (const item of ledgers) await connect(cluster, cluster.nodes[0], item);
  const { namespaceId } = await namespace(cluster, tenant);
  // One acknowledged write per object per observed publication, at the real default writer interval.
  // The two objects build their histories concurrently without issuing a sustained request burst.
  const previousSmall = item => [...item.files].filter(key => key.includes('/log0-')).length;
  for (let i = 0; i < rounds; ++i) {
    const before = ledgers.map(previousSmall);
    await Promise.all(ledgers.map(write));
    await eventually(`publication round ${i + 1}`, async () => {
      await observeHistoryFiles(cluster, namespaceId, ledgers);
      for (const [index, item] of ledgers.entries()) {
        assert.ok(previousSmall(item) > before[index], `${item.name} new original publication`);
      }
    }, { timeout: 75000, interval: 2500 });
    if ((i + 1) % 10 === 0 || i === rounds - 1) await record('history-progress', { round: i + 1,
      objects: ledgers.map(item => ({ name: item.name, rows: item.rows.length, originals: previousSmall(item) })) });
  }

  if (!values.smoke) {
    await eventually('observed a real merge and snapshot in the two histories', async () => {
      await snapshotFiles(cluster, namespaceId, small);
      await snapshotFiles(cluster, namespaceId, large);
      assert.ok([...small.files].some(key => key.includes('/log1-')), 'small history has a published merge');
      assert.ok([...large.files].some(key => key.includes('/snapshot-')), 'large history has a published snapshot');
    }, { timeout: 360000, interval: 5000 });
  }

  const dormantActors = ledgers.map(item => item.actor);
  await parked(cluster, tenant, ledgers);
  const summaries = [];
  for (const [index, item] of ledgers.entries()) {
    const before = await snapshotFiles(cluster, namespaceId, item);
    assert.ok(previousSmall(item) >= rounds, 'observed original publication count');
    const reply = await write(item);
    assert.notEqual(reply.actor, dormantActors[index], 'same socket wakes a newly constructed object');
    summaries.push({ object: item.name, originalFiles: previousSmall(item),
      merged: before.filter(key => key.includes('/log1-')), snapshots: before.filter(key => key.includes('/snapshot-')),
      acknowledged: item.rows.length });
  }

  // A sleeping actor's reconstruction alone can reuse local database pages. Move each long
  // history through a graceful owner stop in its own turn so another node must recover it.
  for (const [index, item] of ledgers.entries()) {
    await connect(cluster, cluster.nodes[0], item, true);
    const [before] = await parked(cluster, tenant, [item]);
    const since = new Date().toISOString();
    await cluster.compose(['stop', '--timeout', '45', before.nodeId], { timeout: 70000 });
    try {
      const survivor = cluster.nodes.find(node => node !== before.nodeId);
      await connect(cluster, survivor, item, true);
      await rows(cluster, survivor, item, true);
      const after = await eventually('cold history opens on a different owner', async () => {
        const next = await owner(cluster, tenant, item);
        assert.notEqual(next.nodeId, before.nodeId);
        assert.ok(BigInt(next.epoch) > BigInt(before.epoch));
        return next;
      }, { timeout: 90000 });
      if (!values.smoke && item === large) {
        const prefix = `do/${namespaceId}/objects/${item.objectId}/00000000/`;
        const opened = await eventually('the successor actually opens the snapshot history', async () => {
          const log = await cluster.nodeLogs(after.nodeId, since);
          const events = log.split('\n').filter(line => line.includes('publication-open-snapshot'))
            .map(line => JSON.parse(line.slice(line.indexOf('{'))));
          const event = events.find(entry => entry.database === prefix);
          assert.ok(event && event.snapshotThrough > 0 && event.through >= event.snapshotThrough);
          return event;
        }, { timeout: 30000 });
        summaries[index].snapshotOpen = opened;
      }
      await write(item);
      await rows(cluster, survivor, item);
      summaries[index].coldOwner = { before, after };
      summaries[index].acknowledged = item.rows.length;
    } finally {
      item.socket?.terminate();
      await cluster.startNode(before.nodeId);
    }
  }
  await record('history-confirmed', { smoke: values.smoke, rounds, objects: summaries });
}

async function checkNodeSet(cluster, expected) {
  for (const node of cluster.nodes) {
    await cluster.verifyBinaries(node, expected.get(node));
  }
  await waitForDurableMembership(cluster);
}

async function upgradeScenario(cluster, tenant, ledgers) {
  const item = ledger('rolling-upgrade');
  ledgers.push(item);
  const expected = new Map(cluster.nodes.map(node => [node, old]));
  await checkNodeSet(cluster, expected);
  const [initialOwner] = await seed(cluster, tenant, [item], 12);
  const order = [initialOwner.nodeId, ...cluster.nodes.filter(node => node !== initialOwner.nodeId)];
  for (const [index, node] of order.entries()) {
    await cluster.changeImage(node, target);
    expected.set(node, target);
    await eventually('all three node images and memberships match this phase', () => checkNodeSet(cluster, expected),
      { timeout: 90000, interval: 1000 });
    const survivor = cluster.nodes.find(candidate => candidate !== node);
    await connect(cluster, survivor, item, true);
    await rows(cluster, survivor, item, true);
    await write(item);
    await rows(cluster, survivor, item);
    const [holder] = await parked(cluster, tenant, [item]);
    await record('rolling-phase-confirmed', { phase: index + 1, upgraded: node, holder,
      binaries: Object.fromEntries([...expected].map(([name, version]) => [name, version.hashes])), acknowledged: item.rows.length });
  }
}

const runScenario = { kill: killScenario, history: historyScenario, upgrade: upgradeScenario };
await record('start', { target, old, scenarios, smoke: values.smoke, rounds });
for (const name of scenarios) {
  const initial = name === 'upgrade' ? old : target;
  const cluster = new LocalCluster(await mkdtemp(join(root, `${name}-cluster-`)), initial);
  const ledgers = [];
  await record('scenario-start', { scenario: name, project: cluster.project, initial });
  try {
    // Images must be available locally from the separately verified build/release step.
    await cluster.start();
    await checkNodeSet(cluster, new Map(cluster.nodes.map(node => [node, initial])));
    await cluster.verifyBinaries('apiserver', initial);
    const tenant = await cluster.tenant('u2');
    await cluster.deploy(tenant, 'ledger', worker, deployment);
    await runScenario[name](cluster, tenant, ledgers);
    await record('scenario-pass', { scenario: name, objects: ledgers.map(item => ({ name: item.name, acknowledged: item.rows.length })) });
  } catch (error) {
    await record('scenario-fail', { scenario: name, message: error.message, acknowledged: ledgers.map(item => ({ name: item.name, count: item.rows.length })) });
    await cluster.diagnosticsFor(name, error).catch(diagnostic => console.error(diagnostic));
    throw error;
  } finally {
    for (const item of ledgers) item.socket?.terminate();
    try { await cluster.close(); }
    catch (error) {
      await record('scenario-cleanup-fail', { scenario: name, message: error.message });
      throw error;
    }
  }
}
await record('complete', { target: target.commit, smoke: values.smoke });
