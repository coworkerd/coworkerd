import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { appendFile, mkdir, mkdtemp, open, readFile, rm, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { parseArgs } from 'node:util';
import { Cluster, eventually, request, waitForDurableMembership } from './cluster.mjs';
import { fixtureStore } from './fixture-store.mjs';
import { worker, deployment } from './u2-websocket-worker.mjs';

const { values } = parseArgs({ options: {
  'target-image': { type: 'string' }, 'target-commit': { type: 'string' }, 'target-build-commit': { type: 'string' }, 'target-hashes': { type: 'string' },
  'old-image': { type: 'string' }, 'old-hashes': { type: 'string' }, 'run-dir': { type: 'string' },
  'log-kinds-dir': { type: 'string' },
  scenario: { type: 'string', multiple: true }, 'history-rounds': { type: 'string', default: '110' },
  smoke: { type: 'boolean', default: false }, 'self-check': { type: 'boolean' }, help: { type: 'boolean' },
} });

if (values.help) {
  console.log(`node tests/cluster/u2-websocket-acceptance.mjs --target-image LOCAL_TAG --target-commit SHA --target-hashes SHA256_JSON
    --old-image OLD_RELEASE_IMAGE --old-hashes SHA256_JSON --run-dir NEW_DIRECTORY --log-kinds-dir VERIFIED_TOOL_DIRECTORY
    [--target-build-commit APPROVED_SAME_TREE_BUILD_SHA]
    [--scenario kill] [--scenario history] [--scenario upgrade] [--smoke --history-rounds 3]
The driver starts isolated three-node Linux arm64 Podman projects. Full history uses at least 110
forward publication rounds for each of two objects. --smoke only validates the fixture and earns no history acceptance.
--self-check verifies acknowledgement, readback, publication and rolling-readiness oracles without a cluster.`);
  process.exit(0);
}

function hash(value) {
  return createHash('sha256').update(value).digest('hex');
}

const partnerOriginalMarker = 'unverified overlapping partner original';
const storeCounterMetric = 'SeaweedFS_s3_request_total';

function countPartnerOriginalLines(log) {
  return log.split('\n').filter(line => line.includes(partnerOriginalMarker)).length;
}

function workloadEvidence(ledgers) {
  return ledgers.map(item => ({ name: item.name, acknowledged: item.rows.length,
    databaseBytes: item.databaseBytes,
    acknowledgedPayloadBytes: item.rows.reduce((sum, row) => sum + Buffer.byteLength(row.content), 0) }));
}

function storeRequestCounter(metrics) {
  let total = 0;
  let series = 0;
  for (const line of metrics.split('\n')) {
    if (!line.startsWith(`${storeCounterMetric}{`)) continue;
    const value = Number(line.slice(line.lastIndexOf('}') + 1).trim());
    assert.ok(Number.isSafeInteger(value) && value >= 0, 'invalid S3 request counter');
    total += value;
    ++series;
  }
  return series && Number.isSafeInteger(total) ? total : null;
}

function storeRate(before, after) {
  const intervalMs = after.monotonicMs - before.monotonicMs;
  if (before.counter === null || after.counter === null || after.counter < before.counter || intervalMs < 1000) return null;
  return { requests: after.counter - before.counter, intervalMs,
    requestsPerSecond: (after.counter - before.counter) * 1000 / intervalMs };
}

function populatedQuietRate(samples, afterMs) {
  let first;
  let last;
  for (const sample of samples) {
    if (sample.monotonicMs < afterMs) continue;
    if (sample.counter === null) {
      first = last = undefined;
      continue;
    }
    if (!last || sample.counter < last.counter) first = sample;
    last = sample;
  }
  return first && last.monotonicMs - first.monotonicMs >= 5000 ? storeRate(first, last) : null;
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

function publicationFrontier(files) {
  let through = 0n;
  const atFrontier = [];
  for (const key of files) {
    const name = key.slice(key.lastIndexOf('/') + 1);
    const log = /^log[01]-([0-9a-f]{16})-([0-9a-f]{16})-([0-9a-f]{8})\.ltx$/.exec(name);
    const snapshot = /^snapshot-([0-9a-f]{16})-([0-9a-f]{8})\.ltx$/.exec(name);
    if (!log && !snapshot) continue;
    const start = log ? BigInt('0x' + log[1]) : 1n;
    const end = BigInt('0x' + (log ? log[2] : snapshot[1]));
    const term = BigInt('0x' + (log ? log[3] : snapshot[2]));
    if (start === 0n || start > end || term === 0n || end < through) continue;
    if (end > through) {
      atFrontier.length = 0;
      through = end;
    }
    atFrontier.push(key);
  }
  return { through, atFrontier };
}

function restartState(node, state) {
  const shortfalls = state.durableLog?.data?.shortfalls;
  const held = state.durableShards?.held;
  assert.ok(Array.isArray(shortfalls), `${node} missing durableLog.data.shortfalls`);
  assert.ok(Number.isSafeInteger(held?.count) && held.count >= 0,
    `${node} missing durableShards.held count`);
  assert.ok(Number.isSafeInteger(state.server?.startedAtUnixMs) && state.server.startedAtUnixMs > 0 &&
    typeof state.membership?.instance === 'string' && state.membership.instance.length &&
    /^[1-9][0-9]*$/.test(state.membership.epoch),
  `${node} missing server start or membership identity`);
  for (const gap of shortfalls) {
    assert.ok(Number.isSafeInteger(gap.recordedPartners) && gap.recordedPartners >= 0 &&
      Number.isSafeInteger(gap.defaultPartners) && gap.recordedPartners < gap.defaultPartners &&
      typeof gap.namespaceId === 'string' && Number.isInteger(gap.shard) && typeof gap.openTerm === 'string',
    `${node} invalid shortfall partner counts`);
  }
  return { node, held: held.count, shortfalls, startedAtUnixMs: state.server.startedAtUnixMs,
    instance: state.membership.instance, epoch: state.membership.epoch,
    members: state.membership.members.filter(m => m.durableProcesses > 0 && m.state === 'active')
      .map(m => ({ node: m.nodeId, epoch: m.epoch })).sort((a, b) => a.node.localeCompare(b.node)) };
}

function rollingConditions(samples, stopping, candidates, heldBefore = null) {
  const expected = candidates.map(node => ({ node, epoch: samples.find(sample => sample.node === node)?.epoch }));
  return {
    members: samples.length === candidates.length && expected.every(member => member.epoch !== undefined) &&
      samples.every(sample => JSON.stringify(sample.members) === JSON.stringify(expected)),
    otherNodesUp: samples.filter(sample => sample.node !== stopping).every(sample => sample.observedUptimeMs >= 60000),
    shortfallsEmpty: samples.every(sample => sample.shortfalls.length === 0),
    // U2 uses one or two fixed shards, so their total must recover exactly.
    heldRecovered: heldBefore === null || samples.reduce((total, sample) => total + sample.held, 0) === heldBefore,
  };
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
  const log = 'log0-000000000000003f-0000000000000040-00000001.ltx';
  const merge = 'log1-0000000000000001-0000000000000040-00000001.ltx';
  const snapshot = 'snapshot-0000000000000041-00000001.ltx';
  assert.equal(publicationFrontier([log]).through, 64n);
  assert.equal(publicationFrontier([log, merge]).through, 64n, 'repacking alone cannot advance a round');
  assert.deepEqual(publicationFrontier([log, merge, snapshot]), { through: 65n, atFrontier: [snapshot] });
  assert.equal(publicationFrontier([snapshot]).through, 65n, 'a snapshot alone covers the new frontier');
  assert.equal(publicationFrontier(['log0-0000000000000042-0000000000000042-00000001.ltx', snapshot]).through, 66n);
  assert.equal(publicationFrontier(['snapshot-0000000000000042-00000000.ltx', 'log0-bad.ltx']).through, 0n);
  const candidates = ['node-1', 'node-2', 'node-3'];
  const shape = { durableLog: { data: { shortfalls: [] } }, durableShards: { held: { count: 1 } },
    server: { startedAtUnixMs: 1000 }, membership: { instance: 'a', epoch: '1',
      members: candidates.map(nodeId => ({ nodeId, epoch: '1', durableProcesses: 1, state: 'active' })) } };
  const sample = restartState('node-1', shape);
  assert.equal(sample.held, 1);
  assert.throws(() => restartState('node-1', { ...shape, durableLog: {} }));
  const gap = { namespaceId: id, shard: 7, openTerm: '1', recordedPartners: 0, defaultPartners: 2 };
  assert.throws(() => restartState('node-1', { ...shape, durableLog: { data: { shortfalls: [{ ...gap, recordedPartners: 3 }] } } }));
  const samples = candidates.map(node => ({ ...sample, node, observedUptimeMs: node === 'node-1' ? 0 : 60000 }));
  assert.deepEqual(rollingConditions(samples, 'node-1', candidates), { members: true, otherNodesUp: true, shortfallsEmpty: true, heldRecovered: true });
  assert.equal(rollingConditions([{ ...samples[0], members: [{ node: 'node-1', epoch: '1' }] }, ...samples.slice(1)], 'node-1', candidates).members, false);
  assert.equal(rollingConditions([{ ...samples[0], epoch: '2' }, ...samples.slice(1)], 'node-1', candidates).members, false);
  assert.equal(rollingConditions([samples[0], { ...samples[1], observedUptimeMs: 59999 }, samples[2]], 'node-1', candidates).otherNodesUp, false);
  assert.equal(rollingConditions(samples, 'node-2', candidates).otherNodesUp, false, 'a newly returned survivor must age before the next stop');
  assert.equal(rollingConditions([samples[0], { ...samples[1], shortfalls: [gap] }, samples[2]], 'node-1', candidates).shortfallsEmpty, false);
  assert.equal(rollingConditions(samples, 'node-1', candidates, 3).heldRecovered, true);
  assert.equal(rollingConditions([samples[0], { ...samples[1], held: 0 }, samples[2]], 'node-1', candidates, 3).heldRecovered, false);
  assert.equal(rollingConditions([samples[0], { ...samples[1], held: 2 }, samples[2]], 'node-1', candidates, 3).heldRecovered, false);
  assert.equal(countPartnerOriginalLines(`ordinary line\n${partnerOriginalMarker}\n${partnerOriginalMarker}`), 2);
  assert.equal(countPartnerOriginalLines('unverified partner layout\ntoo many outstanding partner finishes'), 0);
  assert.equal(storeRequestCounter(`${storeCounterMetric}{type="Get",code="200"} 23\n${storeCounterMetric}{type="Put",code="200"} 12`), 35);
  assert.equal(storeRequestCounter('# no request series'), null);
  assert.deepEqual(storeRate({ monotonicMs: 1000, counter: 10 }, { monotonicMs: 3000, counter: 18 }),
    { requests: 8, intervalMs: 2000, requestsPerSecond: 4 });
  assert.equal(storeRate({ monotonicMs: 1000, counter: 10 }, { monotonicMs: 3000, counter: 3 }), null);
  assert.deepEqual(populatedQuietRate([{ monotonicMs: 1000, counter: 10 }, { monotonicMs: 6000, counter: 20 }], 1000),
    { requests: 10, intervalMs: 5000, requestsPerSecond: 2 });
  assert.equal(populatedQuietRate([{ monotonicMs: 1000, counter: 10 }, { monotonicMs: 4000, counter: null },
    { monotonicMs: 7000, counter: 20 }], 1000), null);
  console.log('U2 acknowledgement/readback, publication, restart-state, log-count and store-counter self-check: all 38 cases passed');
  process.exit(0);
}

const target = { image: values['target-image'], commit: values['target-commit'],
  buildCommit: values['target-build-commit'] ?? values['target-commit'] };
const old = { image: values['old-image'] };
const scenarios = values.scenario ?? ['kill', 'history', 'upgrade'];
const rounds = Number(values['history-rounds']);
assert.match(target.image ?? '', /^localhost\/cowc1051u2-[a-z0-9.-]+:[a-z0-9.-]+$/);
assert.ok(values['run-dir'], 'fresh run directory is required');
assert.ok(values['log-kinds-dir'], 'verified log-kinds directory is required');
assert.match(target.commit ?? '', /^[0-9a-f]{40}$/);
assert.match(target.buildCommit ?? '', /^[0-9a-f]{40}$/);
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
const logTool = resolve(values['log-kinds-dir']);
const logToolSource = JSON.parse(await readFile(join(logTool, 'source.json'), 'utf8'));
assert.equal(logToolSource.pr, 1068);
assert.match(logToolSource.commit, /^[0-9a-f]{40}$/);
for (const file of ['log-kinds.py', 'known-kinds.json']) {
  assert.equal(hash(await readFile(join(logTool, file))), logToolSource.files[file].sha256, `${file} verified source hash`);
}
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

async function commandToFile(program, args, file, { collectStderr = true, cwd, env } = {}) {
  const fd = await open(file, 'wx', 0o600);
  let errors;
  try {
    const child = spawn(program, args, {
      cwd, env, stdio: ['ignore', fd.fd, collectStderr ? fd.fd : 'pipe'], timeout: 90000, killSignal: 'SIGKILL',
    });
    if (!collectStderr) {
      errors = [];
      child.stderr.setEncoding('utf8').on('data', part => errors.push(part));
    }
    const [code, signal] = await once(child, 'close');
    if (signal) throw new Error(`${program} interrupted (${signal})`);
    return { code, stderr: errors?.join('') ?? '' };
  } finally {
    await fd.close();
  }
}

// Reuse the repository fixture's node config, deployment and membership checks.
// The sequential direct-Podman startup follows the working local U1 harness:
// initialize only our network and volumes before starting the three nodes.
const storageImage = 'docker.io/chrislusf/seaweedfs@sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d';
const clientImage = 'docker.io/library/node:22-trixie';
const stackPath = '/var/lib/coworkerd';
const secretsPath = stackPath + '-secrets';
const entrypoint = 'coworkerd-entrypoint';
const bind = (source, destination) => ['-v', `${source}:${destination}:ro`];

class LocalCluster extends Cluster {
  constructor(directory, initial, scenario) {
    super(directory, undefined, controller.signal, {
      configureNode: () => ({ durableObjects: { processes: 1, peers: 2 } }),
    });
    this.project = `cowc1051u2-${randomBytes(5).toString('hex')}`;
    this.initial = initial;
    this.image = initial.image;
    this.scenario = scenario;
    this.prefix = this.project + '_';
    this.net = this.prefix + 'backend';
    this.volumes = new Set();
    this.containers = new Set();
    this.nodeArgs = new Map();
    this.captureCount = new Map();
    this.capturedContainers = new Set();
    this.logInputs = [];
    this.faultWindows = [];
    this.activeFaults = new Map();
    this.runningSince = new Map();
    this.runningNodes = new Set();
    this.partnerOriginalCounts = Object.fromEntries(this.nodes.map(node => [node, 0]));
    this.preserveEvidence = false;
    this.ledgers = [];
  }

  pod(args, options) {
    return super.command('podman', args, { timeout: 120000, ...options });
  }

  commandWithOutput(program, args, options) {
    if (program === 'docker') {
      assert.ok(args.includes('node:22-trixie') && ['run', 'image', 'pull'].includes(args[0]), 'unexpected fixture command');
      const translated = args.map(arg => arg === 'node:22-trixie' ? clientImage : arg.replace('volume-subpath=', 'subpath='));
      if (args[0] === 'run') translated.splice(1, 0, '--pull=never');
      return super.commandWithOutput('podman', translated, options);
    }
    assert.ok(program === 'podman' || program === process.execPath, 'unexpected local program');
    return super.commandWithOutput(program, args, options);
  }

  async prepareImage() {
    this.config = JSON.parse(await readFile(this.override, 'utf8')).services;
    for (const image of new Set([this.initial.image, target.image, storageImage, clientImage])) {
      await this.pod(['image', 'exists', image]);
      assert.equal(await this.pod(['image', 'inspect', '--format', '{{.Architecture}}', image]), 'arm64');
    }
  }

  async volume(name) {
    const volume = this.prefix + name;
    assert.ok(!this.volumes.has(volume));
    await this.pod(['volume', 'create', '--opt', 'o=uid=10001,gid=10001',
      '--label', `com.docker.compose.project=${this.project}`, volume]);
    this.volumes.add(volume);
    return volume;
  }

  async launch(name, args) {
    assert.ok([...this.nodes, 'apiserver', 'storage'].includes(name));
    const id = this.prefix + name;
    assert.ok(!this.containers.has(id));
    this.containers.add(id);
    await this.pod(['run', '--pull=never', '-d', '--init', '--name', id,
      '--label', `com.docker.compose.project=${this.project}`, '--label', `com.docker.compose.service=${name}`,
      '--network', this.net, '--network-alias', name, ...args]);
    if (this.nodes.includes(name)) this.runningNodes.add(name);
    return id;
  }

  product(revision) {
    return ['--user', '10001:10001', revision.image];
  }

  ready(name) {
    const id = this.containerId(name);
    return eventually(`ready ${name}`, () => this.pod(['exec', id, entrypoint, 'healthcheck',
      name === 'apiserver' ? 'apiserver' : 'node'], { timeout: 10000 }), { timeout: 90000, interval: 500 });
  }

  async bringUp() {
    await this.pod(['network', 'create', '--internal', '--label', `com.docker.compose.project=${this.project}`, this.net]);
    this.ownedNetwork = true;
    assert.equal(await this.pod(['network', 'inspect', '--format', '{{.Internal}}', this.net]), 'true');
    const secrets = await this.volume('secrets');
    const data = await this.volume('data');
    const mount = (sub, destination = secretsPath) => ['--mount',
      `type=volume,src=${secrets},dst=${destination},subpath=${sub},readonly`];
    const auth = ['-v', `${secrets}:${secretsPath}`];
    const work = ['-v', `${await this.volume('work')}:${stackPath}`];
    const product = this.product(this.initial);
    const once = ['run', '--pull=never', '--rm', '--network'];
    await this.pod([...once, 'none', ...auth, ...work, ...product, 'secrets']);
    const storageScript = '/usr/local/bin/coworkerd-storage';
    const source = await readFile(resolve('docker/storage-entrypoint.sh'), 'utf8');
    const observedStorage = join(this.directory, 'observed-storage-entrypoint.sh');
    const needle = '-master.peers=none -s3 -s3.config=';
    assert.ok(source.includes(needle), 'storage entrypoint metrics insertion point');
    const observedSource = source.replace(needle, '-master.peers=none -metricsIp=127.0.0.1 -metricsPort=9327 -s3 -s3.config=');
    await writeFile(observedStorage, observedSource, { mode: 0o644 });
    await record('store-configuration', { scenario: this.scenario, image: storageImage,
      sourceEntrypointSha256: hash(source), observedEntrypointSha256: hash(observedSource), metrics: 'loopback-only S3 counter' });
    await this.launch('storage', ['--user', '10001:10001', ...bind(observedStorage, storageScript),
      '-v', `${data}:/data:nocopy`, ...mount('storage', '/config'), '--entrypoint', '/bin/sh', storageImage, storageScript]);
    const endpoint = ['-e', 'COWORKERD_STORAGE_ENDPOINT=http://storage:8333'];
    await this.pod([...once, this.net, ...endpoint, ...auth, ...work, ...product, 'init'], { timeout: 155000 });
    await this.launch('apiserver', ['-p', '127.0.0.1::8940', ...mount('apiserver'), ...endpoint, ...work, ...product, 'apiserver']);
    for (const node of this.nodes) {
      const config = this.config[node];
      const args = ['--cpus', '2', '--network-alias', `${node}-peer`, '-p', '127.0.0.1::8930',
        '-v', `${await this.volume(node)}:${stackPath}`, ...mount(`nodes/${node}`), ...endpoint,
        '-e', `COWORKERD_NODE_ID=${node}`];
      for (const [key, value] of Object.entries(config.environment)) args.push('-e', `${key}=${value}`);
      for (const volume of config.volumes) args.push(...bind(volume.source, volume.target));
      this.nodeArgs.set(node, args);
      await this.launch(node, [...args, ...product, 'node']);
    }
    await Promise.all([...this.nodes, 'apiserver'].map(node => this.ready(node)));
  }

  async compose(args, options) {
    // Cluster.start() calls these four operations. No Docker or Compose
    // provider is used; all resources above are explicitly tracked.
    switch (args[0]) {
      case 'pull': return '';
      case 'up': return this.bringUp();
      case 'port': return this.pod(['port', this.containerId(args[1]), args[2]], options);
      case 'exec': return this.pod(['exec', this.containerId(args[2]), ...args.slice(3)], options);
      default: throw Error(`unsupported U2 fixture action ${args[0]}`);
    }
  }

  containerId(node) {
    assert.ok([...this.nodes, 'apiserver', 'storage'].includes(node));
    const id = this.prefix + node;
    assert.ok(this.containers.has(id), `owned container for ${node}`);
    return id;
  }

  async verifyBinaries(node, expected) {
    const files = node === 'apiserver' ? ['coworkerd-apiserver'] : nodeFiles;
    const output = await this.pod(['exec', this.containerId(node), 'sha256sum', ...files.map(file => `/opt/coworkerd/bin/${file}`)]);
    const observed = Object.fromEntries(output.split('\n').map(line => {
      const [, sha, file] = /^([0-9a-f]{64})\s+\S*\/([^/]+)$/.exec(line) ?? [];
      assert.ok(sha && file, line);
      return [file, sha];
    }));
    assert.deepEqual(observed, Object.fromEntries(files.map(file => [file, expected.hashes[file]])), `${node} exact release files`);
  }

  async sampleHeldShards(phase) {
    const nodes = await Promise.all(this.nodes.map(async node => {
      if (!this.runningNodes.has(node)) return { node, heldShards: null, reason: 'node stopped' };
      try {
        const heldShards = (await this.state(node, { timeout: 5000 })).durableShards.held.count;
        assert.ok(Number.isSafeInteger(heldShards) && heldShards >= 0);
        return { node, heldShards };
      } catch (error) {
        return { node, heldShards: null, reason: error.message };
      }
    }));
    await record('store-held-shards', { scenario: this.scenario, phase, nodes });
    return nodes;
  }

  async storeSample() {
    let counter = null;
    let error;
    try {
      const metrics = await this.pod(['exec', this.containerId('storage'), '/bin/sh', '-ec',
        `wget -q -T 4 -O - http://127.0.0.1:9327/metrics | awk '/^${storeCounterMetric}\\{/ { print }'`], { timeout: 5000 });
      counter = storeRequestCounter(metrics);
      if (counter === null) error = 'no S3 request counter series';
    } catch (failure) {
      error = failure.message;
    }
    const sample = { at: new Date().toISOString(), monotonicMs: performance.now(), counter, error };
    this.storeObservation.samples.push(sample);
    await appendFile(join(root, `${this.scenario}-store-samples.jsonl`), JSON.stringify(sample) + '\n', { mode: 0o600 });
    return sample;
  }

  async startStoreObservation() {
    // Observe the store's own completed S3 request counter without issuing
    // any synthetic S3 probes or changing its CPU allocation.
    this.storeObservation = { samples: [], stopped: false, cpu: null, quiet: null };
    try {
      const config = JSON.parse(await this.pod(['inspect', this.containerId('storage')]))[0].HostConfig;
      const processors = Number(await this.pod(['exec', this.containerId('storage'), 'nproc']));
      this.storeObservation.cpu = { processors: Number.isSafeInteger(processors) && processors > 0 ? processors : null,
        nanoCpus: config.NanoCpus ?? null, cpuQuota: config.CpuQuota ?? null, cpuPeriod: config.CpuPeriod ?? null,
        cpusetCpus: config.CpusetCpus ?? null };
    } catch (error) {
      await record('store-cpu-unavailable', { scenario: this.scenario, message: error.message });
    }
    this.storeObservation.quietHeld = await this.sampleHeldShards('quiet-before-workload');
    const first = await this.storeSample();
    await delay(5000, undefined, { signal: controller.signal });
    const last = await this.storeSample();
    this.storeObservation.quiet = storeRate(first, last);
    await record('store-quiet-baseline', { scenario: this.scenario, cpu: this.storeObservation.cpu,
      rate: this.storeObservation.quiet, heldShards: this.storeObservation.quietHeld });
    this.storeSampling = (async () => {
      while (!this.storeObservation.stopped) {
        await delay(2000);
        if (!this.storeObservation.stopped) await this.storeSample();
      }
    })().catch(error => { this.storeObservation.samplingError = error.message; });
  }

  async finishStoreObservation() {
    const observation = this.storeObservation;
    if (!observation) {
      await record('store-observation-unavailable', { scenario: this.scenario, reason: 'cell setup did not reach sampling' });
      return;
    }
    observation.stopped = true;
    await this.storeSampling;
    await this.storeSample();
    let peak = null;
    let validIntervals = 0;
    for (let i = 1; i < observation.samples.length; ++i) {
      const rate = storeRate(observation.samples[i - 1], observation.samples[i]);
      if (rate) ++validIntervals;
      if (rate && (!peak || rate.requestsPerSecond > peak.requestsPerSecond)) peak = rate;
    }
    await record('store-observation', { scenario: this.scenario, metric: storeCounterMetric,
      cpu: observation.cpu, quiet: observation.quiet, observedPeak: peak, sampleIntervalTargetMs: 2000,
      samples: observation.samples.length, validIntervals, samplingError: observation.samplingError,
      unavailableSamples: observation.samples.filter(sample => sample.counter === null).length,
      quietHeld: observation.quietHeld, finalHeld: await this.sampleHeldShards('before-teardown') });
  }

  async observePopulatedQuiet(phase, node) {
    const held = await this.sampleHeldShards(phase);
    const start = performance.now();
    const deadline = start + 12000;
    let rate = null;
    // The Worker sockets have already parked. Reuse the ordinary sampler;
    // no read/write or additional storage probe is sent during this interval.
    if (this.storeObservation) {
      while (performance.now() < deadline) {
        rate = populatedQuietRate(this.storeObservation.samples, start);
        if (rate || this.storeObservation.samplingError) break;
        await delay(250, undefined, { signal: controller.signal });
      }
    }
    await record('store-populated-quiet', { scenario: this.scenario, node, phase, rate, heldShards: held });
  }

  async stopOwner(node) {
    await this.observePopulatedQuiet('before-graceful-stop', node);
    const previous = this.lastRestart;
    const samples = await this.waitRestartReadiness(previous?.node ?? node, previous?.startedAt ?? performance.now(),
      previous ? 'before-next-stop' : 'before-first-stop', node, previous?.heldBefore ?? null);
    this.lastRestart = null;
    const { held } = samples.find(sample => sample.node === node);
    const heldBefore = samples.reduce((total, sample) => total + sample.held, 0);
    this.pendingRestart = { node, heldBefore };
    const since = new Date().toISOString();
    await record('graceful-stop-start', { scenario: this.scenario, node, heldShards: held, totalHeldBefore: heldBefore,
      perNode: samples.map(sample => ({ node: sample.node, heldShards: sample.held })) });
    this.beginFault(node, 'graceful owner stop');
    const id = this.containerId(node);
    await this.pod(['stop', '--time', '55', id], { timeout: 70000 });
    this.runningNodes.delete(node);
    this.runningSince.delete(node);
    assert.equal(await this.pod(['inspect', '--format', '{{.State.ExitCode}}', id]), '0', `${node} graceful exit`);
    const log = await this.nodeLogs(node, since);
    const released = log.split('\n').filter(line => line.includes('[server-drain]') && line.includes('"event":"shards-released"'))
      .map(line => JSON.parse(line.slice(line.indexOf('{')))).at(-1);
    const release = released?.durableObjects?.release;
    await record('graceful-stop-release', { scenario: this.scenario, node, heldShards: held,
      drainHeldShards: released?.durableObjects?.shards ?? null,
      written: release?.written ?? null, failed: release?.failed ?? null, releaseMs: release?.elapsedMs ?? null });
    assert.ok(Number.isInteger(release?.written) && Number.isInteger(release?.failed),
      `${node} missing shards-released written/failed counts`);
  }

  async changeImage(node, candidate) {
    const id = this.containerId(node);
    const previous = (await this.state(node)).membership.instance;
    await this.stopOwner(node);
    await this.captureNode(node);
    assert.ok(!this.preserveEvidence, 'unexpected partner-original diagnostic; preserve isolated evidence');
    await this.pod(['rm', id]);
    this.containers.delete(id);
    const startedAt = performance.now();
    await this.launch(node, [...this.nodeArgs.get(node), ...this.product(candidate), 'node']);
    await this.refreshUrl(node);
    await this.ready(node);
    assert.notEqual((await this.state(node)).membership.instance, previous, `${node} new instance`);
    this.endFault(node);
    await this.afterRestart(node, startedAt);
  }

  async killed(node) {
    this.beginFault(node, 'deliberate SIGKILL');
    const id = this.containerId(node);
    await this.pod(['kill', '--signal', 'KILL', id]);
    this.runningNodes.delete(node);
    await eventually(`${node} is stopped`, async () => {
      const state = JSON.parse(await this.pod(['inspect', '--format', '{{json .State}}', id]));
      assert.equal(state.Running, false);
      assert.equal(state.ExitCode, 137);
    });
    return id;
  }

  async startNode(node) {
    const startedAt = performance.now();
    await this.pod(['start', this.containerId(node)]);
    this.runningNodes.add(node);
    await this.refreshUrl(node);
    await this.ready(node);
    await waitForDurableMembership(this);
    this.endFault(node);
    await this.afterRestart(node, startedAt);
  }

  async afterRestart(node, startedAt) {
    assert.equal(this.pendingRestart?.node, node, 'restart corresponds to previous scoped stop');
    const { heldBefore } = this.pendingRestart;
    await this.waitRestartReadiness(node, startedAt, 'after-start', node, heldBefore);
    this.lastRestart = { node, startedAt, heldBefore };
    this.pendingRestart = null;
  }

  async restartSamples() {
    return Promise.all(this.nodes.toSorted().map(async node => {
      const sample = restartState(node, await this.state(node, { timeout: 10000 }));
      const identity = `${sample.startedAtUnixMs}/${sample.instance}/${sample.epoch}`;
      const now = performance.now();
      // Use a conservative monotonic interval during which this server
      // identity was observed. A new process, membership instance or epoch resets it.
      if (this.runningSince.get(node)?.identity !== identity) this.runningSince.set(node, { identity, since: now });
      return { ...sample, observedUptimeMs: Math.floor(now - this.runningSince.get(node).since) };
    }));
  }

  async waitRestartReadiness(node, startedAt, stage, stopping = node, heldBefore = null) {
    await waitForDurableMembership(this);
    const memberAt = performance.now();
    const deadline = memberAt + 300000;
    const candidates = this.nodes.toSorted();
    let previous;
    let shortfallsAt;
    let otherNodesAt;
    let heldAt;
    try {
      while (performance.now() < deadline) {
        const samples = await this.restartSamples();
        const conditions = rollingConditions(samples, stopping, candidates, heldBefore);
        const now = performance.now();
        if (!conditions.members) {
          for (const sample of samples) this.runningSince.get(sample.node).since = now;
        }
        shortfallsAt = conditions.members && conditions.shortfallsEmpty ? shortfallsAt ?? now : undefined;
        otherNodesAt = conditions.members && conditions.otherNodesUp ? otherNodesAt ?? now : undefined;
        heldAt = conditions.members && conditions.heldRecovered ? heldAt ?? now : undefined;
        const current = JSON.stringify([conditions, samples.map(({ observedUptimeMs, ...sample }) => sample)]);
        if (current !== previous) {
          await record('restart-readiness-sample', { scenario: this.scenario, node, stage, stopping, heldBefore,
            conditions, samples });
          previous = current;
        }
        if (conditions.members && conditions.otherNodesUp && conditions.shortfallsEmpty && conditions.heldRecovered) {
          await record('restart-readiness', { scenario: this.scenario, node, stage, stopping,
            membershipMs: Math.round(memberAt - startedAt), shortfallsWaitMs: Math.round(shortfallsAt - memberAt),
            otherNodesWaitMs: Math.round(otherNodesAt - memberAt), totalAfterMembershipMs: Math.round(now - memberAt),
            heldBefore, totalHeld: samples.reduce((total, sample) => total + sample.held, 0),
            heldRecoveryWaitMs: heldBefore === null ? null : Math.round(heldAt - memberAt),
            heldRecoveryAfterStartMs: heldBefore === null ? null : Math.round(heldAt - startedAt),
            heldShards: samples.find(sample => sample.node === node).held,
            perNode: samples.map(sample => ({ node: sample.node, heldShards: sample.held,
              observedUptimeMs: sample.observedUptimeMs, shortfalls: sample.shortfalls.length })) });
          return samples;
        }
        await delay(1000, undefined, { signal: controller.signal });
      }
      throw new Error('rolling readiness (membership, other nodes up 60000 ms, empty shortfalls, restored held total) did not clear within 300000 ms');
    } catch (error) {
      await record('restart-readiness-fail', { scenario: this.scenario, node, stage, message: error.message });
      throw error;
    }
  }

  beginFault(node, reason) {
    assert.ok(!this.activeFaults.has(node), `no overlapping planned fault for ${node}`);
    const from = new Date().toISOString();
    // Every planned stop here is performed with a hibernating test socket.
    const windows = ['node-stopped', 'client-disconnect'].map(name => ({ name, node, reason, from }));
    this.activeFaults.set(node, windows);
    this.faultWindows.push(...windows);
  }

  endFault(node) {
    const windows = this.activeFaults.get(node);
    assert.ok(windows, `planned stop for ${node}`);
    const to = new Date().toISOString();
    for (const window of windows) window.to = to;
    this.activeFaults.delete(node);
  }

  disconnect(ledger, reason) {
    const socket = ledger.socket;
    ledger.socket = null;
    if (!socket || socket.readyState === WebSocket.CLOSED) return;
    const from = new Date().toISOString();
    socket.terminate();
    this.faultWindows.push({ name: 'client-disconnect', object: ledger.name,
      node: ledger.ingress, reason, from, to: new Date().toISOString() });
  }

  async captureNode(node) {
    const id = this.containerId(node);
    const identity = await this.pod(['inspect', '--format', '{{.Id}}', id], { cleanup: true });
    if (this.capturedContainers.has(identity)) return;
    const folder = join(root, 'node-logs', this.scenario);
    await mkdir(folder, { recursive: true, mode: 0o700 });
    const generation = (this.captureCount.get(node) ?? 0) + 1;
    this.captureCount.set(node, generation);
    const file = join(folder, `${node}-${String(generation).padStart(2, '0')}.log`);
    const result = await commandToFile('podman', ['logs', '--timestamps', id], file, { env: this.env, cwd: this.directory });
    assert.equal(result.code, 0, `complete log capture for ${node}`);
    this.capturedContainers.add(identity);
    this.logInputs.push(`${node}=${file}`);
    const count = countPartnerOriginalLines(await readFile(file, 'utf8'));
    this.partnerOriginalCounts[node] += count;
    if (count) {
      this.preserveEvidence = true;
      await record('partner-original-hit', { scenario: this.scenario, node, generation, count,
        perNode: this.partnerOriginalCounts, objects: workloadEvidence(this.ledgers) });
    }
    await record('node-log-captured', { scenario: this.scenario, node, generation, file: `${node}-${String(generation).padStart(2, '0')}.log` });
  }

  async auditLogs(functionalPassed) {
    const folder = join(root, 'node-logs', this.scenario);
    await mkdir(folder, { recursive: true, mode: 0o700 });
    for (const node of [...this.activeFaults.keys()]) this.endFault(node);
    await writeFile(join(folder, 'windows.json'), JSON.stringify(this.faultWindows, null, 2) + '\n', { mode: 0o600 });
    const missing = [];
    const captureErrors = [];
    for (const node of this.nodes) {
      if (this.containers.has(this.prefix + node)) {
        try { await this.captureNode(node); }
        catch (error) { captureErrors.push({ node, message: error.message }); }
      }
      else missing.push(node);
    }
    const markerTotal = Object.values(this.partnerOriginalCounts).reduce((sum, count) => sum + count, 0);
    await record('partner-original-count', { scenario: this.scenario, marker: partnerOriginalMarker,
      perNode: this.partnerOriginalCounts, total: markerTotal, complete: missing.length === 0 && captureErrors.length === 0,
      objects: workloadEvidence(this.ledgers), missing, captureErrors });
    if (this.preserveEvidence) {
      try {
        // Read only this fixture's isolated bucket and keep its listing private.
        const listing = await fixtureStore(this, 'sizes', 'do/');
        await writeFile(join(folder, 'preserved-bucket-listing.json'), JSON.stringify(listing, null, 2) + '\n', { mode: 0o600 });
      } catch (error) {
        await record('preserved-bucket-listing-fail', { scenario: this.scenario, message: error.message });
      }
    }
    if (!this.logInputs.length) {
      await record('log-audit-unavailable', { scenario: this.scenario, missing, captureErrors });
      assert.ok(!functionalPassed, 'a passing functional run requires node logs');
      return;
    }
    const windows = this.faultWindows.flatMap(w => ['--window', `${w.name}=${w.from}..${w.to}`]);
    const tool = join(logTool, 'log-kinds.py');
    const table = await commandToFile('python3', ['-I', tool, '--summary', ...windows, ...this.logInputs],
      join(folder, 'log-kinds.txt'), { collectStderr: false });
    const jsonFile = join(folder, 'log-kinds.json');
    const machine = await commandToFile('python3', ['-I', tool, '--json', ...windows, ...this.logInputs], jsonFile,
      { collectStderr: false });
    const summary = JSON.parse(await readFile(jsonFile, 'utf8'));
    assert.equal(table.code, machine.code, 'consistent log-kinds output forms');
    await record('log-audit', { scenario: this.scenario, toolCommit: logToolSource.commit, code: machine.code,
      nodes: summary.nodes, kinds: summary.kinds.length, newKinds: summary.kinds.filter(row => row.new).length, missing, captureErrors });
    if (functionalPassed) {
      assert.equal(missing.length, 0, 'all three node histories captured');
      assert.equal(captureErrors.length, 0, 'node log capture errors');
      assert.equal(summary.filesWithoutCoworkerdLines.length, 0, 'all node log generations contain product lines');
      assert.ok(machine.code === 0 || machine.code === 1, 'log audit completed');
    }
    assert.equal(markerTotal, 0, 'unexpected partner-original diagnostic; isolated evidence retained');
  }

  async nodeLogs(node, since) {
    const result = await this.commandWithOutput('podman', ['logs', '--since', since, this.containerId(node)],
      { maxBuffer: 16 * 1024 * 1024 });
    return result.stdout + '\n' + result.stderr;
  }

  async diagnosticsFor(name, error) {
    let log = `${error.stack ?? error}\n`;
    const options = { cleanup: true, timeout: 15000 };
    for (const id of this.containers) {
      try {
        const output = await this.commandWithOutput('podman', ['logs', '--tail', '300', id], options);
        log += `\n${id}\n${output.stdout}\n${output.stderr}\n`;
      } catch (capture) { log += `\n${id}: ${capture.message}\n`; }
    }
    await writeFile(join(root, `${name}-failure.txt`), log, { mode: 0o600 });
  }

  async close() {
    const cleanup = { cleanup: true };
    if (this.preserveEvidence) {
      await writeFile(join(root, `${this.scenario}-preserved-resources.json`), JSON.stringify({
        project: this.project, directory: this.directory, volumes: [...this.volumes],
        perNode: this.partnerOriginalCounts, objects: workloadEvidence(this.ledgers),
      }, null, 2) + '\n', { mode: 0o600 });
    }
    if (this.containers.size) await this.pod(['rm', '--force', '--ignore', '--time', '1', ...this.containers], cleanup);
    if (this.ownedNetwork) await this.pod(['network', 'rm', this.net], cleanup);
    if (this.preserveEvidence) return;
    if (this.volumes.size) await this.pod(['volume', 'rm', ...this.volumes], cleanup);
    await rm(this.directory, { recursive: true, force: true });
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
  cluster.disconnect(ledger, 'explicit reconnect');
  const open = () => openSocket(cluster, node, ledger.name);
  ledger.socket = transition ? await eventually(`reconnect ${ledger.name}`, open, { timeout: 90000, interval: 1000 }) : await open();
  ledger.ingress = node;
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
  return { name, payloadBytes, rows: [], files: new Set(), publicationRounds: 0,
    socket: null, objectId: null, actor: null, databaseBytes: null };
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
  if (Number.isSafeInteger(reply.databaseBytes) && reply.databaseBytes >= 0) ledger.databaseBytes = reply.databaseBytes;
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
  if (Number.isSafeInteger(saved.databaseBytes) && saved.databaseBytes >= 0) ledger.databaseBytes = saved.databaseBytes;
  await record('verified-rows', { object: ledger.name, node, count: ledger.rows.length,
    sha256: hash(JSON.stringify(saved.rows)), actor: saved.actor, databaseBytes: ledger.databaseBytes });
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
  await cluster.observePopulatedQuiet('before-owner-kill', before.nodeId);
  await cluster.sampleHeldShards('immediately-before-owner-kill');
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
  await cluster.restartSamples();
  const small = ledger('long-merged');
  const large = ledger('long-snapshot', 48 * 1024);
  ledgers.push(small, large);
  for (const item of ledgers) await connect(cluster, cluster.nodes[0], item);
  const { namespaceId } = await namespace(cluster, tenant);
  // One acknowledged write per object per forward durable publication, at the real default writer interval.
  // The two objects build their histories concurrently without issuing a sustained request burst.
  const originalCount = item => [...item.files].filter(key => key.includes('/log0-')).length;
  for (let i = 0; i < rounds; ++i) {
    await observeHistoryFiles(cluster, namespaceId, ledgers);
    const before = ledgers.map(item => publicationFrontier(item.files).through);
    await Promise.all(ledgers.map(write));
    let advanced;
    try {
      advanced = await eventually(`publication round ${i + 1}`, async () => {
        await observeHistoryFiles(cluster, namespaceId, ledgers);
        const frontiers = ledgers.map(item => publicationFrontier(item.files));
        for (const [index, frontier] of frontiers.entries()) {
          assert.ok(frontier.through > before[index], `${ledgers[index].name} forward durable publication`);
        }
        return frontiers;
      }, { timeout: 75000, interval: 2500 });
    } catch (error) {
      await record('history-publication-timeout', { round: i + 1,
        objects: ledgers.map((item, index) => {
          const frontier = publicationFrontier(item.files);
          return { name: item.name, before: before[index].toString(),
            through: frontier.through.toString(), keys: frontier.atFrontier, originals: originalCount(item) };
        }) });
      throw error;
    }
    for (const item of ledgers) ++item.publicationRounds;
    await record('history-publication', { round: i + 1, objects: ledgers.map((item, index) => ({
      name: item.name, rows: item.rows.length, before: before[index].toString(),
      through: advanced[index].through.toString(), keys: advanced[index].atFrontier,
      originals: originalCount(item),
    })) });
    if ((i + 1) % 10 === 0 || i === rounds - 1) await record('history-progress', { round: i + 1,
      objects: ledgers.map(item => ({ name: item.name, rows: item.rows.length,
        publications: item.publicationRounds, originals: originalCount(item) })) });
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
    assert.equal(item.publicationRounds, rounds, 'distinct forward publication rounds');
    if (!values.smoke) {
      const kind = item === small ? '/log1-' : '/snapshot-';
      assert.ok(before.some(key => key.includes(kind)), `${item.name} compaction remains visible before wake`);
    }
    const reply = await write(item);
    assert.notEqual(reply.actor, dormantActors[index], 'same socket wakes a newly constructed object');
    summaries.push({ object: item.name, publicationRounds: item.publicationRounds,
      originalFiles: originalCount(item),
      merged: before.filter(key => key.includes('/log1-')), snapshots: before.filter(key => key.includes('/snapshot-')),
      acknowledged: item.rows.length });
  }

  // A sleeping actor's reconstruction alone can reuse local database pages. Move each long
  // history through a graceful owner stop in its own turn so another node must recover it.
  for (const [index, item] of ledgers.entries()) {
    await connect(cluster, cluster.nodes[0], item, true);
    const [before] = await parked(cluster, tenant, [item]);
    if (!values.smoke) {
      const kind = item === small ? '/log1-' : '/snapshot-';
      const files = (await snapshotFiles(cluster, namespaceId, item)).filter(key => key.includes(kind));
      assert.ok(files.length, `${item.name} compaction visible before cold owner stop`);
      summaries[index].coldCompactionFiles = files;
    }
    const since = new Date().toISOString();
    await cluster.stopOwner(before.nodeId);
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
      cluster.disconnect(item, 'finished cold-owner check');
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
  await cluster.restartSamples();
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
await record('start', { target, old, scenarios, smoke: values.smoke, rounds, logToolSource,
  rollingGate: { maintainerMessage: 409, otherNodesContinuousMs: 60000,
    allRunningShortfallsEmpty: true, restoreExactPreStopHeldTotal: true } });
for (const name of scenarios) {
  const initial = name === 'upgrade' ? old : target;
  const cluster = new LocalCluster(await mkdtemp(join(root, `${name}-cluster-`)), initial, name);
  const ledgers = [];
  cluster.ledgers = ledgers;
  let failure;
  await record('scenario-start', { scenario: name, project: cluster.project, initial });
  try {
    // Images must be available locally from the separately verified build/release step.
    await cluster.start();
    await checkNodeSet(cluster, new Map(cluster.nodes.map(node => [node, initial])));
    await cluster.verifyBinaries('apiserver', initial);
    const tenant = await cluster.tenant('u2');
    await cluster.deploy(tenant, 'ledger', worker, deployment);
    await cluster.startStoreObservation();
    await runScenario[name](cluster, tenant, ledgers);
    await record('scenario-pass', { scenario: name, objects: ledgers.map(item => ({ name: item.name, acknowledged: item.rows.length })) });
  } catch (error) {
    failure = error;
    await record('scenario-fail', { scenario: name, message: error.message, acknowledged: ledgers.map(item => ({ name: item.name, count: item.rows.length })) });
    await cluster.diagnosticsFor(name, error).catch(diagnostic => console.error(diagnostic));
  } finally {
    try { await cluster.finishStoreObservation(); }
    catch (error) { await record('store-observation-unavailable', { scenario: name, message: error.message }); }
    for (const item of ledgers) cluster.disconnect(item, 'fixture teardown');
    try { await cluster.auditLogs(!failure); }
    catch (error) {
      await record('log-audit-fail', { scenario: name, message: error.message });
      failure ??= error;
    }
    try { await cluster.close(); }
    catch (error) {
      await record('scenario-cleanup-fail', { scenario: name, message: error.message });
      failure ??= error;
    }
    if (failure) throw failure;
  }
}
await record('complete', { target: target.commit, buildCommit: target.buildCommit, smoke: values.smoke });
