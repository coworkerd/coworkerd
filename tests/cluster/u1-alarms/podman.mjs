// Local-only U1 runner. The two release layouts and all images must already be present.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { chmod, copyFile, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { Cluster, eventually, waitForDurableMembership } from '../cluster.mjs';
import { fixtureStore } from '../fixture-store.mjs';
import { NodeLogs, overlapLines, shardRelease } from './log-audit.mjs';
import { measuredEntrypoint, StoreRates } from './store-rate.mjs';
import { policies, runU1 } from './load.mjs';

const { values: { old, candidate, image, smoke, 'log-kinds': logKinds } } = parseArgs({ options: {
  'log-kinds': { type: 'string' },
  old: { type: 'string' }, candidate: { type: 'string' }, image: { type: 'string' }, smoke: { type: 'boolean', default: false },
} });
assert.ok(old && candidate && image, 'pass --old DIR --candidate DIR --image LOCAL_IMAGE [--log-kinds PATH] [--smoke]');
assert.notEqual(resolve(old), resolve(candidate));
assert.match(image, /^[a-z0-9][a-z0-9._:/@-]*$/);
const weed = 'docker.io/chrislusf/seaweedfs@sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d';
const client = 'docker.io/library/node:22-trixie';
const base = '/var/lib/coworkerd';
const sec = base + '-secrets';
const entry = 'coworkerd-entrypoint';
const path = '/opt/coworkerd/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin';
const bind = (source, target) => ['-v', source + ':' + target + ':ro'];
const emit = (phase, data) => console.log(JSON.stringify({ at: Date.now(), phase, data }));
const files = ['coworkerd', 'coworkerd-apiserver', 'coworkerd-launcher', 'coworkerd-threaded',
  'coworkerd-syscalls-startup.txt', 'coworkerd-syscalls-steady.txt'];
async function stage(pkg, destination) {
  await mkdir(destination);
  const hashes = {};
  for (const file of [...files, entry]) {
    const src = file === entry ? join(pkg, 'docker/entrypoint.sh') : join(pkg, 'bin', file);
    const dest = join(destination, file);
    await copyFile(src, dest);
    await chmod(dest, file.endsWith('.txt') ? 0o644 : 0o755);
    hashes[file] = createHash('sha256').update(await readFile(src)).digest('hex');
  }
  return { destination, hashes };
}

class Local extends Cluster {
  pod(args, opts) {
    return super.command('podman', args, { timeout: 120000, ...opts });
  }

  commandWithOutput(program, args, opts) {
    assert.ok(program === 'podman' || (program === process.execPath && args[0] === resolve('cli/bin/cowctl.mjs')));
    return super.commandWithOutput(program, args, opts);
  }

  command(program, args, opts) {
    if (program === process.execPath) return super.command(program, args, opts);
    // Translate the repository's fixture-store and image-check calls without invoking its default engine.
    assert.equal(program, 'docker');
    assert.ok(args.includes('node:22-trixie') && ['run', 'image'].includes(args[0]));
    const translated = args.map(a => a === 'node:22-trixie' ? client : a.replace('volume-subpath=', 'subpath='));
    if (args[0] === 'run') translated.splice(1, 0, '--pull=never');
    return this.pod(translated, opts);
  }

  async prepareImage() {
    this.prefix = this.project + '_';
    this.net = this.prefix + 'backend';
    this.config = JSON.parse(await readFile(this.override)).services;
    this.old = await stage(old, join(this.directory, 'old'));
    this.target = await stage(candidate, join(this.directory, 'target'));
    assert.notEqual(this.old.hashes.coworkerd, this.target.hashes.coworkerd);
    emit('binaries', { old: this.old.hashes, target: this.target.hashes });
    for (const tag of [image, weed, client]) await this.pod(['image', 'exists', tag]);
  }

  volumes = [];
  containers = new Set();
  nodeArgs = new Map();

  async volume(name) {
    const v = this.prefix + name;
    await this.pod(['volume', 'create', '--opt', 'o=uid=10001,gid=10001', v]);
    this.volumes.push(v);
    return v;
  }

  async launch(name, args) {
    const id = this.prefix + name;
    await this.pod(['run', '--pull=never', '-d', '--init', '--name', id, '--network', this.net,
      '--network-alias', name, ...args]);
    this.containers.add(id);
  }

  product(pkg) {
    return ['--user', '10001:10001', '-e', 'PATH=' + path, ...bind(pkg.destination, '/opt/coworkerd/bin'),
      '-w', base, '--entrypoint', '/opt/coworkerd/bin/' + entry, image];
  }

  ready(name) {
    return eventually('ready ' + name, () => this.pod(['exec', this.prefix + name, entry, 'healthcheck',
      name === 'apiserver' ? name : 'node']), { timeout: 90000, interval: 500 });
  }

  async bringUp() {
    await this.pod(['network', 'create', '--internal', this.net]);
    this.ownedNetwork = true;
    const secrets = await this.volume('secrets');
    const data = await this.volume('data');
    const mount = (sub, target = sec) => ['--mount', 'type=volume,src=' + secrets + ',dst=' + target +
      ',subpath=' + sub + ',readonly'];
    const auth = ['-v', secrets + ':' + sec];
    const work = ['-v', (await this.volume('work')) + ':' + base];
    const prod = this.product(this.old);
    const once = ['run', '--pull=never', '--rm', '--network'];
    await this.pod([...once, 'none', ...auth, ...work, ...prod, 'secrets']);
    const storage = '/usr/local/bin/coworkerd-storage';
    const script = join(this.directory, 'storage.sh');
    await writeFile(script, measuredEntrypoint(await readFile('docker/storage-entrypoint.sh', 'utf8')), { mode: 0o644 });
    await chmod(script, 0o644);
    await this.launch('storage', ['--user', '10001:10001', ...bind(script, storage),
      '-v', data + ':/data:nocopy', ...mount('storage', '/config'), '--entrypoint', '/bin/sh', weed, storage]);
    const env = ['-e', 'COWORKERD_STORAGE_ENDPOINT=http://storage:8333'];
    await this.pod([...once, this.net, ...env, ...auth, ...work, ...prod, 'init'], { timeout: 155000 });
    const store = this.prefix + 'storage';
    const cpu = await this.pod(['exec', store, 'sh', '-ec',
      'nproc; cat /sys/fs/cgroup/cpu.max; grep ^Cpus_allowed_list: /proc/self/status']);
    const [processors, quota, allowed] = cpu.trim().split('\n');
    assert.match(processors, /^[1-9]\d*$/);
    emit('store-config', { image: weed, processors: Number(processors), quota, allowed });
    this.rates.start(store);
    await this.launch('apiserver', ['-p', '127.0.0.1::8940', ...mount('apiserver'), ...env, ...work, ...prod, 'apiserver']);
    for (const node of this.nodes) {
      const cfg = this.config[node];
      const nodeData = await this.volume(node);
      const args = ['--cpus', '2', '--network-alias', node + '-peer', '-p', '127.0.0.1::8930',
        '-v', nodeData + ':' + base, ...mount('nodes/' + node), ...env, '-e', 'COWORKERD_NODE_ID=' + node];
      for (const [k, v] of Object.entries(cfg.environment)) args.push('-e', k + '=' + v);
      for (const v of cfg.volumes) args.push(...bind(v.source, v.target));
      this.nodeArgs.set(node, args);
      await this.launch(node, [...args, ...prod, 'node']);
    }
    await Promise.all([...this.nodes, 'apiserver'].map(s => this.ready(s)));
  }

  async compose(args, opts) {
    switch (args[0]) {
      case 'pull': return;
      case 'up': return this.bringUp();
      case 'port': return this.pod(['port', this.prefix + args[1], args[2]], opts);
      case 'exec': return this.pod(['exec', this.prefix + args[2], ...args.slice(3)], opts);
      default: throw Error('unsupported fixture action ' + args[0]);
    }
  }

  async verify(node, pkg) {
    const id = this.prefix + node;
    assert.ok(this.containers.has(id) && this.volumes.includes(id));
    const version = await this.pod(['exec', id, 'coworkerd', '--version']);
    if (pkg === this.old) assert.match(version, /0\.7\.2\b/);
    const names = Object.keys(pkg.hashes);
    const list = await this.pod(['exec', id, 'sha256sum', ...names.map(s => '/opt/coworkerd/bin/' + s)]);
    assert.deepEqual(list.split('\n').map(s => s.slice(0, 64)), Object.values(pkg.hashes));
    const { membership } = await this.state(node);
    emit('verified-build', { node, version, instance: membership.instance, daemon: pkg.hashes.coworkerd });
    return membership.instance;
  }

  // Use the same VM clock as Date.now() in the Worker and Podman log
  // timestamps. Keep the driver clock for monotonic waits and S3 samples.
  async vmNow(node = this.nodes[0]) {
    const id = this.prefix + node;
    assert.ok(this.nodes.includes(node) && this.containers.has(id));
    const value = await this.pod(['exec', id, 'date', '+%s%3N']);
    assert.match(value.trim(), /^\d{13}$/);
    return Number(value);
  }

  async readNodeLogs() {
    const logs = await Promise.all(this.nodes.map(node =>
      this.commandWithOutput('podman', ['logs', '--tail', '1000', this.prefix + node])));
    return logs.flatMap(log => [log.stdout, log.stderr]);
  }

  overlaps = { 'node-1': 0, 'node-2': 0, 'node-3': 0 };
  captured = new Set();

  async captureStopped(node, id) {
    const file = this.logs.capture(node, id);
    this.captured.add(id);
    const log = await readFile(file, 'utf8');
    const lines = overlapLines(log);
    this.overlaps[node] += lines;
    if (lines) {
      process.exitCode = 1;
      emit('partner-overlap', { node, lines, counts: this.overlaps });
      try {
        const listing = await fixtureStore(this, 'sizes', 'do/');
        await writeFile(file + '.listing.json', JSON.stringify(listing.records), { mode: 0o600 });
      } catch {
        emit('listing-failed', { node });
      }
    }
    return log;
  }

  async replace(node, policy, previous, round) {
    const id = this.prefix + node;
    assert.ok(this.nodes.includes(node) && this.containers.has(id) && this.volumes.includes(id));
    assert.ok(policies[policy]);
    assert.ok(previous);
    const from = await this.vmNow(node);
    emit('drain', { round, node, policy, previous, alarmOnlyRate: this.rates.recent(Date.now() - 30000) });
    await this.pod(['stop', '--time', '55', id]);
    assert.equal(await this.pod(['inspect', '--format', '{{.State.ExitCode}}', id]), '0', 'drain exit');
    const release = shardRelease(await this.captureStopped(node, id), node);
    emit('shards-released', { round, node, policy, ...release });
    await this.pod(['rm', id]);
    this.containers.delete(id);
    this.captured.delete(id);
    await this.launch(node, [...this.nodeArgs.get(node), '-e', 'COWORKERD_UPLOAD_POLICY_FOR_TEST=' + policies[policy],
      ...this.product(this.target), 'node']);
    await this.refreshUrl(node);
    await this.ready(node);
    const instance = await this.verify(node, this.target);
    this.logs.stopped(node, from, await this.vmNow(node));
    return instance;
  }

  async finishLogs() {
    // Stop only this project's nodes, leaving storage and the API available
    // until every node has finished its drain. Retain logs before removal.
    const failures = [];
    for (const node of this.nodes) {
      const id = this.prefix + node;
      // A release check can fail after a complete capture but before replacement.
      if (!this.containers.has(id) || this.captured.has(id)) continue;
      const from = await this.vmNow(node).catch(() => null);
      try {
        await this.pod(['stop', '--time', '55', id], { cleanup: true });
        // Use the end of the drain in the captured stream below.
        const code = await this.pod(['inspect', '--format', '{{.State.ExitCode}}', id], { cleanup: true });
        assert.equal(code, '0', node + ' final drain');
      } catch (error) {
        failures.push(error);
      }
      try {
        const log = await this.captureStopped(node, id);
        const end = Date.parse(log.trimEnd().split('\n').at(-1).split(' ')[0]);
        assert.ok(from !== null && end >= from, node + ' missing final drain bounds');
        this.logs.stopped(node, from, end + 1);
      } catch (error) {
        failures.push(error);
      }
    }
    emit('partner-overlap-counts', { streams: this.logs.files.length, counts: this.overlaps });
    const counts = this.logs.audit(logKinds);
    if (counts) emit('log-counts', counts);
    if (failures.length) throw new AggregateError(failures, 'incomplete U1 shutdown or log capture');
  }

  async close() {
    const cleanup = { cleanup: true };
    if (this.containers.size) await this.pod(['rm', '--force', '--ignore', '--time', '1', ...this.containers], cleanup);
    if (this.ownedNetwork) await this.pod(['network', 'rm', this.net], cleanup);
    const keep = Object.values(this.overlaps).some(n => n > 0)
      ? ['data', ...this.nodes].map(name => this.prefix + name) : [];
    if (keep.length) emit('retained-volumes', { volumes: keep });
    const disposable = this.volumes.filter(v => !keep.includes(v));
    if (disposable.length) await this.pod(['volume', 'rm', ...disposable], cleanup);
    await rm(this.directory, { recursive: true, force: true });
  }
}

await mkdir('build', { recursive: true });
const cluster = new Local(await mkdtemp(resolve('build/pod-u1-')), null, AbortSignal.timeout(5400000));
cluster.project = cluster.env.COWORKERD_VERSION = 'cowc1051u1' + cluster.project.slice(-12);
const evidence = resolve('build', cluster.project);
await mkdir(evidence, { mode: 0o700 });
cluster.logs = new NodeLogs(evidence);
cluster.rates = new StoreRates(join(evidence, 'store.ndjson'), emit);
emit('start', { project: cluster.project, smoke });
try {
  await cluster.start();
  await waitForDurableMembership(cluster);
  for (const node of cluster.nodes) await cluster.verify(node, cluster.old);
  await runU1(cluster, {
    vmNow: () => cluster.vmNow(), quietStore: phase => cluster.rates.quiet(cluster, phase),
    replace: cluster.replace.bind(cluster), readNodeLogs: cluster.readNodeLogs.bind(cluster), emit, smoke,
  });
} catch (error) {
  process.exitCode = 1;
  console.error('U1 failed', error.message.split('\n')[0].slice(0, 420));
  await writeFile(join(evidence, 'error.txt'), String(error.stack), { mode: 0o600 });
  for (const id of cluster.containers) {
    const logs = await cluster.commandWithOutput('podman', ['logs', '--tail', '200', id], { cleanup: true }).catch(() => null);
    if (logs) await writeFile(join(evidence, id + '.log'), logs.stdout + '\n' + logs.stderr, { mode: 0o600 });
  }
} finally {
  try {
    await cluster.finishLogs();
  } finally {
    try {
      cluster.rates.finish();
    } finally {
      await cluster.close();
      emit('closed', { project: cluster.project });
    }
  }
}
