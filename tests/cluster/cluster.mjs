import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { closeSync, openSync } from 'node:fs';
import { randomBytes } from 'node:crypto';
import { chmod, copyFile, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { get } from 'node:http';
import { dirname, join } from 'node:path';
import { text } from 'node:stream/consumers';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual, promisify } from 'node:util';
import { seccompAuditSince } from './seccomp-audit.mjs';
import { removeFixtureImage } from './image-cleanup.mjs';
import { startStoppedStorage } from './storage-restart.mjs';

const exec = promisify(execFile);
const root = fileURLToPath(new URL('../../', import.meta.url));
const nodes = ['node-1', 'node-2', 'node-3'];

export async function request(base, path, { method = 'GET', token, body, timeout = 5000 } = {}) {
  const headers = token ? { authorization: `Bearer ${token}` } : {};
  if (body !== undefined) headers['content-type'] = 'application/json';
  const response = await fetch(base + path, {
    method, headers, body: JSON.stringify(body), signal: AbortSignal.timeout(timeout),
  });
  const text = await response.text();
  return { status: response.status, text };
}

// Reach the published IPv4 port using a single-label authority. A numeric
// Host can need a fresh hostname-claim lookup during a storage outage.
export function getDefaultHost(base, path, signal) {
  return new Promise((resolve, reject) => {
    get(new URL(path, base), { headers: { host: 'localhost' }, signal }, response => {
      text(response).then(body => resolve({
        status: response.statusCode, text: body, retryAfter: response.headers['retry-after'],
      }), reject);
    }).on('error', reject);
  });
}

export function assertStatus(response, status, description) {
  if (response.status !== status) {
    assert.equal(response.status, status, `${description}: HTTP ${response.status}\n${response.text}`);
  }
}

export function json(response, status, description) {
  assertStatus(response, status, description);
  try {
    return JSON.parse(response.text);
  } catch (error) {
    throw new Error(`${description}: HTTP ${status} response could not be parsed as JSON (${error.message})\n${response.text}`,
      { cause: error });
  }
}

// Only this signal asks for another observation. In particular an assertion,
// a failed request and a malformed answer are never evidence of readiness lag.
class NotReady extends Error {}

export function notReady(reason) {
  throw new NotReady(reason);
}

export async function eventually(description, probe, { timeout = 30000, interval = 200 } = {}) {
  const deadline = performance.now() + timeout;
  let first;
  let waits = 0;
  for (;;) {
    try {
      return await probe();
    } catch (error) {
      if (!(error instanceof NotReady)) {
        throw new Error(`${description}: 1 unexpected result after ${waits} waits: ${error?.message ?? error}`,
          { cause: error });
      }
      first ??= error;
      ++waits;
      if (performance.now() >= deadline) {
        throw new Error(`${description} within ${timeout} ms: ${waits} pending observations, first: ${first.message}, last: ${error.message}`,
          { cause: first });
      }
    }
    await delay(interval);
  }
}

// A caller names the pre-execution refusals possible in this phase.
// An unrelated 503, including RESULT_UNCERTAIN, is an unexpected answer.
export function durableAnswer(reply, label, waitingFor) {
  if (reply.status === 503 && waitingFor.length) {
    const error = json(reply, 503, label);
    if (waitingFor.includes(error?.code) && error.dispatched === false && error.retryable === true) {
      notReady(`${label}: HTTP 503 ${reply.text}`);
    }
  }
  return json(reply, 200, label);
}

// A published position identifies the write even with --no-wait.
// Use waitForChange for confirmation by this fixture's exact members.
export function deploymentPosition(report) {
  const position = /^  (?:confirmed by \d+ nodes?|published) \(writer ([0-9a-f]{16}), sequence ([1-9][0-9]*)\)/m.exec(report);
  if (position) return { writer: position[1], sequence: position[2] };
}

export async function waitForDurableMembership(cluster, candidates = cluster.nodes) {
  // An early call can claim a shard or confirm a write using an incomplete
  // membership view.
  const expected = candidates.toSorted();
  await eventually('all nodes see every durable candidate', async () => {
    const states = await Promise.all(cluster.nodes.map(node => cluster.state(node)));
    for (const [i, { membership }] of states.entries()) {
      const active = membership.members.filter(member => member.durableProcesses > 0 && member.state === 'active');
      const seen = active.map(member => member.nodeId).sort();
      if (!isDeepStrictEqual(seen, expected)) notReady(`${cluster.nodes[i]} sees ${seen}, waiting for ${expected}`);
    }
  });
}

export class Cluster {
  constructor(directory, kernel, signal, {
    holdPeerAcks = false, objectDrainGate = false, durableFixtureNodes = [], membership, confirmTimeoutMs, versionDrainTimeoutMs,
    controlDurableLifecycle = false, writableDurableLifecycle = false, delayRecoveryPeers = false, fatalTestBinary, webSocketsPerNode, configureNode,
    budgetLifetime, nodeEnvironment, nodeVolumes, nodeComposeResources, binariesDirectory, singleNode = false, publishPeerPorts = false, productRoot = root, platformFixture,
    databaseAlarmFixture = false, alarmWallMs, alarmRetryStartMs, launcherSandbox = false, ordinaryJoinGateNode, ordinaryTestBinary,
    composeOverlay, useComposeNodeConfig = false, daemonSampleFixture = false, fourNodes = false,
    trialOnlyProxy = false, apiserverMembership,
  } = {}) {
    this.directory = directory;
    this.kernel = kernel;
    this.signal = signal;
    this.project = `coworkerd-test-${randomBytes(6).toString('hex')}`;
    this.urls = {};
    this.nodes = singleNode ? nodes.slice(0, 1) : fourNodes ? [...nodes, 'node-4'] : nodes;
    this.env = {
      ...Object.fromEntries(Object.entries(process.env).filter(([name]) => !/^(COMPOSE_|COWORKERD_|COWCTL_)/.test(name))),
      COWORKERD_VERSION: this.project,
      COWORKERD_HTTP_PORT: '0', COWORKERD_HTTP_PORT_2: '0', COWORKERD_HTTP_PORT_3: '0', COWORKERD_CONTROL_PORT: '0',
      ...(launcherSandbox && process.env.COWORKERD_SANDBOX_APPARMOR_PROFILE && {
        COWORKERD_SANDBOX_APPARMOR_PROFILE: process.env.COWORKERD_SANDBOX_APPARMOR_PROFILE,
      }),
      WRANGLER_SEND_METRICS: 'false',
      TMPDIR: directory,
    };
    // docker/docker-compose.yml starts ghcr.io/coworkerd/coworkerd:$COWORKERD_VERSION; built under that name, the
    // fixture is never pulled.
    this.image = `ghcr.io/coworkerd/coworkerd:${this.project}`;
    this.releaseImage = process.env.COWORKERD_CLUSTER_RELEASE_IMAGE;
    this.cowctl = process.env.COWORKERD_CLUSTER_COWCTL;
    this.override = join(directory, 'compose.json');
    this.objectDrainGate = objectDrainGate ? join(directory, 'object-drain') : null;
    this.peerAckGate = holdPeerAcks ? join(directory, 'peer-acks') : null;
    this.fatalTestBinary = fatalTestBinary;
    this.fatalControl = fatalTestBinary ? join(directory, 'fatal-control') : null;
    this.writableDurableLifecycle = writableDurableLifecycle;
    this.durableLifecycleGate = controlDurableLifecycle ? join(directory, 'durable-lifecycle') : null;
    this.ordinaryJoinGateNode = ordinaryJoinGateNode;
    this.ordinaryJoinGate = ordinaryJoinGateNode ? join(directory, 'ordinary-join') : null;
    this.ordinaryTestBinary = ordinaryTestBinary;
    this.daemonSampleDirectory = daemonSampleFixture ? join(directory, 'daemon-sample') : null;
    this.daemonSampleNode = typeof daemonSampleFixture === 'string' ? daemonSampleFixture : undefined;
    this.recoveryRelayGate = delayRecoveryPeers ? join(directory, 'recovery-relay') : null;
    this.durableFixtureNodes = new Set(durableFixtureNodes);
    this.membership = membership;
    this.confirmTimeoutMs = confirmTimeoutMs;
    this.versionDrainTimeoutMs = versionDrainTimeoutMs;
    this.webSocketsPerNode = webSocketsPerNode;
    this.budgetLifetime = budgetLifetime;
    this.configureNode = configureNode;
    this.nodeEnvironment = nodeEnvironment;
    this.nodeVolumes = nodeVolumes;
    this.nodeComposeResources = nodeComposeResources;
    this.binariesDirectory = binariesDirectory;
    this.productRoot = productRoot;
    this.publishPeerPorts = publishPeerPorts;
    this.platformFixture = platformFixture;
    this.databaseAlarmFixture = databaseAlarmFixture;
    this.alarmWallMs = alarmWallMs;
    this.alarmRetryStartMs = alarmRetryStartMs;
    this.launcherSandbox = launcherSandbox;
    this.composeOverlay = composeOverlay;
    this.useComposeNodeConfig = useComposeNodeConfig;
    this.trialOnlyProxy = trialOnlyProxy;
    this.apiserverMembership = apiserverMembership;
  }

  async commandWithOutput(program, args, { cwd = this.directory, token, env, cleanup = false, timeout = 60000,
    maxBuffer = 4 * 1024 * 1024 } = {}) {
    try {
      const { stdout, stderr } = await exec(program, args, {
        cwd, env: { ...this.env, ...env, ...(token && { COWCTL_TOKEN: token }) },
        timeout, signal: cleanup ? undefined : this.signal, maxBuffer,
      });
      return { stdout: stdout.trim(), stderr: stderr.trim() };
    } catch (error) {
      throw new Error(`${program} ${args.join(' ')} failed (${error.signal ?? error.code})\n${error.stderr ?? ''}${error.stdout ?? ''}`);
    }
  }

  async command(program, args, options) {
    return (await this.commandWithOutput(program, args, options)).stdout;
  }

  composeArgs(args) {
    return [
      'compose', '--env-file', '/dev/null', '--project-name', this.project,
      ...(this.nodes.length > 1 ? ['--profile', 'cluster'] : []),
      '-f', join(this.productRoot, 'docker/docker-compose.yml'),
      ...(this.launcherSandbox ? ['-f', join(this.productRoot, 'docker/docker-compose.sandbox.yml')] : []),
      ...[this.composeOverlay].flat().filter(Boolean).flatMap(file => ['-f', file]),
      ...(this.firstCase ? ['-f', join(root, 'tests/cluster/bucket-census.yml')] : []),
      '-f', this.override, ...args,
    ];
  }

  composeWithOutput(args, options) {
    return this.commandWithOutput('docker', this.composeArgs(args), options);
  }

  compose(args, options) {
    return this.command('docker', this.composeArgs(args), options);
  }

  startStorage(options = {}) {
    return startStoppedStorage({
      compose: (args, opts) => this.composeWithOutput(args, opts),
      command: (program, args, opts) => this.commandWithOutput(program, args, opts),
    }, this.firstCase ? { probeService: 'census', storageHost: 'store', ...options } : options);
  }

  async prepareImage() {
    const fixture = this.objectDrainGate || this.platformFixture || this.databaseAlarmFixture ||
      this.alarmWallMs !== undefined || this.alarmRetryStartMs !== undefined;
    const binaries = this.binariesDirectory ?? process.env.COWORKERD_CLUSTER_BIN_DIR ?? join(this.productRoot, 'build');
    if (this.releaseImage && !this.fatalTestBinary && !this.ordinaryTestBinary) {
      if (!fixture) {
        await this.command('docker', ['tag', this.releaseImage, this.image]);
        return;
      }
      // Keep the shipped image layers and substitute only the node with test hooks.
      const context = join(this.directory, 'image');
      await mkdir(context);
      await copyFile(join(binaries, 'coworkerd-platform-test'), join(context, 'coworkerd'));
      await writeFile(join(context, 'Dockerfile'), 'ARG RELEASE_IMAGE\nFROM ${RELEASE_IMAGE}\nCOPY coworkerd /opt/coworkerd/bin/coworkerd\n');
      await this.command('docker', ['build', '--tag', this.image, '--build-arg',
        `RELEASE_IMAGE=${this.releaseImage}`, context], { timeout: 240000 });
      return;
    }
    const context = join(this.directory, 'image');
    await Promise.all(['bin', 'docker'].map(dir => mkdir(join(context, dir), { recursive: true })));
    const files = Object.fromEntries(['coworkerd', 'coworkerd-apiserver', 'coworkerd-launcher']
      .map(file => [`bin/${file}`, join(binaries, file)]));
    if (fixture) {
      files['bin/coworkerd'] = join(binaries, 'coworkerd-platform-test');
    }
    for (const file of ['workerd', 'coworkerd-threaded']) files[`bin/${file}`] = join(this.kernel, file);
    if (this.fatalTestBinary) files['bin/coworkerd-threaded'] = this.fatalTestBinary;
    if (this.ordinaryTestBinary) files['bin/coworkerd-threaded'] = this.ordinaryTestBinary;
    for (const phase of ['startup', 'steady']) {
      const file = `coworkerd-syscalls-${phase}.txt`;
      files[`bin/${file}`] = join(this.kernel, 'allowlist', file);
    }
    for (const file of ['docker/Dockerfile', 'docker/entrypoint.sh']) files[file] = join(this.productRoot, file);
    await Promise.all(Object.entries(files).map(([file, source]) => copyFile(source, join(context, file))));
    await this.command('docker', ['build', '--tag', this.image, '-f', join(context, 'docker/Dockerfile'), context], { timeout: 240000 });
  }

  census(name) {
    return this.compose(['exec', '-T', 'census', 'node', '/storage/census.mjs', name], { maxBuffer: 64 * 1024 * 1024 });
  }

  async start() {
    if (this.objectDrainGate) await mkdir(this.objectDrainGate, { mode: 0o755 });
    if (this.peerAckGate) await mkdir(this.peerAckGate, { mode: 0o755 });
    if (this.fatalControl) await mkdir(this.fatalControl, { mode: 0o755 });
    if (this.durableLifecycleGate) {
      await mkdir(this.durableLifecycleGate, { mode: 0o755 });
      // The container runs as UID 10001, which differs from the Linux runner.
      // Explicit chmod also survives the host umask. Only this per-test scratch
      // directory is shared for node-written markers and host-written gates.
      if (this.writableDurableLifecycle) await chmod(this.durableLifecycleGate, 0o777);
    }
    if (this.ordinaryJoinGate) await mkdir(this.ordinaryJoinGate, { mode: 0o755 });
    if (this.daemonSampleDirectory) await mkdir(this.daemonSampleDirectory, { mode: 0o755 });
    const overrides = {};
    if (this.firstCase) overrides.census = { environment: { FIRST_CASE: this.firstCase } };
    const extraNode = this.nodes[3];
    if (extraNode) {
      overrides.secrets = { environment: { COWORKERD_NODE_IDS: this.nodes.join(',') } };
      overrides[extraNode] = {
        image: this.image, init: true, stop_grace_period: '45s',
        depends_on: { init: { condition: 'service_completed_successfully' } },
        healthcheck: { test: ['CMD', 'coworkerd-entrypoint', 'healthcheck'], interval: '1s', retries: 60 },
        networks: { frontend: {}, backend: { aliases: [`${extraNode}-peer`] } },
        ports: ['127.0.0.1:0:8930'],
      };
    }
    if (this.budgetLifetime) {
      overrides['budget-origin'] = {
        image: 'node:22-trixie', networks: ['backend'],
        command: ['node', '-e', this.budgetLifetime.originSource ?? `require("node:http").createServer((_, res) => {
          const delay = ${JSON.stringify(this.budgetLifetime.delayMs ?? 0)};
          if (delay > 0) setTimeout(() => res.end("origin"), delay);
          else res.end("origin");
        }).listen(8080, "0.0.0.0")`],
      };
    }
    const platformSource = this.platformFixture && await readFile(join(this.productRoot, 'tests/cluster/platform.js'), 'utf8');
    if (this.recoveryRelayGate) {
      await mkdir(this.recoveryRelayGate, { mode: 0o755 });
      overrides['recovery-relay'] = {
        image: 'node:22-trixie', command: ['node', '/relay.mjs'], networks: ['backend'],
        volumes: [
          { type: 'bind', source: join(root, 'tests/cluster/recovery-relay.mjs'), target: '/relay.mjs', read_only: true },
          { type: 'bind', source: this.recoveryRelayGate, target: '/gates', read_only: true },
        ],
      };
    }
    if (this.trialOnlyProxy) {
      overrides['trial-only-proxy'] = {
        image: 'node:22-trixie', command: ['node', '/proxy.mjs'],
        networks: ['frontend', 'backend'],
        ports: ['127.0.0.1:0:18000'],
        volumes: [
          { type: 'bind', source: join(root, 'tests/cluster/trial-only-proxy.mjs'), target: '/proxy.mjs', read_only: true },
        ],
      };
    }
    if (this.apiserverMembership) {
      const apiConfig = join(this.directory, 'apiserver.json');
      const apiTarget = '/tmp/cluster-test-apiserver.json';
      await writeFile(apiConfig, JSON.stringify({
        secrets: { keyFile: '/var/lib/coworkerd-secrets/secrets-key.json' },
        storage: {
          endpoint: 'http://storage:8333',
          bucket: 'coworkerd',
          region: 'us-east-1',
          credentialsFile: '/var/lib/coworkerd-secrets/deploy.json',
          max503Retries: 0,
        },
        membership: this.apiserverMembership,
        control: { listenAddress: '0.0.0.0:8940', temporaryDirectory: '/tmp' },
      }));
      overrides.apiserver = {
        environment: { COWORKERD_CONFIG: apiTarget },
        volumes: [{ type: 'bind', source: apiConfig, target: apiTarget, read_only: true }],
      };
    }
    const candidates = [];
    let usesPeers = false;
    for (const node of this.nodes) {
      const settings = this.useComposeNodeConfig ? undefined : this.configureNode?.(node);
      if (settings?.durableObjects?.processes !== 0) {
        candidates.push(node);
        if (settings?.durableObjects?.peers !== 0) usesPeers = true;
      }
      const peer = `${node}-peer:8934`;
      const secrets = '/var/lib/coworkerd-secrets';
      const config = join(this.directory, `${node}.json`);
      const target = '/tmp/cluster-test-node.json';
      if (!this.useComposeNodeConfig) await writeFile(config, JSON.stringify({
        nodeId: node, stackDirectory: '/var/lib/coworkerd', listenAddress: '0.0.0.0:8930',
        advertisedAddress: this.recoveryRelayGate ? `recovery-relay:${18001 + nodes.indexOf(node)}`
          : this.trialOnlyProxy ? `trial-only-proxy:${18001 + nodes.indexOf(node)}` : peer,
        peerListenAddress: this.publishPeerPorts ? '0.0.0.0:8934' : peer,
        secrets: { keyFile: `${secrets}/secrets-key.json` },
        peerAuth: { keyFile: `${secrets}/cluster-key.json` },
        storage: { endpoint: 'http://storage:8333', credentialsFile: `${secrets}/server.json` },
        egress: { clusterAddresses: ['apiserver:8940'], ...(this.budgetLifetime ? {
          timeoutMs: this.budgetLifetime.originTimeoutMs,
        } : {}) },
        // Pin stateless ingress to the receiving node and its sole ordinary process.
        ingressPlacement: false, processPool: { count: 1 },
        ...(node === nodes[0] && this.webSocketsPerNode ? { ingress: { webSocketsPerNode: this.webSocketsPerNode } } : {}),
        ...(this.fatalControl ? { quarantineProcesses: 1 } : {}),
        membership: this.membership,
        ...(this.durableFixtureNodes.has(node) ? {
          durableObjects: {
            checkpointBytes: 65536, confirmTimeoutMs: this.confirmTimeoutMs,
            versionDrainTimeoutMs: this.versionDrainTimeoutMs,
          },
          rotation: { drainTimeoutMs: 3000, termGraceMs: 1000 },
        } : {}),
        ...(this.recoveryRelayGate ? {
          durableObjects: { peerBufferBytes: 1048576, confirmTimeoutMs: 1000, recoverParallelism: 1 },
        } : {}),
        ...settings,
      }));
      const extraService = overrides[node];
      const nodeEnvironment = this.nodeEnvironment?.(node) ?? {};
      overrides[node] = {
        ...extraService,
        ...(typeof this.nodeComposeResources === 'function'
          ? this.nodeComposeResources(node, nodeEnvironment) : this.nodeComposeResources),
        ...(this.publishPeerPorts && { ports: ['127.0.0.1:0:8934'] }),
        ...(this.webSocketsPerNode ? { ulimits: { nofile: { soft: 1024, hard: 524288 } } } : {}),
        // Keep a killed owner down so that only a different node can recover the object.
        restart: 'no',
        environment: {
          ...(extraService && { COWORKERD_NODE_ID: node }),
          ...nodeEnvironment, ...(!this.useComposeNodeConfig && { COWORKERD_CONFIG: target }),
        },
        volumes: [
          ...(extraService ? [
            `${node}-data:/var/lib/coworkerd`,
            { type: 'volume', source: 'secrets', target: secrets, read_only: true, volume: { subpath: `nodes/${node}` } },
          ] : []),
          ...(!this.useComposeNodeConfig ? [{ type: 'bind', source: config, target, read_only: true }] : []),
          ...(this.nodeVolumes?.(node) ?? []),
        ],
      };
      if (this.budgetLifetime) overrides[node].environment.COWORKERD_LEASE_TTL_MS = String(this.budgetLifetime.leaseMs);
      if (this.alarmRetryStartMs !== undefined) {
        overrides[node].environment.COWORKERD_TEST_ALARM_RETRY_START_MS = String(this.alarmRetryStartMs);
      }
      if (this.alarmWallMs !== undefined) {
        overrides[node].environment.COWORKERD_TEST_ALARM_WALL_MS = String(this.alarmWallMs);
      }
      if (this.databaseAlarmFixture) {
        const target = '/tmp/coworkerd-database-alarm-fixture.js';
        overrides[node].environment.COWORKERD_TEST_DATABASE_ALARM_FIXTURE = target;
        overrides[node].volumes.push({ type: 'bind', source: join(root, 'tests/cluster/database-alarm-fixture.js'),
          target, read_only: true });
      }
      if (platformSource) {
        const directory = join(this.directory, `${node}-platform`);
        const target = '/tmp/coworkerd-platform-test';
        await mkdir(directory, { mode: 0o755 });
        await Promise.all([
          writeFile(join(directory, 'config.json'), JSON.stringify({ release: node, classes: this.platformFixture(node) })),
          writeFile(join(directory, 'platform.js'), `${platformSource}\nconst fixtureBuild = ${JSON.stringify(node)};\n`),
        ]);
        overrides[node].environment.COWORKERD_PLATFORM_FIXTURE = `${target}/config.json`;
        overrides[node].volumes.push({ type: 'bind', source: directory, target, read_only: true });
      }
      if (this.durableLifecycleGate && this.durableFixtureNodes.has(node)) {
        const gate = '/tmp/cluster-test-durable-lifecycle';
        overrides[node].environment.COWORKERD_DO_TEST_LIFECYCLE_DIR = gate;
        overrides[node].volumes.push({ type: 'bind', source: this.durableLifecycleGate, target: gate, read_only: !this.writableDurableLifecycle });
      }
      if (this.objectDrainGate) {
        const gate = '/tmp/cluster-test-object-drain';
        if (node === nodes[0]) overrides[node].environment.COWORKERD_TEST_OBJECT_DRAIN_GATE = gate + '/notice';
        if (node === nodes[1]) {
          overrides[node].environment.COWORKERD_NATIVE_SHARED_HOLD_REGISTRATION_FOR_TEST = gate + '/registration';
          overrides[node].environment.COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST = '1';
        }
        overrides[node].volumes.push({ type: 'bind', source: this.objectDrainGate, target: gate, read_only: true });
      }
      if (this.peerAckGate) {
        const gate = '/tmp/cluster-test-peer-acks';
        overrides[node].environment.COWORKERD_HOLD_PEER_ACK_FOR_TEST = `${gate}/hold`;
        if (this.durableFixtureNodes.has(node)) {
          overrides[node].environment.COWORKERD_CUT_DURABLE_CHANNEL_FOR_TEST = `${gate}/loss-${node}`;
        }
        overrides[node].volumes.push({ type: 'bind', source: this.peerAckGate, target: gate, read_only: true });
      }
      if (node === this.ordinaryJoinGateNode) {
        const gate = '/tmp/cluster-test-ordinary-join';
        overrides[node].environment.COWORKERD_TEST_ORDINARY_JOIN_GATE = `${gate}/hold`;
        overrides[node].volumes.push({ type: 'bind', source: this.ordinaryJoinGate, target: gate, read_only: true });
      }
      if (this.daemonSampleDirectory && (!this.daemonSampleNode || node === this.daemonSampleNode)) {
        const target = '/tmp/cluster-test-daemon-sample';
        overrides[node].environment.COWORKERD_TEST_DAEMON_MEMORY_SAMPLE = `${target}/sample`;
        overrides[node].volumes.push({ type: 'bind', source: this.daemonSampleDirectory, target, read_only: true });
      }
      if (this.fatalControl && node === nodes[0]) {
        overrides[node].volumes.push({ type: 'bind', source: this.fatalControl,
          target: '/tmp/coworkerd-fatal-test', read_only: true });
      }
    }
    await writeFile(this.override, JSON.stringify({
      services: overrides,
      ...(extraNode && { volumes: { [`${extraNode}-data`]: {} } }),
    }));
    console.log(`Preparing ${this.image}`);
    await this.prepareImage();
    this.built = true;
    console.log(`Starting Compose project ${this.project}`);
    this.started = true;
    // The time limit of the start covers the containers, not the download of their images.
    await this.compose(['pull', '--quiet', '--policy', 'missing'], { timeout: 600000 });
    // Many cases start a client or an origin of their own from this image, some between two timed steps.
    await this.command('docker', ['image', 'inspect', '--format', '{{.Id}}', 'node:22-trixie'])
      .catch(() => this.command('docker', ['pull', '--quiet', 'node:22-trixie'], { timeout: 600000 }));
    this.startedAt = Date.now();
    await this.compose(['up', '-d', '--wait', '--wait-timeout', '120'], { timeout: 180000 });
    await Promise.all([...this.nodes, 'apiserver'].map(service => this.refreshUrl(service)));
    this.admin = await this.compose(['exec', '-T', 'apiserver', 'coworkerd-entrypoint', 'tool', 'admin-credential']);
    this.management = await this.compose(['exec', '-T', 'apiserver', 'coworkerd-entrypoint', 'tool', 'token']);
    await eventually('registered nodes', async () => {
      const status = await this.api('/v1/status');
      const seen = status.nodes.map(node => node.nodeId).sort();
      if (!isDeepStrictEqual(seen, this.nodes)) notReady(`registered ${seen}, waiting for ${this.nodes}`);
    });
    // Registration can reach the API server before a partner has listed the
    // owner. Wait before the first open can select partners for a write.
    if (usesPeers && candidates.length > 1) await waitForDurableMembership(this, candidates);
  }

  async refreshUrl(service, { cleanup = false } = {}) {
    const address = await this.compose(['port', service, service === 'apiserver' ? '8940' : '8930'], { cleanup });
    assert.match(address, /^127\.0\.0\.1:\d+$/);
    this.urls[service] = `http://${address}`;
  }

  async api(path, options = {}) {
    const { token = this.admin, status = 200, ...requestOptions } = options;
    return json(await request(this.urls.apiserver, path, { ...requestOptions, token }), status, path);
  }

  async state(node, { timeout } = {}) {
    return json(await request(this.urls[node], '/__coworkerd/state', { token: this.management, timeout }), 200, `${node} state`);
  }

  async forwardingLoopCount(node) {
    const { server: { pid } } = await this.state(node);
    assert.ok(Number.isSafeInteger(pid) && pid > 0);
    // A short-lived task can exit between expanding the glob and reading comm.
    // Keep failures for surviving tasks and require the server's leader throughout.
    const names = await this.compose(['exec', '-T', node, 'sh', '-ec', `
      cd "$1"
      test -r .
      for task in [0-9]*; do
        if IFS= read -r name < "$task/comm"; then
          printf '%s\n' "$name"
        elif [ -e "$task" ]; then
          exit 1
        fi
      done
      test -d "$2"
    `, 'read-task-names', `/proc/${pid}/task`, String(pid)]);
    return names.split('\n').filter(name => /^cow-ingress-\d+$/.test(name)).length;
  }

  async tenant(name, quotas) {
    const { change: creation } = await this.api('/v1/tenants', { method: 'POST', body: { name, quotas } });
    const path = `/v1/tenants/${name}`;
    const { credential: token } = await this.api(`${path}/credentials`, { method: 'POST', body: {} });
    assert.ok(token, 'tenant credential was issued');
    const tenant = { name, path, token, creation };
    if (name === this.budgetLifetime?.tenant) await this.grantPrivateNetwork(tenant);
    return tenant;
  }

  // Ask about the acknowledged writer position, including for a cold
  // tenant. A partial membership listing cannot confirm every fixture node.
  async waitForChange(tenantPath, change, options) {
    const { writer, sequence } = change ?? {};
    assert.match(writer, /^[0-9a-f]{16}$/, 'expected the publication writer');
    assert.match(sequence, /^[1-9][0-9]{0,19}$/, 'expected the publication sequence');
    assert.ok(BigInt(sequence) <= 18446744073709551615n, 'publication sequence out of range');
    const path = `${tenantPath}/deployment?writer=${writer}&sequence=${sequence}`;
    await eventually(`every fixture node confirmed ${path}`, async () => {
      const result = await this.api(path);
      if (result.complete === false || result.unconfirmed > 0 || result.confirmed < this.nodes.length ||
          !isDeepStrictEqual(result.confirmedNodes.toSorted(), this.nodes.toSorted())) {
        notReady(`deployment confirmations: ${JSON.stringify(result)}`);
      }
      assert.equal(result.complete, true);
      assert.equal(result.unconfirmed, 0);
      assert.equal(result.confirmed, this.nodes.length);
    }, options);
  }

  async grantPrivateNetwork(tenant) {
    const { change } = await this.api(tenant.path, { method: 'PATCH', body: { egress: { privateNetwork: true } } });
    await this.waitForChange(tenant.path, change);
  }

  async deploy(tenant, name, source, { version = 'v1', wrangler = {}, activate = true, files = {} } = {}) {
    const cwd = join(this.directory, `${tenant.name}-${name}`);
    await mkdir(cwd, { recursive: true });
    await Promise.all([
      writeFile(join(cwd, 'index.js'), source),
      ...Object.entries(files).map(async ([relative, content]) => {
        const target = join(cwd, relative);
        await mkdir(dirname(target), { recursive: true });
        await writeFile(target, content);
      }),
      writeFile(join(cwd, 'wrangler.json'), JSON.stringify({
        name, main: 'index.js', compatibility_date: '2026-10-01', ...wrangler,
      })),
      writeFile(join(cwd, 'cowctl.json'), JSON.stringify({
        tenant: tenant.name, controlPlane: this.urls.apiserver, ingress: this.urls[nodes[0]], worker: name,
      })),
    ]);
    const args = ['deploy', '--version', version];
    if (!activate) args.push('--no-activate');
    const report = await this.runCowctl(args, { cwd, token: tenant.token });
    console.log(report);
    return deploymentPosition(report);
  }

  runCowctl(args, options = {}) {
    if (args[0] === 'deploy') {
      options = { ...options, env: { ...options.env, COWCTL_DEPLOY_PROGRESS: '1' } };
    }
    if (this.cowctl) return this.command(this.cowctl, args, options);
    return this.command(process.execPath, [join(root, 'cli/bin/cowctl.mjs'), ...args], options);
  }

  async diagnostics(name = 'suite', failure) {
    const directory = join(root, 'build', 'cluster-diagnostics', this.project, name);
    try {
      await mkdir(directory, { recursive: true, mode: 0o700 });
    } catch (error) {
      console.error(`Could not create ${directory}: ${error.message}`);
      return;
    }
    console.error(`Cluster failure diagnostics: ${directory}`);
    const capture = async (label, collect) => {
      try {
        await collect();
      } catch (error) {
        console.error(`Could not collect ${label} for ${this.project}/${name}: ${error.message}`);
      }
    };
    if (failure) {
      await capture('failure report', () => writeFile(join(directory, 'failure.txt'), `${failure.stack ?? failure}\n`));
    }
    if (!this.started) return;

    const options = { cleanup: true, timeout: 10000 };
    const composeLog = join(directory, 'compose.log');
    await Promise.all([
      ...(this.launcherSandbox ? [capture('host seccomp audit', async () => {
        const output = process.platform === 'linux'
          ? await seccompAuditSince((program, args) => this.command(program, args, options), this.startedAt)
          : '# Host seccomp audit unavailable outside Linux. Run on the Docker host to collect it.\n';
        await writeFile(join(directory, 'kernel-seccomp.log'), output, { mode: 0o600 });
      })] : []),
      capture('Compose status', async () => {
        const status = await this.compose(['ps', '-a'], options);
        console.error(status);
        await writeFile(join(directory, 'compose-ps.txt'), `${status}\n`);
      }),
      capture('Compose logs', async () => {
        const fd = openSync(composeLog, 'w');
        try {
          // Write both streams directly so the tail survives even if the log exceeds execFile's buffer.
          const child = spawn('docker', this.composeArgs(['logs', '--no-color']), {
            cwd: this.directory, env: this.env, stdio: ['ignore', fd, fd],
            timeout: options.timeout, killSignal: 'SIGKILL',
          });
          const [code, signal] = await once(child, 'close');
          if (code !== 0) throw new Error(`docker compose logs exited with ${signal ?? code}`);
        } finally {
          closeSync(fd);
        }
        console.error(await this.command('tail', ['-n', '40', composeLog], options));
      }),
      // Copy the log directories, including rotations, even if a test stopped a node.
      ...this.nodes.map(node => capture(`${node} child logs`, () => this.compose([
        'cp', `${node}:/var/lib/coworkerd/logs`, join(directory, node),
      ], options))),
    ]);
  }

  async reportMemory() {
    try {
      const running = await this.compose(['ps', '-q', '--status', 'running']);
      const usage = await this.command('docker', [
        'stats', '--no-stream', '--format', '{{.Name}} {{.MemUsage}}', ...running.split(/\s+/).filter(Boolean),
      ], { timeout: 10000 });
      console.log(`Docker memory before cases:\n${usage}`);
    } catch (error) {
      console.warn(`Docker memory sample unavailable: ${error.message}`);
    }
  }

  async close() {
    try {
      if (this.started) {
        // Once the nodes and the API server have ended and the bucket is read, only the recorder and the store still
        // run. The recorder ignores the stop signal and the store needs more than five seconds, so `down` would wait
        // for the time limit of each and kill them then. It still does that when this fails.
        if (this.bucketRead) await this.compose(['kill', 'census', 'storage'], { cleanup: true }).catch(() => {});
        await this.compose(['down', '--volumes', '--remove-orphans', '--timeout', '5'], { cleanup: true });
      }
    } finally {
      try {
        if (this.built) await removeFixtureImage(this.command.bind(this), this.image, this.project);
      } finally {
        await rm(this.directory, { recursive: true, force: true });
      }
    }
  }
}
