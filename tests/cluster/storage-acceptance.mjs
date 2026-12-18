import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { cp, mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { cases, durableGatedCases, waitForDurableMembership } from './cases.mjs';
import { assertReportedPosition } from './node-state-summary.mjs';
import { assertStatus, Cluster, deploymentPosition, eventually, json, request } from './cluster.mjs';
import { storageCorrectness, summarizeBenchmark } from './storage/benchmark.mjs';
import { FORMAT_CHECKS, contractFailures, formatFailures, judgeFormatChecks, readFormatChecks } from './storage/format-probe.mjs';
import { checkNativeProbe, classifyNativeProbe, readNativeProbeOutput, summarizeDirectProbe, summarizeProbeLogs }
  from './storage/native-probe.mjs';
import { nativeProbeEndpoint, productGateways, rustfsImage, seaweedImage, storeHosts, writeOverlay } from './storage/topology.mjs';

// BUILD holds the commit's binaries (coworkerd, coworkerd-apiserver, coworkerd-launcher) and the kernel it pins
// (workerd, coworkerd-threaded, allowlist/), as the cluster tests take them.
const [buildPath, backend, outputPath, mode] = process.argv.slice(2);
if (!buildPath || !['seaweedfs', 'rustfs'].includes(backend) || !outputPath || (mode && mode !== '--measure')) {
  throw new Error('usage: node tests/cluster/storage-acceptance.mjs BUILD rustfs|seaweedfs OUTPUT.json [--measure]');
}

const measure = mode === '--measure';
if (measure && !(process.platform === 'linux' && process.env.GITHUB_ACTIONS === 'true')) {
  throw new Error('Run the paired measurement workflow on a dedicated hosted Linux runner.');
}
const productRoot = fileURLToPath(new URL('../..', import.meta.url));
const build = resolve(buildPath);
const evidence = {
  backend, mode: measure ? 'hosted-measurement' : 'acceptance', source: null, image: null,
  storeImage: backend === 'rustfs' ? rustfsImage : seaweedImage,
  cases: {}, deployments: [], takeovers: [], s3: null, complete: false,
};
const failures = [];
const signal = new AbortController();
for (const name of ['SIGINT', 'SIGTERM']) process.once(name, () => signal.abort());

async function fixture(test, { holdPeerAcks = false, probeMode = 'relay', probeKey = 'relayStorageCheck' } = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-storage-'));
  let cluster;
  try {
    const composeOverlay = await writeOverlay(directory, backend, measure, probeMode);
    cluster = new Cluster(directory, build, signal.signal, {
      productRoot, binariesDirectory: build, holdPeerAcks, composeOverlay, useComposeNodeConfig: true,
    });
    try {
      await cluster.start();
    } catch {
      await collectProbe(cluster, probeMode, probeKey, true);
      for (const node of cluster.nodes) {
        const logs = await cluster.compose(['logs', '--no-color', node]).catch(() => '');
        const known = logs.match(/native process memory budget (leaves no active Worker|exceeds its node share)|insufficient host (task|thread)[^\n;]{0,60}|insufficient cgroup task capacity/g);
        if (known?.length) console.error(`${node}: ${[...new Set(known)].join(', ')}`);
      }
      throw new Error(`the ${probeMode} storage fixture did not start; see the redacted probe evidence`);
    }
    const probe = await collectProbe(cluster, probeMode, probeKey);
    await waitForDurableMembership(cluster);
    await test(cluster, probe);
  } finally {
    if (cluster) await cluster.close();
    else await rm(directory, { recursive: true, force: true });
  }
}

async function check(name, fn) {
  console.log(`RUN ${backend} ${name}`);
  try {
    await fn();
    evidence.cases[name] = 'pass';
  } catch (error) {
    evidence.cases[name] = 'fail';
    failures.push(name);
    console.error(`FAIL ${backend} ${name}: ${error.message}`);
    return;
  }
  console.log(`PASS ${backend} ${name}`);
}

async function cliProject(cluster, example, tenant, token) {
  const cwd = join(cluster.directory, `${tenant}-${example}`);
  const tokenFile = join(cluster.directory, `${tenant}-token`);
  await cp(join(productRoot, 'examples', example), cwd, { recursive: true });
  await writeFile(tokenFile, token + '\n', { mode: 0o600 });
  const cli = (args, options) => cluster.runCowctl(args, { cwd, ...options });
  await cli(['init', '--tenant', tenant, '--url', cluster.urls.apiserver, '--ingress', cluster.urls['node-1'],
    '--token-file', tokenFile]);
  return { cli, cwd };
}

async function cliTenant(cluster, tenant) {
  await cluster.runCowctl(['tenant', 'create', tenant], {
    token: cluster.admin, env: { COWCTL_CONTROL_PLANE: cluster.urls.apiserver },
  });
  return cluster.runCowctl(['credential', 'create', '--tenant', tenant], {
    token: cluster.admin, env: { COWCTL_CONTROL_PLANE: cluster.urls.apiserver },
  });
}

async function serve(cluster, path, expected) {
  await eventually(`all ingresses serve ${path}`, async () => {
    const responses = await Promise.all(cluster.nodes.map(node => request(cluster.urls[node], path)));
    for (const { status, text } of responses) {
      assert.equal(status, 200);
      assert.equal(text.trim(), expected);
    }
  }, { timeout: 35000 });
}

async function confirmed(cluster, tenant, output) {
  const change = deploymentPosition(output);
  await cluster.waitForChange('/v1/tenants/' + tenant, change);
  return change;
}

async function quickstart(cluster) {
  const initialControlRequests = (await cluster.api('/v1/status')).storage.client.requests;
  const token = await cliTenant(cluster, 'acme');
  const { cli, cwd } = await cliProject(cluster, 'hello-world', 'acme', token);
  const hello = '/acme/hello-world';
  await cli(['deploy']);
  await serve(cluster, hello, 'Hello from Coworkerd!');
  assert.match(await cli(['logs', '--json']), /GET.*hello-world/);
  const source = join(cwd, 'src', 'index.js');
  const original = await readFile(source, 'utf8');
  await writeFile(source, original.replace('Hello from Coworkerd!', 'Hello again!'));
  await cli(['deploy']);
  await serve(cluster, hello, 'Hello again!');
  assert.match(await cli(['versions']), /active v2/);
  await cli(['rollback', 'v1']);
  await serve(cluster, hello, 'Hello from Coworkerd!');
  const secret = join(cluster.directory, 'worker-secret');
  await writeFile(secret, randomBytes(8).toString('hex').slice(0, 15), { mode: 0o600 });
  await cli(['secret', 'put', 'API_KEY', '--from-file', secret]);
  const acme = await confirmed(cluster, 'acme', await cli(['deploy', '--secret', 'API_KEY']));
  await serve(cluster, hello + '/secret', 'API_KEY has 15 characters');
  await cli(['usage']);

  const betaToken = await cliTenant(cluster, 'beta');
  const beta = await cliProject(cluster, 'hello-world', 'beta', betaToken);
  let betaChange = await confirmed(cluster, 'beta', await beta.cli(['deploy']));
  await serve(cluster, '/beta/hello-world', 'Hello from Coworkerd!');
  await serve(cluster, hello, 'Hello again!');
  await serve(cluster, hello + '/secret', 'API_KEY has 15 characters');
  await assert.rejects(cli(['versions', '--tenant', 'beta']), /FORBIDDEN/i);
  const tenants = await cluster.api('/v1/tenants');
  assert.equal(tenants.cursor, '', 'the three fixture tenants fit on one page');
  assert.deepEqual(tenants.tenants.map(tenant => tenant.id).sort(), ['acme', 'beta', 'default']);
  await recordProductGateways(cluster, { acme, beta: betaChange }, initialControlRequests);
  if (measure) {
    await measureDeployments(cluster, beta, betaChange);
    betaChange = await confirmed(cluster, 'beta', await beta.cli(['rollback', 'v1']));
    await serve(cluster, '/beta/hello-world', 'Hello from Coworkerd!');
  }

  const counter = await cliProject(cluster, 'durable-counter', 'acme', token);
  await counter.cli(['d1', 'create', 'counterdb']);
  const counterChange = await confirmed(cluster, 'acme', await counter.cli(['deploy']));
  const path = '/acme/durable-counter';
  await eventually('packaged counter and D1 are ready', async () => {
    assert.deepEqual(json(await request(cluster.urls['node-1'], path + '/rpc'), 200, 'initial RPC/D1'),
      { count: 0, database: 42 });
  }, { timeout: 45000 });
  assert.deepEqual(json(await request(cluster.urls['node-1'], path, { method: 'POST', timeout: 20000 }), 200,
    'packaged counter increment'), { count: 1 });
  assert.match(await counter.cli(['do', 'list']), /Counter/);
  assert.match(await counter.cli(['do', 'inspect', 'Counter']), /Counter/);
  const owner = await eventually('the counter has an owner', () => currentOwner(cluster, token));
  const { from, to, beforeEpoch, afterEpoch } = await stopAndRecover(cluster, path, token, owner, 1, counterChange);
  evidence.gracefulRecovery = { from, to, beforeEpoch, afterEpoch, confirmedCount: 1 };
  if (measure) {
    for (let count = 2; count <= 6; count++) {
      assert.deepEqual(json(await request(cluster.urls['node-1'], path, { method: 'POST', timeout: 20000 }), 200,
        'one counter increment before takeover'), { count });
      const prior = await currentOwner(cluster, token);
      evidence.takeovers.push(await stopAndRecover(cluster, path, token, prior, count, counterChange));
    }
  }
  await cluster.compose(['restart', 'apiserver']);
  await cluster.refreshUrl('apiserver');
  // The new control plane has its own writer. Recheck the original positions.
  await cluster.waitForChange('/v1/tenants/acme', counterChange);
  await cluster.waitForChange('/v1/tenants/beta', betaChange);
  assert.equal((await cluster.api('/v1/status', { token })).caller.tenant, 'acme');
  assert.equal((await cluster.api('/v1/status', { token: betaToken })).caller.tenant, 'beta');
  await serve(cluster, hello + '/secret', 'API_KEY has 15 characters');
  await serve(cluster, '/beta/hello-world', 'Hello from Coworkerd!');
}

async function recordProductGateways(cluster, positions, initialControlRequests) {
  const status = await cluster.api('/v1/status');
  const clients = { apiserver: { endpoint: status.apiserver.storageEndpoint,
    positions, requestsDuringQuickstart: status.storage.client.requests - initialControlRequests } };
  assert.deepEqual(status.nodes.map(n => n.nodeId).sort(), cluster.nodes);
  for (const node of status.nodes) {
    assert.equal(node.reachable, true);
    const { storage } = await cluster.state(node.nodeId);
    const through = {};
    for (const { writer, sequence } of Object.values(positions)) {
      assertReportedPosition(node, writer, sequence);
      through[writer] = node.deployment.progress.through[writer];
    }
    clients[node.nodeId] = { endpoint: storage.endpoint, through, conditionalPutAtomic: storage.conditionalPutAtomic };
  }
  evidence.productGateways = clients;
  for (const [service, state] of Object.entries(clients)) {
    const host = backend === 'rustfs' ? productGateways[service] : 'storage';
    assert.equal(state.endpoint, `http://${host}:8333`, service);
    if (service !== 'apiserver') assert.equal(state.conditionalPutAtomic, true, service);
  }
  assert.ok(clients.apiserver.requestsDuringQuickstart > 0, 'the control plane used its storage client during quickstart');
}

async function measureDeployments(cluster, { cli, cwd }, previous) {
  for (let round = 1; round <= 5; round++) {
    const expected = `Storage acceptance deployment ${round}`;
    await writeFile(join(cwd, 'src/index.js'),
      `export default { fetch() { return new Response(${JSON.stringify(expected)}); } };\n`);
    const started = performance.now();
    const output = await cli(['deploy', '--no-wait', '--version', `paired-${round}`]);
    const cliMs = performance.now() - started;
    const packageFacts = output.match(/package: (\d+) files, (\d+) bytes; built in ([\d.]+) s, deployed in ([\d.]+) s/);
    const trial = output.match(/trial load: .*?, (\d+) ms/);
    assert.ok(packageFacts && trial, 'packaged CLI reported build, upload and trial-load timings');
    await serve(cluster, '/beta/hello-world', expected);
    const change = await confirmed(cluster, 'beta', output);
    if (previous.writer === change.writer) assert.ok(BigInt(change.sequence) > BigInt(previous.sequence));
    previous = change;
    evidence.deployments.push({ round, files: Number(packageFacts[1]), bytes: Number(packageFacts[2]),
      buildMsRounded: Number(packageFacts[3]) * 1000, deployMsRounded: Number(packageFacts[4]) * 1000,
      trialMsRounded: Number(trial[1]), cliMs, change, allIngressesAndConfirmationMs: performance.now() - started });
  }
}

async function currentOwner(cluster, token) {
  const path = '/v1/tenants/acme/workers/durable-counter/namespaces/Counter';
  const { owners } = await cluster.api(path, { token });
  assert.equal(owners.length, 1);
  const [owner] = owners;
  assert.ok(cluster.nodes.includes(owner.nodeId) && !owner.released);
  return owner;
}

async function stopAndRecover(cluster, path, token, owner, count, change) {
  const survivor = cluster.nodes.find(node => node !== owner.nodeId);
  const started = performance.now();
  await cluster.compose(['stop', '--timeout', '45', owner.nodeId], { timeout: 70000 });
  const stoppedMs = performance.now() - started;
  const container = await cluster.compose(['ps', '-a', '-q', owner.nodeId]);
  assert.equal(await cluster.command('docker', ['inspect', '--format', '{{.State.ExitCode}}', container]), '0');
  let firstRecoveredReadMs;
  const successor = await eventually('a different owner serves the confirmed counter and D1 value', async () => {
    const counter = await request(cluster.urls[survivor], path, { timeout: 10000 });
    if (counter.status === 200) {
      if (JSON.parse(counter.text).count !== count) return null;
      firstRecoveredReadMs ??= performance.now() - started;
    } else assertStatus(counter, 200, 'recovered counter');
    const rpc = json(await request(cluster.urls[survivor], path + '/rpc', { timeout: 10000 }), 200, 'recovered RPC/D1');
    if (rpc.count !== count || rpc.database !== 42) return null;
    const candidate = await currentOwner(cluster, token);
    assert.notEqual(candidate.nodeId, owner.nodeId);
    assert.ok(BigInt(candidate.epoch) > BigInt(owner.epoch));
    return candidate;
  }, { timeout: 100000, interval: 250 });
  assert.ok(successor, 'an HTTP 200 returned data different from the acknowledged counter or D1 value');
  const reOwnedMs = performance.now() - started;
  await cluster.compose(['up', '-d', '--no-deps', owner.nodeId]);
  await cluster.refreshUrl(owner.nodeId);
  await cluster.waitForChange('/v1/tenants/acme', change);
  await waitForDurableMembership(cluster);
  return { from: owner.nodeId, to: successor.nodeId, beforeEpoch: owner.epoch, afterEpoch: successor.epoch,
    stoppedMs, firstRecoveredReadMs, reOwnedMs };
}

async function readProbeRelay(cluster) {
  const relayLogs = await cluster.compose(['logs', '--no-color', 'storage-probe']);
  return relayLogs.split('\n').flatMap(line => {
    const marker = line.indexOf('native-probe {');
    return marker === -1 ? [] : [JSON.parse(line.slice(marker + 'native-probe '.length))];
  });
}

async function collectProbe(cluster, mode, key, startupFailed = false) {
  const endpoint = nativeProbeEndpoint(mode);
  const logs = await cluster.compose(['logs', '--no-color', 'init']).catch(() => null);
  const probe = { mode, endpoint, startupFailed, ...readNativeProbeOutput(logs ?? '') };
  evidence[key] = probe;
  const initId = await cluster.compose(['ps', '-a', '-q', 'init']).catch(() => '');
  if (initId) {
    const format = '{{range .Config.Env}}{{if eq (index (split . "=") 0) "COWORKERD_STORAGE_ENDPOINT"}}' +
      '{{index (split . "=") 1}}{{end}}{{end}}';
    const configured = await cluster.command('docker', ['inspect', '--format', format, initId]).catch(() => '');
    probe.endpointMatches = configured === endpoint;
  }
  if (mode === 'relay') {
    probe.relay = await readProbeRelay(cluster).catch(() => []);
    if (probe.concurrency) probe.diagnosis = classifyNativeProbe(probe.concurrency, probe.relay);
  } else {
    probe.diagnosis = summarizeDirectProbe(probe.concurrency);
  }
  if (startupFailed || !probe.endpointMatches || !probe.concurrency?.validCounts || probe.diagnosis?.unattributedErrors) {
    const services = backend === 'rustfs' ? ['storage-setup', ...storeHosts] : ['storage'];
    probe.fixtureLogDiagnostics = {
      init: logs === null ? null : summarizeProbeLogs(logs),
      ...Object.fromEntries(await Promise.all(services.map(async service => {
        const output = await cluster.compose(['logs', '--no-color', '--tail', '120', service]).catch(() => null);
        return [service, output === null ? null : summarizeProbeLogs(output)];
      }))),
    };
  }
  return probe;
}

async function storeFacts(cluster) {
  const hosts = backend === 'rustfs' ? storeHosts : ['storage'];
  const services = measure ? [...hosts, ...cluster.nodes, 'apiserver'] : hosts;
  return Object.fromEntries(await Promise.all(services.map(async service => {
    const id = await cluster.compose(['ps', '-q', service]);
    const output = await cluster.command('docker', ['inspect', '--format',
      '{{.Image}} {{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}', id]);
    const [image, nanoCpus, memoryBytes] = output.split(' ');
    return [service, { image, nanoCpus: Number(nanoCpus), memoryBytes: Number(memoryBytes) }];
  })));
}

async function s3(cluster) {
  const hosts = backend === 'rustfs' ? storeHosts : ['storage'];
  evidence.s3 = JSON.parse(await cluster.compose(['run', '--rm', '--no-deps', '-T', 'storage-client',
    backend, measure ? 'measure' : 'acceptance', ...hosts], { timeout: 540000 }));
  assert.deepEqual(storageCorrectness(evidence.s3).failures, [], 'direct storage checks failed');
}

// The checks of the 0.7 data format, by the node binary and its S3 client, with the deploy identity: all of them
// through the first endpoint, the literal-key check through every other endpoint the product is configured with.
const FORMAT_CHECK_SCRIPT = `
set -euo pipefail
credential() { local text; text=$(<"$1"); [[ $text =~ \\"$2\\":\\"([0-9a-f]+)\\" ]]; printf '%s' "\${BASH_REMATCH[1]}"; }
secrets=/var/lib/coworkerd-secrets
reader=$(ls "$secrets/nodes" | head -n 1)
status=0
AWS_ACCESS_KEY_ID=$(credential "$secrets/apiserver/deploy.json" accessKey) \\
AWS_SECRET_ACCESS_KEY=$(credential "$secrets/apiserver/deploy.json" secretKey) \\
COWORKERD_READ_ACCESS_KEY=$(credential "$secrets/nodes/$reader/server.json" accessKey) \\
COWORKERD_READ_SECRET_KEY=$(credential "$secrets/nodes/$reader/server.json" secretKey) \\
COWORKERD_READ_NODE_ID=$reader \\
  coworkerd check storage "$1" coworkerd 2>/dev/null || status=$?
printf '{"exit":%d}\\n' "$status"
`;

async function dataFormat(cluster) {
  const endpoints = (backend === 'rustfs' ? storeHosts : ['storage']).map(host => `http://${host}:8333`);
  evidence.dataFormat = {};
  const failed = [];
  for (const [index, endpoint] of endpoints.entries()) {
    const expected = index === 0 ? FORMAT_CHECKS : ['literalKeys'];
    const output = await cluster.compose(['run', '--rm', '--no-deps', '-T',
      '-e', `COWORKERD_CHECK_DATA_FORMAT=${index === 0 ? 'all' : 'literalKeys'}`,
      '--entrypoint', '/bin/bash', 'init', '-c', FORMAT_CHECK_SCRIPT, 'format-check', endpoint],
    { timeout: 2700000, maxBuffer: 16 * 1024 * 1024 });
    const read = readFormatChecks(output);
    const judged = judgeFormatChecks(read, expected);
    const exit = Number(output.match(/^\{"exit":(\d+)\}$/m)?.[1] ?? -1);
    const contract = contractFailures(read, exit, expected);
    evidence.dataFormat[endpoint] = { exit, contract, ...judged, facts: read.checks };
    for (const [name, { ok }] of Object.entries(judged.results)) console.log(`${ok ? 'HOLDS' : 'FAILS'} ${backend} ${endpoint} ${name}`);
    failed.push(...[...contract, ...formatFailures(backend, judged)].map(failure => `${endpoint} ${failure}`));
  }
  assert.deepEqual(failed, [], 'storage checks of the data format');
}

function s3SamplingValidity() {
  evidence.benchmark = summarizeBenchmark(evidence.s3);
  assert.deepEqual(evidence.benchmark.sampling.failures, [], 'the paired sampling schedule or record was invalid');
}

try {
  // The commit under test, built by the caller: no release image, the checkout's command-line tool.
  delete process.env.COWORKERD_CLUSTER_RELEASE_IMAGE;
  delete process.env.COWORKERD_CLUSTER_COWCTL;
  evidence.source = execFileSync('git', ['-C', productRoot, 'rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
  assert.match(evidence.source, /^[0-9a-f]{40}$/);
  await fixture(async (cluster, probe) => {
    evidence.image = await cluster.command('docker', ['image', 'inspect', '--format', '{{.Id}}', cluster.image]);
    evidence.containers = await storeFacts(cluster);
    await check('storage-contract', () => checkNativeProbe(probe));
    if (!measure) await check('data-format-storage', () => dataFormat(cluster));
    await check('quickstart-and-graceful-takeover', () => quickstart(cluster));
    await check('s3-consistency-and-identities', () => s3(cluster));
    if (measure && evidence.s3) await check('s3-sampling-validity', s3SamplingValidity);
    await check('sql-atomicity', () => cases['sql-atomicity'](cluster));
    if (!measure) await check('durable-takeover', () => cases['durable-takeover'](cluster));
  }, measure ? {} : { probeMode: 'direct', probeKey: 'directStorageCheck' });
  if (!measure) await fixture((cluster, probe) => check('durable-peer-ack', async () => {
    checkNativeProbe(probe);
    await durableGatedCases['durable-peer-ack'].test(cluster);
  }), { holdPeerAcks: true, probeKey: 'peerAckStorageCheck' });
  assert.deepEqual(failures, [], 'all acceptance cases must pass');
  evidence.complete = true;
} finally {
  await mkdir(resolve(outputPath, '..'), { recursive: true });
  await writeFile(outputPath, JSON.stringify(evidence, null, 2) + '\n');
}
