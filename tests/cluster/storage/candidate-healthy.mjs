import assert from 'node:assert/strict';
import { mkdir, mkdtemp, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { Cluster, eventually, request } from '../cluster.mjs';
import { readNativeProbeOutput } from './native-probe.mjs';
import { productGateways, rustfsImage, seaweedImage, storeHosts, writeOverlay } from './topology.mjs';

const [input, output] = process.argv.slice(2).map(value => resolve(value));
assert.ok(!process.env.COWORKERD_CLUSTER_RELEASE_IMAGE, 'this fixture must use the supplied CI binaries');
const signal = new AbortController();
for (const name of ['SIGINT', 'SIGTERM']) process.once(name, () => signal.abort());
const fields = ['requests', 'retries', 'retries503', 'createsReadBack', 'createsConfirmed', 'createsFoundOther',
  'createsUnknown', 'connectTimeouts', 'readTimeouts'];
const counters = status => Object.fromEntries(fields.map(field => {
  assert.ok(Number.isSafeInteger(status.storage.client[field]), field);
  return [field, status.storage.client[field]];
}));

async function makeCluster(backend, mode) {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-190-candidate-'));
  const composeOverlay = await writeOverlay(directory, backend, false, mode);
  return new Cluster(directory, input, signal.signal, { composeOverlay, useComposeNodeConfig: true,
    binariesDirectory: input });
}

async function packagedProbe(cluster, endpoint) {
  const log = await cluster.compose(['logs', '--no-color', 'init']).catch(() => '');
  const rows = log.split('\n');
  const contract = rows.findLast(line => line.includes('{"contract":'));
  const activity = rows.findLast(line => line.includes('[init] {"event":"storage"'));
  // A failing packaged init prints the last native JSON without an [init] prefix.
  const sanitized = { endpoint, ...readNativeProbeOutput([activity ?? '',
    contract ? '[init] ' + contract.slice(contract.indexOf('{"contract":')) : ''].join('\n')) };
  const container = await cluster.compose(['ps', '-a', '-q', 'init']).catch(() => '');
  if (container) {
    const format = '{{.State.Status}} {{.State.ExitCode}}';
    const status = await cluster.command('docker', ['inspect', '--format', format, container]).catch(() => '');
    const match = status.match(/^(created|running|exited|dead) ([0-9]+)$/);
    if (match) sanitized.container = { state: match[1], exitCode: Number(match[2]) };
    const endpointFormat = '{{range .Config.Env}}{{if eq (index (split . "=") 0) "COWORKERD_STORAGE_ENDPOINT"}}' +
      '{{index (split . "=") 1}}{{end}}{{end}}';
    const configured = await cluster.command('docker', ['inspect', '--format', endpointFormat, container]).catch(() => '');
    sanitized.endpointMatches = endpoint === configured;
  }
  return sanitized;
}

function requireProbe(probe) {
  assert.equal(probe.endpointMatches, true);
  assert.equal(probe.container?.state, 'exited');
  assert.equal(probe.container?.exitCode, 0);
  assert.equal(probe.concurrency?.validCounts, true);
  assert.equal(probe.concurrency.writers, 8);
  assert.equal(probe.concurrency.rounds, 20);
  assert.equal(probe.concurrency.roundsWithExactlyOneCreated, 20);
  assert.ok(Array.isArray(probe.concurrency.errors));
  for (const field of ['confirmedAfter503', 'retriedCreates', 'retryAttempts']) {
    assert.ok(Number.isSafeInteger(probe.concurrency[field]) && probe.concurrency[field] >= 0, field);
  }
  assert.equal(probe.concurrency.statuses.error ?? 0, 0);
  assert.equal(probe.concurrency.errors.length, 0);
  assert.equal(probe.ok, true);
  assert.equal(probe.policy, true);
}

async function deployAndServe(cluster, backend, result) {
  const statusBefore = await cluster.api('/v1/status');
  result.controlPlaneBefore = counters(statusBefore);
  const tenant = await cluster.tenant('storage-candidate');
  const ingresses = cluster.nodes;
  result.deployments = [];
  for (const version of ['v1', 'v2']) {
    const body = 'healthy compatibility ' + version;
    const source = `export default { fetch() { return new Response(${JSON.stringify(body)}); } };`;
    await cluster.deploy(tenant, 'welcome', source, { version });
    const latest = await cluster.api('/v1/status');
    const revision = latest.storage.tenantsRevision;
    const endpoints = await eventually('new Worker version and tenant index across three nodes', async () => {
      const states = await Promise.all(ingresses.map(node => cluster.state(node)));
      const replies = await Promise.all(ingresses.map(node =>
        request(cluster.urls[node], '/storage-candidate/welcome')));
      for (const [i, node] of ingresses.entries()) {
        const host = backend === 'rustfs' ? productGateways[node] : 'storage';
        assert.equal(states[i].storage.endpoint, `http://${host}:8333`);
        assert.equal(states[i].storage.appliedTenantsRevision, revision);
        assert.equal(replies[i].status, 200);
        assert.equal(replies[i].text, body);
      }
      return ingresses.map((node, i) => ({ node, endpoint: states[i].storage.endpoint, status: replies[i].status }));
    }, { timeout: 35000 });
    assert.equal(latest.apiserver.storageEndpoint, `http://${backend === 'rustfs' ? productGateways.apiserver : 'storage'}:8333`);
    result.deployments.push({ version, revision, apiserverEndpoint: latest.apiserver.storageEndpoint, ingresses: endpoints });
  }
}

async function direct(backend, cluster, result) {
  const endpoint = 'http://storage:8333';
  let phase = 'start packaged cluster';
  try {
    await cluster.start();
    result.probe = await packagedProbe(cluster, endpoint);
    phase = 'direct packaged probe terminal check';
    requireProbe(result.probe);
    const hosts = backend === 'rustfs' ? storeHosts : ['storage'];
    result.storeImages = Object.fromEntries(await Promise.all(hosts.map(async host => {
      const id = await cluster.compose(['ps', '-q', host]);
      const image = await cluster.command('docker', ['inspect', '--format', '{{.Image}}', id]);
      return [host, image];
    })));
    result.productImage = await cluster.command('docker', ['image', 'inspect', '--format', '{{.Id}}', cluster.image]);
    phase = 'tenant and two sequential deployments';
    await deployAndServe(cluster, backend, result);
    result.status = 'pass';
  } catch {
    result.status = 'fail';
    result.failedStage = phase;
    result.probe ??= await packagedProbe(cluster, endpoint);
  } finally {
    if (cluster.urls.apiserver && cluster.admin) {
      result.controlPlaneAfter = await cluster.api('/v1/status').then(counters).catch(() => null);
    }
  }
}

function observed503s(probe, records) {
  const groups = new Map();
  for (const record of records.filter(record => record.method === 'PUT' && Number.isInteger(record.writer))) {
    if (!groups.has(record.probe)) groups.set(record.probe, []);
    groups.get(record.probe).push(record);
  }
  const last = [...groups.keys()].sort((a, b) => Number(a.split('-')[0]) - Number(b.split('-')[0])).at(-1);
  const writer = ({ round, writer }) => `${round}/${writer}`;
  const replies = (groups.get(last) ?? []).filter(row => row.status === 503 && !row.cause);
  const errors = probe.concurrency?.errors ?? [];
  const canMatchTerminal = probe.concurrency?.validCounts &&
    errors.length === (probe.concurrency.statuses.error ?? 0) &&
    new Set((groups.get(last) ?? []).map(writer)).size === probe.concurrency.writers * probe.concurrency.rounds;
  const terminalByWriter = new Map(errors.map(error => [writer(error), error]));
  const putAttempts = new Map();
  for (const row of groups.get(last) ?? []) {
    const id = writer(row);
    putAttempts.set(id, (putAttempts.get(id) ?? 0) + 1);
  }
  const complete503s = records.filter(row => row.status === 503 && !row.cause);
  return {
    completePut503RepliesAcrossTracedAttempts: complete503s.filter(row => row.method === 'PUT').length,
    complete503RepliesAcrossTracedAttempts: complete503s.length,
    tracedProbeAttempts: groups.size, finalProbe: last ?? null, finalTerminalOutcomesMatched: Boolean(canMatchTerminal),
    finalRelayRepeatPutRows: last ? groups.get(last).length - putAttempts.size : null,
    finalComplete503RepliesByMethod: Object.fromEntries(['PUT', 'GET', 'DELETE'].map(method => [method, last ?
      complete503s.filter(row => row.probe === last && row.method === method).length : null])),
    finalObserved503Writers: [...new Set(replies.map(writer))].map(id => {
      const error = terminalByWriter.get(id);
      const outcome = !canMatchTerminal ? 'unknown' : !error ? 'recovered' :
        error.status === 503 ? 'terminal-503' : 'other-terminal-error';
      return { writer: id, outcome, observedPutAttempts: putAttempts.get(id),
        recoveredWithoutAnotherPut: outcome === 'recovered' && putAttempts.get(id) === 1,
        ...(error && { error }) };
    }),
  };
}

async function relayOnly(backend, image) {
  const result = { path: 'relay-assisted native probe only', status: 'fail' };
  const endpoint = 'http://storage-probe:8333';
  const cluster = await makeCluster(backend, 'relay');
  try {
    await writeFile(cluster.override, '{"services":{}}\n');
    await cluster.command('docker', ['tag', image, cluster.image]);
    cluster.built = true;
    cluster.started = true;
    // Start only the packaged init and its normal dependency services.
    await cluster.compose(['up', '-d', 'init'], { timeout: 150000 });
    await cluster.compose(['wait', 'init'], { timeout: 150000 }).catch(() => '');
    result.probe = await packagedProbe(cluster, endpoint);
    const logs = await cluster.compose(['logs', '--no-color', 'storage-probe']);
    const marker = 'native-probe {';
    result.redactedRelay = logs.split('\n').flatMap(line => {
      const offset = line.indexOf(marker);
      return offset < 0 ? [] : [JSON.parse(line.slice(offset + 'native-probe '.length))];
    });
    result.observed503s = observed503s(result.probe, result.redactedRelay);
    requireProbe(result.probe);
    assert.equal(result.observed503s.finalTerminalOutcomesMatched, true);
    result.status = 'pass';
  } catch {
    result.probe ??= await packagedProbe(cluster, endpoint);
  } finally {
    await cluster.close().catch(() => { result.status = 'fail'; result.cleanupFailed = true; });
  }
  return result;
}

await mkdir(output, { recursive: true });
const evidence = {};
for (const backend of ['rustfs', 'seaweedfs']) {
  const directResult = { path: 'direct packaged product', status: 'fail' };
  const result = evidence[backend] = { storeImage: backend === 'rustfs' ? rustfsImage : seaweedImage, direct: directResult };
  let cluster;
  try {
    cluster = await makeCluster(backend, 'direct');
    await direct(backend, cluster, directResult);
    if (cluster.built) {
      // Release normal application containers before starting the separate probe fixture.
      const keeper = cluster.image + '-relay-input';
      await cluster.command('docker', ['tag', cluster.image, keeper]);
      try {
        await cluster.close();
        cluster.built = cluster.started = false;
        result.relay = await relayOnly(backend, keeper);
      } finally {
        await cluster.command('docker', ['image', 'rm', keeper], { cwd: output, cleanup: true });
      }
    }
  } catch {
    result.fixtureFailure = true;
    directResult.failedStage ??= cluster ? 'fixture setup or cleanup' : 'prepare fixture';
  } finally {
    if (cluster && (cluster.built || cluster.started)) {
      await cluster.close().catch(() => { result.cleanupFailed = true; });
    }
    await writeFile(join(output, backend + '.json'), JSON.stringify(result, null, 2) + '\n');
  }
}
for (const [backend, result] of Object.entries(evidence)) {
  console.log(`${backend}: direct ${result.direct.status}, relay ${result.relay?.status ?? 'unavailable'}`);
  if (result.direct.status !== 'pass' || result.relay?.status !== 'pass' || result.fixtureFailure || result.cleanupFailed)
    process.exitCode = 1;
}
