import assert from 'node:assert/strict';
import { randomBytes, createHash } from 'node:crypto';
import { appendFile, mkdir, mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { spawn } from 'node:child_process';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';
import { Cluster, eventually, request, json } from './cluster.mjs';

const [inputFile, outputArg] = process.argv.slice(2);
const output = resolve(outputArg);
await mkdir(output, { recursive: true });
const inputs = JSON.parse(await readFile(inputFile, 'utf8'));
const endpoint = inputs.candidate;
const root = fileURLToPath(new URL('../../', import.meta.url));
const fixture = await readFile(new URL('./forwarded-identity-worker.mjs', import.meta.url), 'utf8');
const client = fileURLToPath(new URL('./forwarded-identity-client.mjs', import.meta.url));
const config = { ingressPlacement: true, processPool: { count: 1 }, quarantineProcesses: 0,
  durableObjects: { processes: 0 }, sandbox: { mode: 'off' }, initialPlacementHops: 1,
  placement: { homeProbability: 1 } };
const cluster = new Cluster(await mkdtemp(join(tmpdir(), 'coworkerd-forwarded-identity-')), endpoint.kernel,
  AbortSignal.timeout(240000), { binariesDirectory: endpoint.bin, productRoot: root,
    configureNode: () => config, nodeComposeResources: {
      cpuset: '0-5', cpus: 6, mem_limit: 4 * 1024 ** 3, memswap_limit: 4 * 1024 ** 3,
    }, nodeEnvironment: () => ({ COWORKERD_NATIVE_SHARED_TRACE_FOR_TEST: '1' }) });
const record = row => appendFile(join(output, 'observations.jsonl'), JSON.stringify(row) + '\n');
const run = randomBytes(8).toString('hex');
const results = [];
async function endpoints() {
  return Object.fromEntries(await Promise.all(cluster.nodes.map(async node => {
    const s = await cluster.state(node);
    const rows = s.processes.entries.filter(p => p.processClass === 'ordinary');
    assert.equal(rows.length, 1);
    const p = rows[0];
    assert.equal(p.state, 'ready');
    assert.equal(p.binarySha256, endpoint.binarySha256['coworkerd-threaded']);
    return [node, { identity: { daemon: s.server.pid, pid: p.pid, processId: p.processId,
      generation: p.generation, hash: p.binarySha256 }, dispatchedCount: p.dispatchedCount,
      inFlight: s.placement.inFlight, executions: s.executions.filter(e => e.target === 'plain-http-bench/probe-1@v1'),
      nativeDescriptors: s.processes.invocationDescriptors.native }];
  })));
}
const deltas = (a, b) => Object.fromEntries(cluster.nodes.map(n => [n, b[n].dispatchedCount - a[n].dispatchedCount]));
function classify(data, dispatch) {
  assert.ok(data.audit, 'Worker audit is present');
  assert.equal(data.audit.active, data.window);
  assert.equal(data.audit.instance, data.instance);
  const sent = new Map(data.requests.map(r => [r.id, r]));
  assert.equal(sent.size, data.requests.length);
  const records = data.audit.records;
  assert.equal(records.reduce((sum, r) => sum + r.count, 0), data.audit.total);
  const workerIds = new Set(records.map(r => r.id));
  const duplicates = records.filter(r => r.count > 1);
  const withoutClient = records.filter(r => !sent.has(r.id));
  const withoutHandler = data.requests.filter(r => !workerIds.has(r.id));
  const withoutReply = records.filter(r => sent.has(r.id) && !sent.get(r.id).complete);
  const invocationMismatches = records.filter(r => r.count === 1 && sent.get(r.id)?.complete &&
    r.invocations[0] !== sent.get(r.id).headers['x-diagnostic-invocation']);
  return { sent: sent.size, completeReplies: data.requests.filter(r => r.complete).length,
    validatedReplies: data.requests.filter(r => r.valid).length, handlerEntries: data.audit.total,
    uniqueHandlerIds: workerIds.size, duplicateIds: duplicates, handlerWithoutClient: withoutClient,
    clientWithoutHandler: withoutHandler.map(r => r.id), handlerWithoutCompleteReply: withoutReply,
    invocationMismatches, overflow: data.audit.overflow, dispatchDelta: dispatch,
    countedOpensBeyondHandlers: dispatch['node-1'] - data.audit.total,
    timedReplies: data.requests.filter(r => r.phase === 'timed' && r.valid).length,
    warmReplies: data.requests.filter(r => r.phase === 'warm' && r.valid).length };
}
try {
  await record({ type: 'protocol', run, endpoint, inputs, config, project: cluster.project,
    workerSha256: createHash('sha256').update(fixture).digest('hex'),
    clientSha256: createHash('sha256').update(await readFile(client)).digest('hex'),
    windows: 8, clients: 32, warmMs: 2000, timedMs: 6000, nativeTrace: true });
  await cluster.start();
  for (const node of ['node-1', 'node-2']) {
    const limits = await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.max',
      '/sys/fs/cgroup/cpuset.cpus.effective', '/sys/fs/cgroup/memory.max']);
    assert.equal(limits, '600000 100000\n0-5\n4294967296');
    await record({ type: 'limits', node, limits });
  }
  const tenant = await cluster.tenant('plain-http-bench');
  await cluster.deploy(tenant, 'probe-1', fixture);
  const path = '/' + tenant.name + '/probe-1/worker-only';
  await eventually('all nodes rank node-1 as the home', async () => {
    for (const node of cluster.nodes) {
      const homes = json(await request(cluster.urls[node], '/__coworkerd/placement?workers=' + tenant.name + '/probe-1',
        { token: cluster.management }), 200, 'home');
      assert.equal(homes.length, 1);
      assert.equal(homes[0].home, 'node-1');
    }
  });
  for (const [i, node] of ['node-1', 'node-2'].entries()) {
    const before = await endpoints();
    const response = await fetch(cluster.urls[node] + path, { headers: {
      'x-diagnostic-id': run + '-probe-' + i, 'x-diagnostic-window': 'probe',
    }, signal: AbortSignal.timeout(10000) });
    assert.equal(response.status, 200); assert.equal(await response.text(), '[{"value":1}]');
    assert.equal(response.headers.get('x-diagnostic-node'), 'node-1');
    const observed = [];
    await eventually('the single route probe is published once on the owner', async () => {
      const after = await endpoints(); observed.push(after);
      assert.deepEqual(deltas(before, after), { 'node-1': 1, 'node-2': 0, 'node-3': 0 });
    }, { timeout: 2500, interval: 25 });
    await record({ type: 'probe', node, before, observed });
  }
  const container = await cluster.compose(['ps', '-q', 'node-1']);
  for (let i = 1; i <= 8; i++) {
    const window = run + '-w' + i;
    const before = await endpoints();
    await record({ type: 'window-start', window, before, at: new Date().toISOString() });
    const summary = await cluster.command('docker', ['run', '--rm', '--pull=never', '--platform=linux/arm64',
      '--cpus=6', '--cpuset-cpus=0-5', '--memory=5g', '--network', cluster.project + '_frontend',
      '--pid', 'container:' + container, '--mount', 'type=bind,src=' + client + ',dst=/client.mjs,readonly',
      '--mount', 'type=bind,src=' + output + ',dst=/evidence', inputs.clientImage,
      'node', '/client.mjs', 'http://node-2:8930' + path, window, '/evidence/' + window + '.json'],
    { timeout: 45000 }).catch(error => ({ error: error.message }));
    const data = JSON.parse(await readFile(join(output, window + '.json'), 'utf8'));
    const snapshots = [];
    await eventually('all foreground roots have settled', async () => {
      const after = await endpoints(); snapshots.push(after);
      for (const node of cluster.nodes) assert.equal(after[node].inFlight.roots, 0);
    }, { timeout: 5000, interval: 25 });
    const after = snapshots.at(-1);
    for (const node of cluster.nodes) assert.deepEqual(after[node].identity, before[node].identity);
    const result = classify(data, deltas(before, after));
    result.window = window;
    result.ok = result.validatedReplies === result.sent && result.handlerEntries === result.sent &&
      !result.duplicateIds.length && !result.handlerWithoutClient.length &&
      !result.clientWithoutHandler.length && !result.handlerWithoutCompleteReply.length &&
      !result.invocationMismatches.length && !result.overflow &&
      result.dispatchDelta['node-2'] === 0 && result.dispatchDelta['node-3'] === 0;
    await record({ type: 'window-result', summary, ...result, before, snapshots, at: new Date().toISOString() });
    results.push(result);
    await writeFile(join(output, 'results.json'), JSON.stringify(results, null, 2) + '\n');
    console.log(JSON.stringify({ window, ...result, duplicateIds: result.duplicateIds.length }));
    // Ordinary observation/serialization between windows is retained. No injected failure,
    // forced retirement, retry, clock manipulation or load increase is performed.
  }
} catch (error) {
  await record({ type: 'harness-error', error: error.stack });
  throw error;
} finally {
  // Stream the actual logs to disk rather than truncate through exec's maxBuffer.
  await new Promise((done, reject) => {
    const child = spawn('docker', cluster.composeArgs(['logs', '--no-color']), { env: cluster.env });
    const chunks = [];
    child.stdout.on('data', x => chunks.push(x));
    child.stderr.on('data', x => chunks.push(x));
    child.on('error', reject);
    child.on('close', async code => {
      await writeFile(join(output, 'cluster.log'), Buffer.concat(chunks));
      await writeFile(join(output, 'cluster-log.exit'), String(code) + '\n');
      done();
    });
  });
  await cluster.close();
}
assert.equal(results.length, 8);
process.exitCode = results.every(r => r.ok && r.countedOpensBeyondHandlers === 0) ? 0 : 1;
