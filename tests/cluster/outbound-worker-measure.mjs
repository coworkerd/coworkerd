import assert from 'node:assert/strict';
import {mkdir, writeFile} from 'node:fs/promises';
import {fileURLToPath} from 'node:url';
import {join} from 'node:path';
import {request} from './cluster.mjs';

const body = 'x'.repeat(256);
export const outboundMeasureOptions = {
  singleNode: true,
  budgetLifetime: {
    tenant: 'outbound-measure-source', leaseMs: 30_000, originTimeoutMs: 5000,
    originSource: `let count = 0; require('node:http').createServer((request, response) => {
      response.setHeader('Connection', 'close');
      if (request.url === '/stats') { response.end(String(count)); return; }
      ++count; response.end('x'.repeat(256));
    }).listen(8080, '0.0.0.0');`,
  },
  configureNode: () => ({processPool: {count: 1},
    egress: {defaultPolicy: 'deny', concurrency: 64, requestsPerSecond: 0}}),
};

// A reading, not a performance threshold. Keep the protocol fixed before execution.
export async function outboundWorkerMeasure(cluster) {
  const node = cluster.nodes[0];
  const output = join(fileURLToPath(new URL('../../build/measurements/', import.meta.url)), cluster.project);
  await mkdir(output, {recursive: true});
  const resultFile = join(output, 'outbound-worker-measure.json');
  console.log('Measurement results: ' + resultFile);
  const platform = await cluster.tenant('outbound-measure-policy');
  const customer = await cluster.tenant('outbound-measure-source');
  const patch = async (tenant, value) => {
    const {revision, change} = await cluster.api(tenant.path, {method: 'PATCH', body: value});
    // Consecutive measurement windows can intentionally select the same policy.
    if (change !== null) await cluster.waitForChange(tenant.path, change);
    return revision;
  };
  await patch(platform, {egress: {privateNetwork: true}});
  await patch(customer, {egress: {privateNetwork: true}});
  await cluster.deploy(platform, 'policy', 'export default {fetch(request) {return fetch(request);}};');
  await cluster.deploy(customer, 'caller', `export default {fetch() {
    return fetch('http://budget-origin:8080/data');
  }};`);
  const url = `/${customer.name}/caller`;
  const cpu = async () => {
    const raw = await cluster.compose(['exec', '-T', node, 'cat', '/sys/fs/cgroup/cpu.stat']);
    return Object.fromEntries(raw.trim().split('\n').map(line => {
      const [key, value] = line.split(/\s+/); return [key, Number(value)];
    }));
  };
  const received = async () => Number((await cluster.compose(['exec', '-T', 'budget-origin', 'node', '-e',
    "fetch('http://127.0.0.1:8080/stats').then(r => r.text()).then(console.log)"])).trim());
  const nodeTcp = async () => {
    const raw = await cluster.compose(['exec', '-T', node, 'cat', '/proc/net/tcp'],
      {maxBuffer: 16 * 1024 * 1024});
    const rows = raw.split('\n').slice(1).map(line => line.trim().split(/\s+/))
      .filter(fields => fields.length > 3 && Number.parseInt(fields[2].split(':')[1], 16) === 8080);
    return {originSockets: rows.length, timeWait: rows.filter(fields => fields[3] === '06').length};
  };
  const identity = async () => {
    const state = await cluster.state(node);
    assert.match(state.server.binarySha256, /^[0-9a-f]{64}$/);
    for (const child of state.processes.entries) {
      if (child.pid) assert.match(child.binarySha256, /^[0-9a-f]{64}$/);
    }
    return {daemon: state.server.binarySha256, children: state.processes.entries.map(child => ({
      processId: child.processId, pid: child.pid, generation: child.generation,
      sha256: child.binarySha256, processClass: child.processClass,
      residentWorkers: child.lifecycle?.residentWorkers,
    }))};
  };
  const sample = async (width, durationMs) => {
    const started = performance.now();
    const until = started + durationMs;
    const latenciesMs = [];
    const failures = [];
    const statuses = {};
    await Promise.all(Array.from({length: width}, async () => {
      while (performance.now() < until && failures.length === 0) {
        const begin = performance.now();
        let response;
        try {
          response = await request(cluster.urls[node], url, {timeout: 10_000});
          statuses[response.status] = (statuses[response.status] ?? 0) + 1;
          assert.equal(response.status, 200);
          assert.equal(response.text, body);
          latenciesMs.push(performance.now() - begin);
        } catch (error) { failures.push({message: error.message, response}); }
      }
    }));
    return {elapsedMs: performance.now() - started, latenciesMs, failures, statuses};
  };
  const report = {protocol: {widths: [1, 8], order: ['direct', 'policy', 'policy', 'direct'],
    serialPrimingRequests: 1, warmMs: 1500, timedMs: 5000, responseBytes: body.length,
    cpuScope: 'node cgroup including child runtimes; fixture origin, client and control plane excluded',
    cpuBoundary: 'cgroup snapshots surround the timed client calls, including snapshot execution overhead',
    counting: 'requests started before deadline, all responses drained; elapsed includes final responses',
    originConnection: 'source server sends Connection: close and actively closes each response',
    retries: 0, threshold: null}, windows: []};
  const save = async () => writeFile(resultFile,
    JSON.stringify(report, null, 2) + '\n');
  const percentile = (values, fraction) => values.toSorted((a, b) => a - b)[Math.ceil(values.length * fraction) - 1];
  try {
    for (const width of report.protocol.widths) {
      for (const mode of report.protocol.order) {
        const revision = await patch(customer, {outbound: mode === 'direct' ? null : {worker: `${platform.name}/policy`}});
        const row = {width, mode, revision, before: await identity(), tcpBefore: await nodeTcp()};
        report.windows.push(row);
        await save();
        // A policy revision fences the previous shared execution route.
        // Establish the new route with one checked request before driving
        // the concurrent warm-up and measuring the steady traffic.
        const primeOrigin = await received();
        row.prime = {response: await request(cluster.urls[node], url, {timeout: 10_000})};
        const warmOrigin = await received();
        row.prime.originDelta = warmOrigin - primeOrigin;
        await save();
        assert.equal(row.prime.response.status, 200);
        assert.equal(row.prime.response.text, body);
        assert.equal(row.prime.originDelta, 1);
        row.warm = await sample(width, report.protocol.warmMs);
        row.warm.originDelta = await received() - warmOrigin;
        await save();
        assert.deepEqual(row.warm.failures, []);
        assert.equal(row.warm.originDelta, row.warm.latenciesMs.length);
        const origin = await received();
        row.cpuBefore = await cpu();
        const clientCpu = process.cpuUsage();
        row.timed = await sample(width, report.protocol.timedMs);
        row.clientCpu = process.cpuUsage(clientCpu);
        row.cpuAfter = await cpu();
        row.timed.originDelta = await received() - origin;
        row.after = await identity();
        row.tcpAfter = await nodeTcp();
        assert.equal(row.after.daemon, row.before.daemon);
        const values = row.timed.latenciesMs;
        row.summary = {requests: values.length, elapsedMs: row.timed.elapsedMs,
          rps: values.length * 1000 / row.timed.elapsedMs,
          latencyMs: {p50: percentile(values, 0.5), p90: percentile(values, 0.9), p99: percentile(values, 0.99)},
          nodeCpuUsec: row.cpuAfter.usage_usec - row.cpuBefore.usage_usec,
          nodeCpuUsecPerRequest: (row.cpuAfter.usage_usec - row.cpuBefore.usage_usec) / values.length};
        await save();
        console.log('outbound-worker-measure:' + JSON.stringify({width, mode, revision,
          ...row.summary, failures: row.timed.failures, statuses: row.timed.statuses,
          originDelta: row.timed.originDelta}));
        assert.deepEqual(row.timed.failures, []);
        assert.equal(row.timed.originDelta, values.length);
        assert.ok(values.length > 0 && row.summary.nodeCpuUsec > 0);
      }
    }
  } catch (error) {
    report.failure = {message: error.message, stack: error.stack};
    // Capture the node's own network namespace before cluster cleanup removes it.
    // The extra connection probe happens only after the measurement has failed.
    report.failureNetwork = {};
    for (const path of ['/proc/sys/net/ipv4/ip_local_port_range',
        '/proc/sys/net/ipv4/ip_local_reserved_ports', '/proc/net/tcp', '/proc/net/tcp6', '/proc/net/sockstat']) {
      try {report.failureNetwork[path] = await cluster.compose(['exec', '-T', node, 'cat', path],
        {maxBuffer: 16 * 1024 * 1024});}
      catch (error) {report.failureNetwork[path] = {error: error.message};}
    }
    try {
      report.failureNetwork.connectProbe = await cluster.compose(['exec', '-T', node, 'bash', '-c',
        'exec 3<>/dev/tcp/budget-origin/8080'], {timeout: 5000});
    } catch (error) {report.failureNetwork.connectProbe = {error: error.message};}
    try { report.failureState = await cluster.state(node); }
    catch (stateError) { report.failureStateError = stateError.message; }
    throw error;
  } finally { await save(); }
}
