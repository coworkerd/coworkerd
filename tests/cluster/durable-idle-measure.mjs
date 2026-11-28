import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { channel } from 'node:diagnostics_channel';
import { once } from 'node:events';
import { closeSync, openSync } from 'node:fs';
import { appendFile, mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, parse, resolve } from 'node:path';
import { setInterval as interval, setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { Cluster, eventually, json, request } from './cluster.mjs';

const [kernelArg, reportArg, mode, ...extra] = process.argv.slice(2);
assert.ok(kernelArg && reportArg && [undefined, '--sequential', '--residency'].includes(mode) && !extra.length,
  'Usage: node tests/cluster/durable-idle-measure.mjs <verified-kernel-directory> <new-report.jsonl> [--sequential|--residency]');
const residentTarget = 4096;
const residencyConcurrency = 48;
const maxOpenRounds = 3;
assert.equal(process.platform, 'linux');
const root = fileURLToPath(new URL('../../', import.meta.url));
const kernel = resolve(kernelArg);
const report = resolve(reportArg);
const cohortSize = 5000;
const batchSize = 250;
const residencyPollMs = 50;
const traceResidency = process.env.COWORKERD_RESIDENCY_TRACE === '1';
const closeConnections = process.env.COWORKERD_RESIDENCY_CLOSE === '1';
const wire = [];
const tracked = new WeakMap();
const captureAt = () => Date.now();
if (traceResidency) {
  channel('undici:request:create').subscribe(({ request }) => {
    const headers = Array.isArray(request.headers)
      ? request.headers.join('\r\n') : request.headers;
    const id = headers.match(/(?:^|\r\n)x-residency-(object|state)(?:: |\r\n)(\d+)/i);
    if (id) {
      const row = { kind: id[1], id: id[2], createdAt: captureAt(), sends: [] };
      wire.push(row);
      tracked.set(request, row);
    }
  });
  channel('undici:client:sendHeaders').subscribe(({ request, socket }) => {
    tracked.get(request)?.sends.push({ at: captureAt(), localPort: socket.localPort });
  });
  channel('undici:request:headers').subscribe(({ request }) => {
    const row = tracked.get(request);
    if (row) row.headersAt = captureAt();
  });
  channel('undici:request:trailers').subscribe(({ request }) => {
    const row = tracked.get(request);
    if (row) row.bodyAt = captureAt();
  });
  channel('undici:request:error').subscribe(({ request, error }) => {
    const row = tracked.get(request);
    if (row) { row.errorAt = captureAt(); row.error = error.code ?? error.name; }
  });
}
const offerPeriodMs = Number(process.env.COWORKERD_ACCEPTANCE_IDLE_PERIOD_MS ?? 0);
assert.ok(Number.isFinite(offerPeriodMs) && offerPeriodMs >= 0);
const controller = new AbortController();
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, () => controller.abort(new Error(`Interrupted by ${signal}`)));
}
const worker = `
  import { DurableObject } from 'cloudflare:workers';
  let moduleId;
  export class Record extends DurableObject {
    actorId = crypto.randomUUID();
    async fetch(request) {
      moduleId ??= crypto.randomUUID();
      if (request.method === 'POST') await this.ctx.storage.put('saved', await request.json());
      return Response.json({ actorId: this.actorId, moduleId, value: await this.ctx.storage.get('saved') });
    }
  }
  export default { fetch(request, env) {
    const id = new URL(request.url).pathname.split('/').at(-1);
    return env.RECORDS.get(env.RECORDS.idFromString(id)).fetch(request);
  } };
`;

function summary(rows) {
  const times = rows.filter(row => !row.error).map(row => row.ms).toSorted((a, b) => a - b);
  return { successes: times.length, errors: rows.length - times.length,
    p50Ms: times[Math.ceil(0.50 * times.length) - 1] ?? null,
    p99Ms: times[Math.ceil(0.99 * times.length) - 1] ?? null };
}

async function offerRolling(count, offer, moreNeeded = () => true) {
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(count, residencyConcurrency) }, async () => {
    while (next < count && moreNeeded()) {
      controller.signal.throwIfAborted();
      await offer(next++);
    }
  }));
}

async function measureResidency(cluster, node, record, call, onSameChild, child) {
  const initial = await onSameChild();
  assert.ok(Number.isSafeInteger(initial.objectSqliteConnections),
    'the kernel must publish the ordinary SQLite connection count');
  assert.ok(Number.isSafeInteger(initial.treeResets) && Array.isArray(initial.copies),
    'the kernel must publish tree resets and per-copy heap');
  const copyInstances = new Map();
  const samples = [];
  let peak;
  const started = performance.now();
  const sample = async () => {
    const admission = await onSameChild();
    for (const copy of admission.copies) {
      if (!copyInstances.has(copy.home)) copyInstances.set(copy.home, new Set());
      copyInstances.get(copy.home).add(copy.instance);
    }
    const row = { elapsedMs: performance.now() - started, ...admission };
    samples.push(row);
    const simultaneous = Math.min(row.residentRoots, row.objectSqliteConnections);
    if (!peak || simultaneous > Math.min(peak.residentRoots, peak.objectSqliteConnections)) {
      peak = row;
    }
  };
  await sample();
  const stopSampling = new AbortController();
  const sampling = (async () => {
    try {
      for await (const _ of interval(residencyPollMs, undefined, { signal: stopSampling.signal })) {
        await sample();
      }
    } catch (error) {
      if (error.name !== 'AbortError') throw error;
    }
  })();
  // Mark the rejection handled while the requests settle. The finally block still observes it.
  void sampling.catch(() => {});
  const rounds = [];
  const errors = [];
  const timings = [];
  const copies = new Set();
  try {
    // A bounded rolling load keeps earlier opens within the normal idle timeout. A successful
    // run needs a single publication with both full counts, regardless of total replies.
    for (let round = 1; round <= maxOpenRounds; ++round) {
      let successes = 0;
      const roundStarted = performance.now();
      await offerRolling(residentTarget, async index => {
        const offeredAt = Date.now();
        const began = performance.now();
        try {
          const result = await call(index);
          assert.match(result.actorId, /^[a-f0-9-]{36}$/);
          copies.add(result.moduleId);
          ++successes;
        } catch (error) {
          errors.push({ round, index, error: error.message, name: error.name });
        } finally {
          if (traceResidency) timings.push({ round, index, offeredAt, ms: performance.now() - began });
        }
      });
      rounds.push({ round, successes, errors: residentTarget - successes,
        elapsedMs: performance.now() - roundStarted });
      await sample();
      if (peak.residentRoots === residentTarget && peak.objectSqliteConnections === residentTarget) break;
    }
  } finally {
    stopSampling.abort();
    if (traceResidency) await record('object-driver-timing', { timings, rounds, errors });
    await sampling;
  }
  const limits = await cluster.compose(['exec', '-T', '--user', '0', node, 'cat', `/proc/${child.pid}/limits`]);
  const resets = {
    actor: peak.actorResets - initial.actorResets,
    tree: peak.treeResets - initial.treeResets,
    isolate: peak.isolateResets - initial.isolateResets,
    observedAfterBaseline: samples.some(row => row.actorResets !== initial.actorResets ||
      row.treeResets !== initial.treeResets || row.isolateResets !== initial.isolateResets ||
      row.resettingHomes !== 0 || row.copies.some(copy => copy.resetting)),
    replacedCopies: [...copyInstances.values()].filter(instances => instances.size > 1).length,
  };
  const result = { child, residentTarget, rounds, observedWorkerCopies: copies.size, peak, limits, resets, errors };
  await record('simultaneous-residency-samples', { child, samples });
  await record('simultaneous-residency-summary', result);
  console.log(JSON.stringify({ ...result, errors: errors.length }));
  assert.equal(errors.length, 0, 'each offered residency probe succeeded');
  assert.equal(peak.residentRoots, residentTarget, 'simultaneously resident ordinary root trees');
  assert.equal(peak.objectSqliteConnections, residentTarget, 'simultaneously open ordinary SQLite connections');
  assert.ok(peak.sqliteHeapReservedBytes > 0, 'the live SQLite heap was charged');
  assert.deepEqual([initial.actorResets, initial.treeResets, initial.isolateResets], [0, 0, 0]);
  assert.equal(resets.observedAfterBaseline, false, 'no actor, tree or isolate reset during the run');
  assert.equal(resets.replacedCopies, 0, 'each loaded home kept its original isolate');
  assert.equal(peak.copies.reduce((sum, copy) => sum + copy.residentRoots, 0), residentTarget);
  assert.ok(peak.copies.every(copy => Number.isSafeInteger(copy.heapBytes) && copy.heapBytes > 0),
    'the peak reports the live V8 heap of every resident copy');
}

async function measure(cluster, node, record, residencyOnly) {
  const pins = JSON.parse(await readFile(join(root, 'patches/workerd/artifacts.json'), 'utf8'));
  const manifest = JSON.parse(await readFile(join(kernel, 'kernel.json'), 'utf8'));
  assert.equal(manifest.patchSeriesSha256, pins.patchSeriesSha256);
  const binaryHash = createHash('sha256').update(await readFile(join(kernel, 'coworkerd-threaded'))).digest('hex');
  assert.equal(binaryHash, manifest.files['coworkerd-threaded']);
  const run = (program, args) => cluster.command(program, args, { cwd: root });
  await record('provenance', { commit: await run('git', ['rev-parse', 'HEAD']),
    kernelRelease: pins.releaseTag, archiveSha256: pins.archives[manifest.architecture],
    architecture: manifest.architecture, binaryHash, os: await run('uname', ['-a']),
    cpu: await run('lscpu', []), node: process.version,
    ...(residencyOnly ? { residentTarget, concurrency: residencyConcurrency }
      : { cohorts: 2, cohortSize, batchSize, concurrency: 1, offerPeriodMs }),
    residencyPollMs, placements: 'One durable child, one shard, no peers' });
  await cluster.start();
  if (traceResidency && residencyOnly) {
    const port = new URL(cluster.urls[node]).port;
    const fd = openSync(report + '.tcp.log', 'wx');
    const capture = spawn('sudo', ['-n', 'tcpdump', '-i', 'any', '-nttl', '-s', '96',
      'tcp', 'and', '(', 'port', port, 'or', 'port', '8930', ')'], { stdio: ['ignore', fd, fd] });
    closeSync(fd);
    const done = once(capture, 'close');
    await new Promise(resolve => capture.once('spawn', resolve));
    cluster.stopCapture = async () => {
      capture.kill('SIGINT');
      await done;
    };
  }
  const tenant = await cluster.tenant('acceptance-idle');
  await cluster.deploy(tenant, 'objects', worker, { wrangler: {
    durable_objects: { bindings: [{ name: 'RECORDS', class_name: 'Record' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Record'] }],
  } });
  const objectId = index => index.toString(16).padStart(64, '0');
  let objectRequestId = 0;
  const call = async (index, value) => {
    const path = `/${tenant.name}/objects/${objectId(index)}`;
    if (traceResidency && residencyOnly) {
      const id = String(++objectRequestId);
      const response = await fetch(cluster.urls[node] + path, {
        headers: { 'x-residency-object': id, ...(closeConnections && { connection: 'close' }) },
        signal: AbortSignal.timeout(7000),
      });
      return json({ status: response.status, text: await response.text() }, 200, path);
    }
    return json(await request(cluster.urls[node], path, value === undefined
      ? { timeout: 7000 } : { method: 'POST', body: value, timeout: 7000 }), 200, path);
  };
  const first = await eventually('deployed record', () => call(0));
  let stateId = 0;
  const stateTimings = [];
  const state = async () => {
    let snapshot;
    if (traceResidency && residencyOnly) {
      const id = String(++stateId);
      const startedAt = Date.now();
      const start = performance.now();
      let headersMs, bodyMs, bytes, error;
      const signal = AbortSignal.timeout(5000);
      try {
        const response = await fetch(cluster.urls[node] + '/__coworkerd/state', {
          headers: { authorization: `Bearer ${cluster.management}`, 'x-residency-state': id,
            ...(closeConnections && { connection: 'close' }) }, signal,
        });
        headersMs = performance.now() - start;
        const body = await response.text();
        bodyMs = performance.now() - start;
        bytes = Buffer.byteLength(body);
        snapshot = json({ status: response.status, text: body }, 200, `${node} state`);
      } catch (failure) {
        error = failure.name;
        throw failure;
      } finally {
        stateTimings.push({ id, startedAt, headersMs, bodyMs, bytes, endMs: performance.now() - start, error });
      }
    } else {
      snapshot = await cluster.state(node);
    }
    const { processes } = snapshot;
    const slots = processes.entries.filter(slot => slot.processClass === 'durable');
    assert.equal(slots.length, 1);
    const { processId, pid, generation, binarySha256, sandbox, lifecycle, state: status } = slots[0];
    assert.ok(pid > 0);
    assert.equal(status, 'ready');
    assert.equal(binarySha256, binaryHash);
    assert.equal(sandbox.durableServer, 'threaded');
    assert.ok(lifecycle?.durableAdmission);
    return { child: { processId, pid, generation }, admission: lifecycle.durableAdmission };
  };
  const initial = await eventually('the baseline actor is resident in the durable process', async () => {
    const reading = await state();
    assert.equal(reading.admission.residentRoots, 1);
    assert.ok(reading.admission.workerThreads > 0);
    return reading;
  });
  await record('initial', initial);
  assert.ok(Number.isSafeInteger(initial.admission.admissionWalTimeouts),
    'the kernel must publish the admission WAL timeout counter');
  const onSameChild = async () => {
    const reading = await state();
    assert.deepEqual(reading.child, initial.child);
    return reading.admission;
  };
  if (residencyOnly) {
    try {
      return await measureResidency(cluster, node, record, call, onSameChild, initial.child);
    } finally {
      if (traceResidency) await record('state-driver-timing', { stateTimings });
    }
  }
  // Placement packs live trees into an existing copy first. Open read-only
  // warmup IDs outside both measured cohorts to fill every home with this Worker.
  const expectedCopies = initial.admission.maxHomes ?? initial.admission.workerThreads;
  const warmCopies = new Map([[first.moduleId, 1]]);
  let warmupCalls = 1;
  let warmupErrors = 0;
  const needsCopies = () => warmCopies.size < expectedCopies;
  // Keep opening warmup IDs while requests are in flight. A batch barrier lets earlier
  // IDs retire before there are enough resident trees to open all copies.
  for (let round = 0; round < maxOpenRounds && needsCopies(); ++round) {
    await offerRolling(cohortSize - 1, async offset => {
      ++warmupCalls;
      try {
        const { moduleId } = await call(2 * cohortSize + offset + 1);
        warmCopies.set(moduleId, (warmCopies.get(moduleId) ?? 0) + 1);
      } catch {
        ++warmupErrors;
      }
    }, needsCopies);
  }
  const allCopiesWarmed = warmCopies.size === expectedCopies;
  const warmed = await eventually('the warmed copies appear in the same durable child', async () => {
    const admission = await onSameChild();
    assert.ok(admission.homes >= warmCopies.size);
    assert.ok(admission.residentRoots > 0);
    return admission;
  });
  await record('warmup', { child: initial.child, calls: warmupCalls, errors: warmupErrors,
    expectedCopies, allCopiesWarmed, copies: Object.fromEntries(warmCopies), admission: warmed });

  const idle = async () => {
    const admission = await onSameChild();
    assert.equal(admission.residentRoots, 0);
    assert.equal(admission.homeSessions, 0);
    assert.equal(admission.running, 0);
    assert.equal(admission.waiting, 0);
    return admission;
  };
  let retirements = warmed.idleRetirements;
  const resources = async phase => {
    const retirement = await eventually(phase + ' retirement', async () => {
      const reading = await idle();
      assert.ok(reading.idleRetirements > retirements);
      return reading;
    }, { timeout: 35000 });
    retirements = retirement.idleRetirements;
    const samples = [];
    for (let i = 0; i < 6; ++i) {
      const before = await idle();
      const status = await cluster.compose(['exec', '-T', '--user', '0', node, 'cat', `/proc/${initial.child.pid}/status`]);
      const fds = await cluster.compose(['exec', '-T', '--user', '0', node, 'ls', '-1', `/proc/${initial.child.pid}/fd`]);
      const after = await idle();
      const threadMatch = status.match(/^Threads:\s+(\d+)$/m);
      const rssMatch = status.match(/^VmRSS:\s+(\d+) kB$/m);
      assert.ok(threadMatch && rssMatch);
      const values = { threads: Number(threadMatch[1]), rssKiB: Number(rssMatch[1]),
        descriptors: fds.split('\n').filter(Boolean).length,
        keptWarmCopies: before.homes === expectedCopies && after.homes === expectedCopies };
      samples.push(values);
      await record('resources', { phase, index: i, child: initial.child, admission: before, ...values });
      if (i < 5) await delay(2000);
    }
    await record('idle-phase', { phase, retirement, child: initial.child, samples,
      uptime: await run('uptime', []), memory: await run('free', ['-m']) });
    return samples;
  };
  const baseline = await resources('warmed-baseline');
  const finish = [];
  let workloadPassed = true;
  for (const cohort of [1, 2]) {
    const accepted = new Map();
    for (const phase of ['seed', 'reopen']) {
      const samples = [];
      const observedCopies = new Set();
      const residency = [];
      const started = performance.now();
      const sampleResidency = async () => {
        const { residentRoots, homes, idleRetirements, admissionRetirements, admissionWalTimeouts } =
          await onSameChild();
        residency.push({ elapsedMs: performance.now() - started, residentRoots, homes,
          idleRetirements, admissionRetirements, admissionWalTimeouts });
      };
      await sampleResidency();
      const stopSampling = new AbortController();
      let samplingError;
      const sampling = (async () => {
        for await (const _ of interval(residencyPollMs, undefined, { signal: stopSampling.signal })) {
          await sampleResidency();
        }
      })().catch(error => {
        if (error.name !== 'AbortError') samplingError = error;
      });
      let nextOffer = performance.now();
      try {
        for (let from = 0; from < cohortSize; from += batchSize) {
          controller.signal.throwIfAborted();
          const batch = [];
          for (let offset = from; offset < Math.min(from + batchSize, cohortSize); ++offset) {
            const index = (cohort - 1) * cohortSize + offset + 1;
            const value = 'cohort-' + cohort + '-object-' + index;
            if (offerPeriodMs > 0) {
              const wait = nextOffer - performance.now();
              if (wait > 0) await delay(Math.ceil(wait));
            }
            const start = performance.now();
            nextOffer = start + offerPeriodMs;
            try {
              const result = await call(index, phase === 'seed' ? value : undefined);
              const ms = performance.now() - start;
              observedCopies.add(result.moduleId);
              assert.equal(result.value, value);
              assert.match(result.actorId, /^[a-f0-9-]{36}$/);
              if (phase === 'seed') accepted.set(index, result.actorId);
              else {
                assert.ok(accepted.has(index), 'the original write was confirmed');
                assert.notEqual(result.actorId, accepted.get(index), 'the actor was reconstructed');
              }
              batch.push({ index, ms, ...result, ...(phase === 'reopen' && { previousActorId: accepted.get(index) }) });
            } catch (error) {
              batch.push({ index, ms: performance.now() - start, error: error.message });
            }
          }
          samples.push(...batch);
          await record('object-batch', { cohort, phase, child: initial.child, from, samples: batch });
        }
      } finally {
        stopSampling.abort();
        await sampling;
      }
      if (samplingError) throw samplingError;
      await sampleResidency();
      const peakResidentRoots = Math.max(...residency.map(sample => sample.residentRoots));
      const keptWarmCopies = [...observedCopies].every(copy => warmCopies.has(copy)) &&
        residency.every(sample => sample.homes === expectedCopies);
      const { admissionWalTimeouts } = residency.at(-1);
      const result = { ...summary(samples), peakResidentRoots, keptWarmCopies, admissionWalTimeouts,
        admissionWalTimeoutsDelta: admissionWalTimeouts - residency[0].admissionWalTimeouts };
      if (result.successes !== cohortSize) workloadPassed = false;
      await record('pass-residency', { cohort, phase, child: initial.child, observedCopies: [...observedCopies],
        peakResidentRoots, samples: residency });
      await record('workload-summary', { cohort, phase, ...result });
      console.log(JSON.stringify({ cohort, phase, ...result }));
      finish.push({ cohort, phase, keptWarmCopies, samples: await resources(`cohort-${cohort}-after-${phase}`) });
    }
  }

  const rss = baseline.map(sample => sample.rssKiB);
  const rssVariationKiB = Math.max(...rss) - Math.min(...rss);
  const baselineStable = baseline.every(sample => sample.threads === baseline[0].threads &&
    sample.descriptors === baseline[0].descriptors);
  const comparisons = finish.map(({ cohort, phase, samples }) => {
    const threadDelta = samples.map(sample => sample.threads - baseline[0].threads);
    const descriptorDelta = samples.map(sample => sample.descriptors - baseline[0].descriptors);
    const rssDeltaFromBaselineMaxKiB = samples.map(sample => sample.rssKiB - Math.max(...rss));
    const pass = baselineStable && threadDelta.every(delta => delta === 0) &&
      descriptorDelta.every(delta => delta === 0) && rssDeltaFromBaselineMaxKiB.every(delta => delta <= 0);
    return { cohort, phase, threadDelta, descriptorDelta, rssDeltaFromBaselineMaxKiB, pass };
  });
  const gateEligible = offerPeriodMs === 0;
  const warmCopiesComparable = allCopiesWarmed && baseline.every(sample => sample.keptWarmCopies) &&
    finish.every(phase => phase.keptWarmCopies && phase.samples.every(sample => sample.keptWarmCopies));
  const pass = gateEligible && workloadPassed && warmCopiesComparable &&
    comparisons.every(comparison => comparison.pass);
  const { admissionWalTimeouts } = await onSameChild();
  const result = { baselineStable, rssVariationKiB, gateEligible, workloadPassed,
    warmCopiesComparable, admissionWalTimeouts, comparisons, pass };
  await record('gate-summary', { child: initial.child, ...result });
  console.log(JSON.stringify(result));
}

async function runMeasurement(output, residencyOnly) {
  controller.signal.throwIfAborted();
  await writeFile(output, '', { flag: 'wx' });
  const record = (metric, fields) =>
    appendFile(output, JSON.stringify({ metric, at: new Date().toISOString(), ...fields }) + '\n');
  const cluster = new Cluster(await mkdtemp(join(tmpdir(), 'coworkerd-durable-idle-')), kernel, controller.signal, {
    singleNode: true, durableFixtureNodes: ['node-1'],
    configureNode: () => ({ durableObjects: { processes: 1, peers: 0, maxHomes: 4 } }),
    nodeEnvironment: () => traceResidency ? { COWORKERD_PATH_TIMING: '1' } : {},
  });
  const [node] = cluster.nodes;
  try {
    await measure(cluster, node, record, residencyOnly);
  } catch (error) {
    await record('measurement-error', { error: error.stack });
    await cluster.diagnostics(residencyOnly ? 'residency-measurement' : 'idle-measurement', error);
    throw error;
  } finally {
    if (cluster.stopCapture) await cluster.stopCapture();
    if (traceResidency) await record('driver-wire', { closeConnections, wire });
    if (traceResidency) await cluster.diagnostics('residency-trace');
    await cluster.close();
  }
}

if (mode === undefined) {
  // The existing hosted idle job invokes both workloads. Each gets a fresh cluster and report.
  const { dir, name, ext } = parse(report);
  const failures = [];
  for (const [output, residencyOnly] of [[report, false], [join(dir, name + '-residency' + ext), true]]) {
    try {
      await runMeasurement(output, residencyOnly);
    } catch (error) {
      failures.push(error);
    }
  }
  if (failures.length) throw new AggregateError(failures, 'Durable Object measurement failed');
} else {
  await runMeasurement(report, mode === '--residency');
}
