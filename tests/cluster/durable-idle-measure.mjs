import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { appendFile, mkdtemp, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, parse, resolve } from 'node:path';
import { setInterval as interval, setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { Cluster, eventually, json, request } from './cluster.mjs';
import { matchesKernelPin, readKernelPin } from './kernel-provenance.mjs';

const [kernelArg, reportArg, mode, ...extra] = process.argv.slice(2);
assert.ok(kernelArg && reportArg && [undefined, '--sequential', '--residency'].includes(mode) && !extra.length,
  'Usage: node tests/cluster/durable-idle-measure.mjs <verified-kernel-directory> <new-report.jsonl> [--sequential|--residency]');
const residentTarget = 4096;
const residencyConcurrency = 48;
const residencyBatchSize = 256;
const residencyRetainMs = 60_000;
const maxWarmupRounds = 3;
assert.equal(process.platform, 'linux');
const root = fileURLToPath(new URL('../../', import.meta.url));
const kernel = resolve(kernelArg);
const report = resolve(reportArg);
const cohortSize = 5000;
const batchSize = 250;
const residencyPollMs = 50;
const offerPeriodMs = Number(process.env.COWORKERD_ACCEPTANCE_IDLE_PERIOD_MS ?? 0);
assert.ok(Number.isFinite(offerPeriodMs) && offerPeriodMs >= 0);
const controller = new AbortController();
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, () => controller.abort(new Error(`Interrupted by ${signal}`)));
}
const worker = residencyOnly => `
  import { DurableObject } from 'cloudflare:workers';
  let moduleId;
  export class Record extends DurableObject {
    actorId = crypto.randomUUID();
    async fetch(request) {
      moduleId ??= crypto.randomUUID();
      if (request.method === 'POST') await this.ctx.storage.put('saved', await request.json());
      const value = await this.ctx.storage.get('saved');
      ${residencyOnly ? `setTimeout(() => {}, ${residencyRetainMs});` : ''}
      return Response.json({ actorId: this.actorId, moduleId, value });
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
  const unsettled = row => row.running + row.waiting + row.homeSessions;
  const sample = async () => {
    const admission = await onSameChild();
    for (const copy of admission.copies) {
      if (!copyInstances.has(copy.home)) copyInstances.set(copy.home, new Set());
      copyInstances.get(copy.home).add(copy.instance);
    }
    const row = { elapsedMs: performance.now() - started, ...admission };
    samples.push(row);
    const simultaneous = Math.min(row.residentRoots, row.objectSqliteConnections);
    const previous = peak && Math.min(peak.residentRoots, peak.objectSqliteConnections);
    if (!peak || simultaneous > previous || (simultaneous === previous && unsettled(row) < unsettled(peak))) {
      peak = row;
    }
    return row;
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
  const readings = [];
  const errors = [];
  const copies = new Set();
  const settled = () => eventually('residency calls returned their session credits', async () => {
    const row = await sample();
    assert.equal(unsettled(row), 0);
  }, { timeout: 5000 });
  try {
    // Each read starts a short Worker timer. Early objects stay live while the
    // rest open, even when loading the set takes longer than the idle interval.
    // The client can finish reading before the home returns a session credit.
    // Drain between batches so this measures live trees and SQLite connections.
    for (let from = 0; from < residentTarget; from += residencyBatchSize) {
      await offerRolling(Math.min(residencyBatchSize, residentTarget - from), async offset => {
        const index = from + offset;
        const began = performance.now();
        try {
          const result = await call(index);
          assert.match(result.actorId, /^[a-f0-9-]{36}$/);
          assert.equal(result.value, undefined);
          copies.add(result.moduleId);
          readings.push({ ms: performance.now() - began });
        } catch (error) {
          const failure = { index, ms: performance.now() - began, error: error.message };
          readings.push(failure);
          errors.push(failure);
        }
      });
      await settled();
    }
  } finally {
    stopSampling.abort();
    await record('simultaneous-residency-offers', { ...summary(readings), elapsedMs: performance.now() - started,
      failures: errors });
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
  const result = { child, residentTarget, observedWorkerCopies: copies.size, peak, limits, resets, errors };
  await record('simultaneous-residency-samples', { child, samples });
  await record('simultaneous-residency-summary', result);
  console.log(JSON.stringify({ ...result, errors: errors.length }));
  assert.equal(errors.length, 0, 'each offered residency probe succeeded');
  assert.equal(peak.residentRoots, residentTarget, 'simultaneously resident ordinary root trees');
  assert.equal(peak.objectSqliteConnections, residentTarget, 'simultaneously open ordinary SQLite connections');
  assert.equal(unsettled(peak), 0, 'the full publication had no running or queued calls or home sessions');
  assert.ok(peak.sqliteHeapReservedBytes > 0, 'the live SQLite heap was charged');
  assert.deepEqual([initial.actorResets, initial.treeResets, initial.isolateResets], [0, 0, 0]);
  assert.equal(resets.observedAfterBaseline, false, 'no actor, tree or isolate reset during the run');
  assert.equal(resets.replacedCopies, 0, 'each loaded home kept its original isolate');
  assert.equal(peak.copies.reduce((sum, copy) => sum + copy.residentRoots, 0), residentTarget);
  assert.ok(peak.copies.every(copy => Number.isSafeInteger(copy.heapBytes) && copy.heapBytes > 0),
    'the peak reports the live V8 heap of every resident copy');
}

async function measure(cluster, node, record, residencyOnly) {
  const pins = await readKernelPin(root);
  const manifest = JSON.parse(await readFile(join(kernel, 'kernel.json'), 'utf8'));
  assert.ok(matchesKernelPin(manifest, pins), 'kernel source differs from the checkout pin');
  const binaryHash = createHash('sha256').update(await readFile(join(kernel, 'coworkerd-threaded'))).digest('hex');
  assert.equal(binaryHash, manifest.files['coworkerd-threaded']);
  const run = (program, args) => cluster.command(program, args, { cwd: root });
  await record('provenance', { commit: await run('git', ['rev-parse', 'HEAD']),
    kernelRelease: pins.releaseTag, archiveSha256: pins.archives[manifest.architecture], workerdCommit: pins.workerdCommit,
    architecture: manifest.architecture, binaryHash, os: await run('uname', ['-a']),
    cpu: await run('lscpu', []), node: process.version,
    ...(residencyOnly ? { residentTarget, concurrency: residencyConcurrency, residencyBatchSize, residencyRetainMs }
      : { cohorts: 2, cohortSize, batchSize, concurrency: 1, offerPeriodMs }),
    residencyPollMs, placements: 'One durable child, one shard, no peers' });
  await cluster.start();
  const tenant = await cluster.tenant('acceptance-idle');
  await cluster.deploy(tenant, 'objects', worker(residencyOnly), { wrangler: {
    durable_objects: { bindings: [{ name: 'RECORDS', class_name: 'Record' }] },
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Record'] }],
  } });
  const objectId = index => index.toString(16).padStart(64, '0');
  const call = async (index, value) => {
    const path = `/${tenant.name}/objects/${objectId(index)}`;
    return json(await request(cluster.urls[node], path, value === undefined
      ? { timeout: 7000 } : { method: 'POST', body: value, timeout: 7000 }), 200, path);
  };
  const first = await eventually('deployed record', () => call(0));
  const state = async () => {
    const { processes } = await cluster.state(node);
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
    return measureResidency(cluster, node, record, call, onSameChild, initial.child);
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
  for (let round = 0; round < maxWarmupRounds && needsCopies(); ++round) {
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
  });
  const [node] = cluster.nodes;
  try {
    await measure(cluster, node, record, residencyOnly);
  } catch (error) {
    await record('measurement-error', { error: error.stack });
    await cluster.diagnostics(residencyOnly ? 'residency-measurement' : 'idle-measurement', error);
    throw error;
  } finally {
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
