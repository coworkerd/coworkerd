import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createHash, randomUUID } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { appendFile, readFile, writeFile } from 'node:fs/promises';
import { cpus, release, totalmem } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { promisify } from 'node:util';
import { analyse, summarize } from './faults/interruption.mjs';
import { matchesKernelPin, readKernelPin } from './kernel-provenance.mjs';

const root = fileURLToPath(new URL('../../', import.meta.url));
const lanes = ['target', 'control'];
const exec = promisify(execFile);

async function sha256(file) {
  const hash = createHash('sha256');
  for await (const chunk of createReadStream(file)) hash.update(chunk);
  return hash.digest('hex');
}

export async function provenance(kernel, binaries = process.env.COWORKERD_CLUSTER_BIN_DIR ?? join(root, 'build')) {
  const pin = await readKernelPin(root);
  const archive = JSON.parse(await readFile(join(kernel, 'kernel.json'), 'utf8'));
  assert.ok(matchesKernelPin(archive, pin), 'kernel differs from checkout pin');
  const archiveSha256 = pin.archives[archive.architecture];
  assert.ok(archiveSha256, 'unknown kernel architecture');
  const kernelHashes = {};
  for (const file of ['workerd', 'coworkerd-threaded']) {
    kernelHashes[file] = await sha256(join(kernel, file));
    assert.equal(kernelHashes[file], archive.files[file], file);
  }
  const daemons = {};
  for (const file of ['coworkerd', 'coworkerd-apiserver', 'coworkerd-launcher']) {
    daemons[file] = await sha256(join(binaries, file));
  }
  const git = async (...args) => (await exec('git', args, { cwd: root })).stdout.trim();
  assert.equal(await git('status', '--porcelain'), '', 'measure a clean checkout');
  return {
    commit: await git('rev-parse', 'HEAD'), kernelRelease: pin.releaseTag, architecture: archive.architecture,
    workerdCommit: pin.workerdCommit, archiveSha256, kernelHashes, daemons,
    host: { os: process.platform, release: release(), arch: process.arch, cpu: cpus()[0]?.model,
      cpus: cpus().length, memory: totalmem(), node: process.version },
  };
}

// Each object keeps every write under a distinct key, including uncertain
// attempts. An HTTP success is sent only after the storage operation resolves.
export const worker = `
  import { DurableObject } from 'cloudflare:workers';
  export class Record extends DurableObject {
    incarnation = crypto.randomUUID();
    first = true;
    async fetch(request) {
      const { id, key, value } = await request.json();
      const storage = this.ctx.storage;
      const use = { incarnation: this.incarnation, first: this.first };
      this.first = false;
      if (request.method === 'PUT') {
        await storage.put(key, value);
        return Response.json({ id, ...use, confirmed: true, value,
          ...(key === 'seed' && { databaseBytes: storage.sql.databaseSize, objectId: this.ctx.id.toString() }) });
      }
      return Response.json({ id, ...use, value: await storage.get(key) ?? null });
    }
  }
  export default { fetch(request, env) {
    const name = new URL(request.url).pathname.split('/').at(-1);
    if (name === 'ready') return Response.json({ ready: true });
    return env.RECORDS.getByName(name).fetch(request);
  } };
`;

async function send(url, body, write, timeoutMs, signal) {
  const timeout = AbortSignal.timeout(timeoutMs);
  const response = await fetch(url, {
    method: write ? 'PUT' : 'POST', headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body), signal: signal ? AbortSignal.any([signal, timeout]) : timeout,
    redirect: 'error',
  });
  const text = await response.text();
  if (response.status !== 200) {
    let code;
    try { code = JSON.parse(text).code; } catch {}
    return { error: 'HTTP ' + response.status + (/^[A-Z_]+$/.test(code) ? ' ' + code : '') };
  }
  const answer = JSON.parse(text);
  assert.equal(answer.id, body.id, 'wrong request id');
  return answer;
}

// Called before preparing hot/cold images. Use the actual file size from
// the fixture in the report, independently of these payload bytes.
export async function populate(url, bytes, signal) {
  assert.ok(Number.isSafeInteger(bytes) && bytes > 0);
  for (let offset = 0; offset < bytes; offset += 65536) {
    const key = 'padding-' + offset;
    const value = 'x'.repeat(Math.min(65536, bytes - offset));
    const reply = await send(url, { key, value, id: randomUUID() }, true, 10000, signal);
    assert.equal(reply.confirmed, true);
    assert.equal(reply.value?.length, value.length);
  }
  const seed = { key: 'seed', value: randomUUID() };
  const reply = await send(url, { ...seed, id: randomUUID() }, true, 10000, signal);
  assert.equal(reply.confirmed, true);
  return { ...seed, databaseBytes: reply.databaseBytes, objectId: reply.objectId };
}

async function probe(lane, kind, state, run, options) {
  const id = randomUUID();
  const write = kind === 'write';
  const { key, value } = write ? { key: id, value: randomUUID() } : state.latest;
  const row = { lane, id, kind, key, expected: value, start: performance.now() };
  try {
    // Do not send the expected value to a reader.
    const result = await send(state.url, write ? { id, key, value } : { id, key },
      write, options.timeoutMs, options.signal);
    row.end = performance.now();
    if (result.error) row.error = result.error;
    else {
      row.returned = result.value;
      if (result.incarnation) {
        row.incarnation = result.incarnation;
        row.first = result.first;
      }
      if (write) {
        row.confirmed = result.confirmed === true;
        if (row.confirmed) state.latest = { key, value };
      }
    }
  } catch (error) {
    row.end = performance.now();
    options.signal?.throwIfAborted();
    if (error.name !== 'TimeoutError' && !error.cause?.code) throw error;
    row.error = error.cause?.code ?? error.name;
  }
  run.probes.push(row);
}

// The observer stays outside the process being stopped. The fixture starts
// the operation synchronously and calls observe at each actual boundary.
export async function observeInterruption(fixture, { mode, cadenceMs, warmupMs, durationMs, timeoutMs, signal }) {
  for (const n of [cadenceMs, warmupMs, durationMs, timeoutMs]) {
    assert.ok(Number.isSafeInteger(n) && n > 0 && n <= 2147483647);
  }
  assert.ok(['restart', 'departure', 'takeover', 'return'].includes(mode));
  const { target, control } = fixture;
  assert.notEqual(target.url, control.url);
  assert.notEqual(target.owner.nodeId, control.owner.nodeId);
  assert.notEqual(target.owner.shard, control.owner.shard);
  const run = { mode, protocol: fixture.protocol, before: structuredClone(target.owner), control: structuredClone(control.owner),
    cadenceMs, timeoutMs, events: [], probes: [] };
  const options = { timeoutMs, signal };
  const pending = new Set();
  let failure;
  function start(promise) {
    const task = Promise.resolve(promise).catch(error => { failure ??= error; })
      .finally(() => pending.delete(task));
    pending.add(task);
  }
  const state = Object.fromEntries(lanes.map(lane => [lane, { url: fixture[lane].url, latest: fixture[lane].seed }]));
  const begin = performance.now();
  let next = begin;
  try {
    while (true) {
      signal?.throwIfAborted();
      if (failure) throw failure;
      const now = performance.now();
      if (run.stop == null && now >= begin + warmupMs) {
        const warmed = lanes.every(lane => ['read', 'write'].every(kind =>
          run.probes.some(p => p.lane === lane && p.kind === kind && !p.error &&
            p.returned === p.expected && (kind === 'read' || p.confirmed))));
        if (warmed) {
          run.stop = performance.now();
          start(fixture.interrupt(mode, event => {
            if (run.until == null) run.events.push({ ...structuredClone(event), at: performance.now() });
          }, signal, run.stop + durationMs));
        } else {
          assert.ok(now < begin + warmupMs + timeoutMs, 'no successful baseline');
        }
      }
      if (run.stop != null && now >= run.stop + durationMs) break;
      for (const lane of lanes) for (const kind of ['read', 'write']) {
        start(probe(lane, kind, state[lane], run, options));
      }
      // Avoid issuing a burst to compensate for missed ticks.
      next = Math.max(next + cadenceMs, performance.now());
      await delay(Math.max(1, next - performance.now()), undefined, { signal });
    }
  } finally {
    await Promise.all(pending);
  }
  if (failure) throw failure;
  run.until = performance.now();
  run.controlAfter = await fixture.controlOwner();
  if (fixture.evidence) run.evidence = await fixture.evidence(run.events, run.stop, run.until);
  // Once observation ends, even a waiting shard may need its original
  // owner back to audit writes. No recovery during cleanup counts.
  const urls = await fixture.prepareAudit(run.events);
  run.readback = { target: {}, control: {} };
  const errors = {};
  for (const lane of lanes) {
    try {
      await fixture.checkSeed?.(lane);
      for (const p of run.probes) {
        if (p.lane !== lane || p.kind !== 'write' || !p.confirmed) continue;
        const actual = await send(urls[lane], { key: p.id, id: randomUUID() }, false, timeoutMs, signal);
        if (actual.error) throw new Error(p.id + ': ' + actual.error);
        run.readback[lane][p.id] = actual.value ?? null;
      }
    } catch (error) {
      signal?.throwIfAborted();
      errors[lane] = error.message;
    }
  }
  if (Object.keys(errors).length) throw new AuditFailure(run, errors);
  return run;
}

// Keep the failed trace separate from replayable samples. A failed
// seed on one lane still leaves the other lane available for inspection.
class AuditFailure extends Error {
  constructor(partialRun, errors) {
    super('incomplete write audit: ' + JSON.stringify(errors));
    this.partialRun = partialRun;
    this.errors = errors;
  }
}

export function scenarios({ modes, select, skipGroups = 0 }) {
  const groups = [];
  for (const nodes of [2, 4]) for (const payloadBytes of [4096, 8 * 1024 * 1024]) {
    for (const temperature of ['hot', 'cold']) for (const mode of modes) {
      const scenario = { nodes, payloadBytes, temperature, mode };
      if (select(scenario)) groups.push(scenario);
    }
  }
  assert.ok(Number.isSafeInteger(skipGroups) && skipGroups >= 0 && skipGroups < groups.length,
    'invalid number of groups to skip');
  return groups.slice(skipGroups);
}

// The integrated fixture owns the cluster and its OX hooks. Allocate and
// close it on every repetition, including when the case or audit fails.
export async function measure({ kernel, report, repetitions, createFixture, signal, productCommit,
  modes = ['restart', 'departure', 'takeover'], select = () => true, skipGroups = 0, ...timing }) {
  assert.ok(Number.isSafeInteger(repetitions) && repetitions > 0);
  const source = await provenance(kernel);
  const record = row => appendFile(report, JSON.stringify(row) + '\n');
  await writeFile(report, '', { flag: 'wx' });
  await record({ source, productCommit, repetitions, timing, skipGroups });
  let failed = 0;
  for (const scenario of scenarios({ modes, select, skipGroups })) {
    const { nodes, payloadBytes, mode } = scenario;
    const results = [];
    for (let repetition = 1; repetition <= repetitions; ++repetition) {
      signal?.throwIfAborted();
      console.log(JSON.stringify({ scenario, repetition }));
      const fixture = await createFixture(scenario, signal);
      try {
        const { storeVersion, timers, databaseBytes, kernelHash } = fixture;
        assert.equal(fixture.nodes.length, nodes, 'unexpected cluster size');
        assert.ok(storeVersion && Object.keys(timers).length && databaseBytes >= payloadBytes);
        assert.equal(kernelHash, source.kernelHashes['coworkerd-threaded']);
        const sample = { scenario, repetition, storeVersion, timers, databaseBytes, nodes: fixture.nodes };
        let run;
        try {
          run = await observeInterruption(fixture, { ...timing, signal, mode });
        } catch (error) {
          if (!(error instanceof AuditFailure)) throw error;
          await record({ ...sample, partialRun: error.partialRun, auditErrors: error.errors });
          console.error(error.message);
          ++failed;
          continue;
        }
        await record({ ...sample, run });
        results.push(analyse(run));
        await record({ scenario, repetition, result: results.at(-1) });
      } finally {
        await fixture.close();
      }
    }
    if (results.length === repetitions) await record({ scenario, summary: summarize(results) });
  }
  assert.equal(failed, 0, 'incomplete write audits, see partialRun records');
}

// Replay only raw samples. Do not use the saved results to calculate gaps.
export async function replay(lines) {
  const groups = new Map();
  for await (const line of lines) {
    const { scenario, repetition, run, partialRun } = JSON.parse(line);
    assert.ok(!partialRun, 'incomplete write audit');
    if (!run) continue;
    assert.equal(scenario.mode, run.mode);
    const key = JSON.stringify(scenario);
    const group = groups.get(key) ?? { scenario, results: [] };
    assert.equal(repetition, group.results.length + 1, 'missing or duplicate repetition');
    group.results.push(analyse(run));
    groups.set(key, group);
  }
  assert.ok(groups.size, 'no recorded samples');
  return Array.from(groups.values(), ({ scenario, results }) => ({
    scenario, results, summary: summarize(results),
  }));
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  assert.equal(process.argv.length, 3, 'Usage: node tests/cluster/durable-interruption-measure.mjs <report.jsonl>');
  const lines = createInterface({ input: createReadStream(process.argv[2]), crlfDelay: Infinity });
  console.log(JSON.stringify(await replay(lines), null, 2));
}
