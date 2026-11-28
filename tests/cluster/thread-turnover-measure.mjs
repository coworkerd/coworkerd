// Memory of one warm ordinary process per call-thread start. Two phases, each on a fresh
// single-node cluster with one stateless Worker: "turnover" lets call threads exit between bursts,
// "control" makes the same calls on threads that stay. Linux only: the child's /proc is read from the host.
import assert from 'node:assert/strict';
import { appendFile, mkdtemp, readdir, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { parseArgs } from 'node:util';
import { Cluster, eventually } from './cluster.mjs';
import { matchesKernelPin, readKernelPin } from './kernel-provenance.mjs';

const { positionals: [kernelArg, outputArg, ...extra], values: options } = parseArgs({
  allowPositionals: true,
  options: {
    bursts: { type: 'string', default: '1000' },
    'control-bursts': { type: 'string' },
    concurrency: { type: 'string', default: '200' },
    'hold-ms': { type: 'string', default: '50' },
    'idle-ms': { type: 'string', default: '200' },
    'pause-ms': { type: 'string', default: '600' },
    'sample-every': { type: 'string', default: '50' },
    'warm-bursts': { type: 'string', default: '10' },
  },
});
assert.ok(kernelArg && outputArg && !extra.length,
  'Usage: node tests/cluster/thread-turnover-measure.mjs <kernel-directory> <new-output.jsonl> [--bursts N] ' +
  '[--control-bursts N] [--concurrency N] [--hold-ms N] [--idle-ms N] [--pause-ms N] [--sample-every N]');
assert.equal(process.platform, 'linux');
const number = name => {
  assert.match(options[name], /^\d+$/, name);
  return Number(options[name]);
};
options['control-bursts'] ??= options.bursts;
const [bursts, controlBursts, concurrency, holdMs, idleMs, pauseMs, sampleEvery, warmBursts] =
  ['bursts', 'control-bursts', 'concurrency', 'hold-ms', 'idle-ms', 'pause-ms', 'sample-every', 'warm-bursts'].map(number);
assert.ok(concurrency > 32 && concurrency <= 1024 && pauseMs > idleMs + 200 && sampleEvery > 0);
// The pool keeps min(inFlightLimit, 32) call threads; the rest of a burst needs new ones.
const inFlightLimit = concurrency + 56;
const controlIdleMs = 24 * 3600 * 1000;
const output = resolve(outputArg);
await writeFile(output, '', { flag: 'wx' });
const record = row => appendFile(output, JSON.stringify(row) + '\n');
const controller = new AbortController();
for (const signal of ['SIGINT', 'SIGTERM']) process.once(signal, () => controller.abort(new Error(`Interrupted by ${signal}`)));
const worker = `let isolateId, served = 0;
export default { async fetch() {
  isolateId ??= crypto.randomUUID();
  const call = ++served;
  await new Promise(resolve => setTimeout(resolve, ${holdMs}));
  return Response.json({ isolateId, call });
} };`;

const statusFields = text => Object.fromEntries(text.split('\n').filter(Boolean).map(line => {
  const colon = line.indexOf(':');
  return [line.slice(0, colon), line.slice(colon + 1).trim()];
}));
const procStatus = async pid => statusFields(await readFile(`/proc/${pid}/status`, 'utf8'));
const kib = value => Number(value.split(/\s+/)[0]);

// The daemon reports the child's pid in the node container's namespace; find the same process on the host.
async function hostPid(cluster, node, pid) {
  const container = await cluster.compose(['ps', '-q', node]);
  const init = Number(await cluster.command('docker', ['inspect', '--format', '{{.State.Pid}}', container]));
  const found = [];
  for (const name of await readdir('/proc')) {
    if (!/^\d+$/.test(name)) continue;
    const status = await procStatus(name).catch(() => null);
    const spaces = status?.NSpid?.split(/\s+/).map(Number);
    if (!spaces || spaces.length < 2 || spaces[1] !== pid) continue;
    let ancestor = Number(name);
    while (ancestor > 1 && ancestor !== init) ancestor = Number((await procStatus(ancestor)).PPid);
    if (ancestor === init) found.push(Number(name));
  }
  assert.equal(found.length, 1, `exactly one host process for child pid ${pid}: ${found}`);
  return found[0];
}

function fit(points) {
  const n = points.length;
  const mx = points.reduce((sum, [x]) => sum + x, 0) / n, my = points.reduce((sum, [, y]) => sum + y, 0) / n;
  const sxx = points.reduce((sum, [x]) => sum + (x - mx) ** 2, 0);
  const sxy = points.reduce((sum, [x, y]) => sum + (x - mx) * (y - my), 0);
  const syy = points.reduce((sum, [, y]) => sum + (y - my) ** 2, 0);
  const slope = sxy / sxx;
  return { slope, intercept: my - slope * mx, r2: syy ? sxy * sxy / (sxx * syy) : null };
}

async function phase(name, threadIdleMs, phaseBursts) {
  const cluster = new Cluster(await mkdtemp(join(tmpdir(), 'coworkerd-thread-turnover-')), resolve(kernelArg), controller.signal, {
    singleNode: true,
    nodeEnvironment: () => ({ COWORKERD_THREADED_THREAD_IDLE_MS: String(threadIdleMs) }),
    // The node's default root limit (128) would refuse part of each burst before it reaches the process.
    configureNode: () => ({ processPool: { count: 1, inFlightLimit }, placement: { rootLimit: 1024, nestedLimit: 2048 } }),
  });
  const [node] = cluster.nodes;
  let stop = false, poller, pollError;
  try {
    await cluster.start();
    const tenant = await cluster.tenant('thread-turnover');
    await cluster.deploy(tenant, 'hold', worker);
    const target = new URL(`/${tenant.name}/hold`, cluster.urls[node]).href;
    const child = async () => {
      const state = await cluster.state(node);
      const ordinary = state.processes.entries.filter(entry => entry.processClass === 'ordinary');
      assert.equal(ordinary.length, 1);
      return { state, ordinary: ordinary[0] };
    };
    const initial = await child();
    assert.equal(initial.ordinary.sandbox.ordinaryServer, 'threaded');
    assert.equal(initial.state.processes.configuration.threadedThreadIdleMs, threadIdleMs);
    assert.equal(initial.state.processes.configuration.inFlightLimit, inFlightLimit);
    assert.equal(initial.state.placement.rootLimit, 1024);
    const { pid, generation, processId } = initial.ordinary;
    const host = await hostPid(cluster, node, pid);

    const tids = new Set();
    let windowPeak = 0, polls = 0;
    poller = (async () => {
      while (!stop) {
        const tasks = await readdir(`/proc/${host}/task`);
        for (const tid of tasks) tids.add(tid);
        windowPeak = Math.max(windowPeak, tasks.length);
        ++polls;
        await delay(10);
      }
    })().catch(error => { pollError = error; });
    const isolates = new Set();
    let calls = 0, failures = 0, lastCall = 0;
    const failureKinds = {};
    const call = async () => {
      try {
        const response = await fetch(target, { signal: AbortSignal.timeout(15000) });
        const text = await response.text();
        if (response.status !== 200) throw new Error(`HTTP ${response.status} ${text.slice(0, 120)}`);
        const reply = JSON.parse(text);
        isolates.add(reply.isolateId);
        lastCall = Math.max(lastCall, reply.call);
        ++calls;
      } catch (error) {
        ++failures;
        failureKinds[error.message] = (failureKinds[error.message] ?? 0) + 1;
      }
    };
    const burst = async () => {
      controller.signal.throwIfAborted();
      windowPeak = 0;
      await Promise.all(Array.from({ length: concurrency }, call));
      const peak = windowPeak;
      await delay(pauseMs, undefined, { signal: controller.signal });
      return { peak, after: Number((await procStatus(host)).Threads) };
    };
    const sample = async (burstNumber, base) => {
      if (pollError) throw pollError;
      const status = await procStatus(host);
      const { ordinary } = await child();
      const row = { type: 'sample', phase: name, burst: burstNumber, calls: calls - base.calls,
        distinctThreads: tids.size - base.tids, threads: Number(status.Threads),
        vmRssKiB: kib(status.VmRSS), rssAnonKiB: kib(status.RssAnon), rssFileKiB: kib(status.RssFile),
        rssShmemKiB: kib(status.RssShmem), vmHwmKiB: kib(status.VmHWM), failures, isolates: isolates.size, lastCall,
        sameChild: ordinary.pid === pid && ordinary.generation === generation && ordinary.processId === processId,
        at: new Date().toISOString() };
      await record(row);
      console.log(JSON.stringify(row));
      return row;
    };

    for (let i = 0; i < warmBursts; ++i) await burst();
    await delay(threadIdleMs < pauseMs ? threadIdleMs + 1000 : 1000, undefined, { signal: controller.signal });
    // The same reading from inside the node's container checks the host-side mapping.
    const inside = statusFields(await cluster.compose(['exec', '-T', node, 'cat', `/proc/${pid}/status`]));
    const outside = await procStatus(host);
    await record({ type: 'phase', phase: name, threadIdleMs, inFlightLimit, concurrency, holdMs, pauseMs,
      bursts: phaseBursts, warmBursts, pid, hostPid: host, processId, generation,
      insideThreads: Number(inside.Threads), hostThreads: Number(outside.Threads),
      insideVmRssKiB: kib(inside.VmRSS), hostVmRssKiB: kib(outside.VmRSS), warmCalls: calls, warmFailures: failures });
    const base = { calls, tids: tids.size };
    const samples = [await sample(0, base)];
    const peaks = [], afters = [];
    let previous = samples[0].threads, risen = 0;
    for (let i = 1; i <= phaseBursts; ++i) {
      const { peak, after } = await burst();
      peaks.push(peak);
      afters.push(after);
      risen += Math.max(0, peak - previous);
      previous = after;
      if (i % sampleEvery === 0 || i === phaseBursts) samples.push(await sample(i, base));
    }
    stop = true;
    await poller;
    if (pollError) throw pollError;
    const sorted = values => values.toSorted((a, b) => a - b);
    const median = values => sorted(values)[Math.floor(values.length / 2)];
    const [first, last] = [samples[0], samples.at(-1)];
    const result = { type: 'phase-summary', phase: name, threadIdleMs, bursts: phaseBursts, calls: last.calls,
      failures, failureKinds, isolates: isolates.size, lastCall, sameChild: samples.every(row => row.sameChild),
      threadStartsDistinctTids: last.distinctThreads, threadStartsPeakRise: risen, polls,
      threadsPeak: { min: sorted(peaks)[0], median: median(peaks), max: sorted(peaks).at(-1) },
      threadsAfterPause: { min: sorted(afters)[0], median: median(afters), max: sorted(afters).at(-1) },
      start: { vmRssKiB: first.vmRssKiB, rssAnonKiB: first.rssAnonKiB, threads: first.threads },
      end: { vmRssKiB: last.vmRssKiB, rssAnonKiB: last.rssAnonKiB, threads: last.threads },
      vmRssBytesPerCall: fit(samples.map(row => [row.calls, row.vmRssKiB * 1024])),
      rssAnonBytesPerCall: fit(samples.map(row => [row.calls, row.rssAnonKiB * 1024])),
      // RSS climbs over the first part of both phases (calls, not threads); the later half shows the steady slope.
      rssAnonBytesPerCallSecondHalf: fit(samples.filter(row => row.burst >= phaseBursts / 2)
        .map(row => [row.calls, row.rssAnonKiB * 1024])),
      vmRssBytesPerCallSecondHalf: fit(samples.filter(row => row.burst >= phaseBursts / 2)
        .map(row => [row.calls, row.vmRssKiB * 1024])),
      rssAnonBytesPerDistinctThread: last.distinctThreads ? fit(samples.map(row => [row.distinctThreads, row.rssAnonKiB * 1024])) : null };
    await record(result);
    console.log(JSON.stringify(result));
    return result;
  } catch (error) {
    await record({ type: 'error', phase: name, message: error.message });
    await cluster.diagnostics(`thread-turnover-${name}`, error);
    throw error;
  } finally {
    stop = true;
    await poller;
    await cluster.close();
  }
}

const root = fileURLToPath(new URL('../../', import.meta.url));
const kernelRecord = JSON.parse(await readFile(join(resolve(kernelArg), 'kernel.json'), 'utf8'));
const pins = await readKernelPin(root);
const workerdCommit = kernelRecord.workerdCommit ?? (matchesKernelPin(kernelRecord, pins) ? pins.workerdCommit : null);
await record({ type: 'provenance', at: new Date().toISOString(), workerdCommit, workerdTree: kernelRecord.workerdTree,
  threadedSha256: kernelRecord.files?.['coworkerd-threaded'],
  pins: pins.releaseTag });
const turnover = await phase('turnover', idleMs, bursts);
const control = await phase('control', controlIdleMs, controlBursts);
const excess = metric => turnover[metric].slope - control[metric].slope;
const starts = turnover.threadStartsDistinctTids;
const summary = { type: 'summary',
  valid: turnover.failures === 0 && control.failures === 0 && turnover.isolates === 1 && control.isolates === 1 &&
    turnover.sameChild && control.sameChild && starts > 0 && control.threadStartsDistinctTids < starts / 100,
  turnoverThreadStarts: starts, turnoverCalls: turnover.calls, controlThreadStarts: control.threadStartsDistinctTids,
  controlCalls: control.calls,
  rssAnonBytesPerThreadStart: excess('rssAnonBytesPerCall') * turnover.calls / starts,
  vmRssBytesPerThreadStart: excess('vmRssBytesPerCall') * turnover.calls / starts,
  rssAnonBytesPerThreadStartSecondHalf: excess('rssAnonBytesPerCallSecondHalf') * turnover.calls / starts,
  vmRssBytesPerThreadStartSecondHalf: excess('vmRssBytesPerCallSecondHalf') * turnover.calls / starts,
  estimate: 'thread starts = distinct task ids of the child seen by a 10 ms poll of /proc/<pid>/task after the baseline; ' +
    'bytes per start = (turnover least-squares slope per call - control slope per call) * turnover calls / thread starts' };
await record(summary);
console.log(JSON.stringify(summary));
