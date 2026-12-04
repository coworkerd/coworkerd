import assert from 'node:assert/strict';
import { eventually, json, request } from './cluster.mjs';

const TENANT = 'stateless-cpu-billing';
export const billingWorker = TENANT + '/worker';
// Growth needs another 0.7 CPU of headroom, even with no sampled usage.
export const billingCpuQuota = 0.5;
const TURNS = 8;
const ITERATIONS = 4_000_000;
const CALLS = 16;

function quantile(values, fraction) {
  const sorted = values.toSorted((a, b) => a - b);
  const middle = sorted.length / 2;
  if (fraction === 0.5 && sorted.length % 2 === 0) return (sorted[middle - 1] + sorted[middle]) / 2;
  return sorted[Math.ceil(sorted.length * fraction) - 1];
}

export async function statelessCpuBilling(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant(TENANT);
  await cluster.deploy(tenant, 'worker', `
    let copy;
    const cohorts = new Map();
    export default { async fetch(request) {
      copy ??= crypto.randomUUID();
      const parameters = new URL(request.url).searchParams;
      const key = parameters.get('block');
      const width = Number(parameters.get('width'));
      let cohort = cohorts.get(key);
      if (!cohort) cohorts.set(key, cohort = { arrived: 0, finished: 0 });
      ++cohort.arrived;
      try {
        for (let waits = 0; cohort.arrived < width; ++waits) {
          if (waits === 200) throw new Error('the billing cohort split across copies or failed to arrive');
          await scheduler.wait(5);
        }
        const arrived = cohort.arrived;
        const unfinished = cohort.arrived - cohort.finished;
        let checksum = 7;
        for (let turn = 0; turn < ${TURNS}; ++turn) {
          await scheduler.wait(1);
          for (let i = 0; i < ${ITERATIONS}; ++i) {
            checksum = Math.imul(checksum ^ i, 1664525) + 1013904223 | 0;
          }
        }
        return Response.json({ invocation: request.cf.invocationId, copy, arrived, unfinished, checksum });
      } finally {
        if (++cohort.finished === width) cohorts.delete(key);
      }
    } };
  `);

  let checksum = 7;
  for (let turn = 0; turn < TURNS; ++turn) {
    for (let i = 0; i < ITERATIONS; ++i) checksum = Math.imul(checksum ^ i, 1664525) + 1013904223 | 0;
  }
  const usage = state => Object.values(state.usage.hours)
    .reduce((total, hour) => total + (hour[TENANT]?.cpuMs ?? 0), 0);
  const before = await cluster.state(node);
  const initial = before.processes.entries.filter(child => child.processClass === 'ordinary');
  assert.equal(initial.length, 1);
  const cpu = await cluster.compose(['exec', '-T', node, 'sh', '-ec',
    'cat /sys/fs/cgroup/cpu.max; grep "^Cpus_allowed_list:" "/proc/$1/status"', 'sh', String(initial[0].pid)]);
  const [quota, period] = cpu.trim().split('\n')[0].split(/\s+/).map(Number);
  assert.ok(Number.isSafeInteger(quota) && Number.isSafeInteger(period) && period > 0);
  assert.equal(quota / period, billingCpuQuota, 'both modes need the same quota below copy growth');
  const cpuBefore = usage(before);
  const call = async (block, width) => {
    const path = `/${billingWorker}?block=${block}&width=${width}`;
    const value = json(await request(cluster.urls[node], path, { timeout: 10000 }), 200, 'CPU billing call');
    assert.equal(value.checksum, checksum);
    assert.equal(value.arrived, width);
    assert.ok(value.unfinished >= 1 && value.unfinished <= width);
    assert.match(value.invocation, /-invocation-/);
    assert.match(value.copy, /^[a-f0-9-]+$/);
    return value;
  };
  const warm = [];
  for (let i = 0; i < 24; ++i) warm.push(await call(`warm-${i}`, 1));
  const blocks = [];
  for (const [index, width] of [1, CALLS, CALLS, 1].entries()) {
    const lanes = [];
    if (width === 1) {
      for (let i = 0; i < CALLS; ++i) lanes.push(await call(`block-${index}-${i}`, width));
    } else {
      lanes.push(...await Promise.all(Array.from({ length: CALLS }, () => call(`block-${index}`, width))));
      assert.ok(lanes.some(lane => lane.unfinished === CALLS), 'all calls were in flight on the copy together');
    }
    blocks.push({ width, lanes });
  }
  const invocations = [...warm, ...blocks.flatMap(block => block.lanes)];
  const copies = calls => [...new Set(calls.map(call => call.copy))];
  assert.equal(copies(invocations).length, 1, JSON.stringify({
    warm: copies(warm), blocks: blocks.map(block => ({ width: block.width, copies: copies(block.lanes) })),
  }));
  assert.equal(new Set(invocations.map(call => call.invocation)).size, invocations.length);
  const ids = new Set(invocations.map(call => call.invocation));
  const rows = await eventually('the actual CPU meter has reported every completed call', async () => {
    const output = await cluster.compose(['logs', '--no-color', node], { maxBuffer: 4 * 1024 * 1024 });
    const marker = '[cpu-billing-test] ';
    const events = output.split('\n').flatMap(line => {
      const at = line.indexOf(marker);
      return at < 0 ? [] : [JSON.parse(line.slice(at + marker.length))];
    }).filter(row => ids.has(row.invocationId));
    const completed = events.filter(row => row.event === 'completed');
    assert.equal(completed.length, invocations.length);
    assert.deepEqual(new Set(completed.map(row => row.invocationId)), ids);
    return events;
  }, { timeout: 10000, interval: 100 });
  const totals = new Map();
  for (const row of rows) {
    assert.ok(Number.isSafeInteger(row.chargedNs) && row.chargedNs > 0);
    const charged = (totals.get(row.invocationId) ?? 0) + row.chargedNs;
    assert.equal(charged, row.cpuUsedNs + row.gcExcludedNs, 'the meter deltas reconcile for this invocation');
    totals.set(row.invocationId, charged);
  }
  const expectedMs = [...totals.values()].reduce((total, ns) => total + ns, 0) / 1e6;
  const state = await eventually('tenant billing has consumed the same CPU charges', async () => {
    const current = await cluster.state(node);
    assert.ok(Math.abs(usage(current) - cpuBefore - expectedMs) <= 0.001,
      `tenant CPU delta ${usage(current) - cpuBefore} ms, measured charges ${expectedMs} ms`);
    return current;
  });
  const ordinary = state.processes.entries.filter(child => child.processClass === 'ordinary');
  assert.equal(ordinary.length, 1);
  const [child] = ordinary;
  assert.equal(child.generation, initial[0].generation);
  assert.equal(child.pid, initial[0].pid);
  assert.match(state.server.binarySha256, /^[a-f0-9]{64}$/);
  assert.match(child.binarySha256, /^[a-f0-9]{64}$/);
  assert.deepEqual(new Set(rows.map(row => row.pid)), new Set([child.pid]));
  const isolateIds = new Set(rows.map(row => row.isolate));
  assert.equal(isolateIds.size, 1);
  assert.ok([...isolateIds][0]);
  const resident = child.lifecycle.residentWorkers.filter(copy => copy.workerId === billingWorker);
  assert.equal(resident.length, 1);
  const billedMs = lanes => lanes.map(call => totals.get(call.invocation) / 1e6);
  const results = blocks.map(block => ({ ...block, billedMs: billedMs(block.lanes) }));
  const samples = width => results.filter(block => block.width === width).flatMap(block => block.billedMs);
  const alone = samples(1);
  const concurrent = samples(CALLS);
  const median = quantile(alone, 0.5);
  const mad = quantile(alone.map(ms => Math.abs(ms - median)), 0.5);
  const noiseMs = Math.max(0.25, 3 * mad);
  const medianDifferenceMs = Math.abs(quantile(concurrent, 0.5) - median);
  const p90DifferenceMs = Math.abs(quantile(concurrent, 0.9) - quantile(alone, 0.9));
  console.log(JSON.stringify({ event: 'stateless-cpu-billing', daemonSha256: state.server.binarySha256,
    childSha256: child.binarySha256, processId: child.processId, pid: child.pid, generation: child.generation,
    copy: resident[0].instance, cpu: { quota, period, details: cpu.trim() },
    warm, results, rows, expectedMs, tenantMs: usage(state) - cpuBefore,
    median, mad, noiseMs, medianDifferenceMs, p90DifferenceMs }));
  // The summary line above is the measurement. The assertions are the regression guard, and their bounds are
  // relative to the bill: a meter that charged a call for its neighbours would at least double it among
  // sixteen calls, while a hosted runner's own speed has drifted by 8 % between two quiet blocks of one run
  // (#353). The quiet samples' spread is reported and no longer fails the case, because that drift widens it.
  assert.ok(medianDifferenceMs <= Math.max(noiseMs, 0.1 * median),
    `alone vs concurrent median differs by ${medianDifferenceMs} ms`);
  assert.ok(p90DifferenceMs <= Math.max(2 * noiseMs, 0.2 * median),
    `alone vs concurrent p90 differs by ${p90DifferenceMs} ms`);
}
