import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { measuredEntrypoint, rate, StoreRates } from './store-rate.mjs';

test('only enable metrics on store loopback in the private copy', () => {
  const entry = readFileSync(new URL('../../../docker/storage-entrypoint.sh', import.meta.url), 'utf8');
  const measured = measuredEntrypoint(entry);
  assert.equal(measured.replace('-metricsIp=127.0.0.1 -metricsPort=9327 ', ''), entry);
  assert.throws(() => measuredEntrypoint(entry + entry));
  assert.throws(() => measuredEntrypoint(''));
});

test('counter resets, a different store or zero elapsed time do not produce rates', () => {
  const first = { started: 12, time: 40, total: 5 };
  const next = { started: 12, time: 42, total: 15 };
  assert.equal(rate(first, next).reqPerSec, 5);
  assert.throws(() => rate(first, { ...next, started: 15 }));
  assert.throws(() => rate(first, { ...next, total: 1 }));
  assert.throws(() => rate(first, first));
});

test('use actual elapsed seconds, retain the busiest interval and reject missing coverage', t => {
  const dir = mkdtempSync(join(tmpdir(), 'u1-rate-'));
  t.after(() => rmSync(dir, { recursive: true }));
  const file = join(dir, 'rates');
  const rates = new StoreRates(file, () => {});
  const now = Date.now();
  assert.throws(() => rates.start('other_storage'));
  assert.throws(() => rates.add('bad'));
  rates.add('1.234e+09 9.000 10', now - 31000);
  assert.throws(() => rates.recent(now - 32000));
  rates.add('1.234e+09 10.250 35', now - 29750);
  for (let i = 1; i <= 29; ++i) rates.add('1.234e+09 ' + (10.25 + i) + ' ' + (35 + i), now - 29750 + i * 1000);
  assert.equal(rates.recent(now - 30000).reqPerSec, 1);
  assert.equal(rates.peak.reqPerSec, 20);
  assert.equal(rates.peak.seconds, 1.25);
  assert.throws(() => rates.recent(now - 10000));
  assert.equal(readFileSync(file, 'utf8').trim().split('\n').length, 31);
});

test('a quiet baseline pairs the sampled store rate with held counts in node order', async t => {
  const dir = mkdtempSync(join(tmpdir(), 'u1-rate-'));
  t.after(() => rmSync(dir, { recursive: true }));
  const events = [];
  const rates = new StoreRates(join(dir, 'samples'), (phase, row) => events.push({ phase, row }));
  const cluster = {
    nodes: ['node-1', 'node-2', 'node-3'],
    async state(node) {
      return { durableShards: { held: { count: [0, 2, 1][this.nodes.indexOf(node)] } } };
    },
  };
  t.mock.timers.enable({ apis: ['Date'], now: 1000 });
  await rates.quiet(cluster, 'before-arm', async ms => {
    assert.equal(ms, 30000);
    for (let i = 1; i <= 30; ++i) {
      t.mock.timers.tick(1000);
      rates.add('10 ' + i + ' ' + (5 * i));
    }
  });
  assert.equal(events[0].phase, 'store-quiet');
  assert.equal(events[0].row.phase, 'before-arm');
  assert.deepEqual(events[0].row.held, [0, 2, 1]);
  assert.equal(events[0].row.baseline.reqPerSec, 5);
  assert.equal(events[0].row.baseline.seconds, 29);
  rates.error = new Error('interrupted');
  assert.throws(() => rates.recent(1000), /interrupted/);
  assert.throws(() => rates.finish(), /interrupted/);
});
