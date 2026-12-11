import assert from 'node:assert/strict';
import { test } from 'node:test';
import { summarizeNodeStacks } from './accepting-perf.mjs';

test('node stack summary separates TIDs, clips the clock window and normalizes DSO paths', async () => {
  const lines = `coworkerd 20 1.999999999: 10 cpu-clock:
 abc ignored (/private/build/coworkerd)
coworkerd 20 2.000000000: 17 cpu-clock:
 abc CONTROL::prepare()+0x1 (/private/build/coworkerd)
 def kj::EventLoop::run() (/private/build/coworkerd)
forwarding loop 23 2.500000000: 19 cpu-clock:
 abc [unknown] ([unknown])
coworkerd 20 2.999999999: 21 cpu-clock:
 abc CONTROL::prepare()+0x1 (/private/build/coworkerd)
 def kj::EventLoop::run() (/private/build/coworkerd)
coworkerd 20 3.000000000: 100 cpu-clock:
 abc excluded (/private/build/coworkerd)`.split('\n');
  const result = await summarizeNodeStacks(lines, ['2000000000', '3000000000']);
  assert.equal(result[20].samples, 2);
  assert.equal(result[20].periodNs, 38);
  assert.equal(Object.keys(result[20].stacks).length, 1);
  assert.equal(result[23].periodNs, 19);
  const stack = JSON.parse(Object.keys(result[20].stacks)[0]);
  assert.deepEqual(stack[0], { symbol: 'CONTROL::prepare()', dso: 'coworkerd' });
  assert.ok(!JSON.stringify(result).includes('/private'));
});

test('empty and out-of-window captures cannot become successful profile results', async () => {
  await assert.rejects(summarizeNodeStacks([], ['0', '10']), /no in-window/);
  await assert.rejects(summarizeNodeStacks(['coworkerd 2 1.000000000: 9 cpu-clock:'], ['0', '10']), /no in-window/);
});
