import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { text } from 'node:stream/consumers';
import { pipeline } from 'node:stream/promises';

// The probe owns the listing, credentials and page boundaries. Only names
// go to the native parser. Keep unknown names and duplicates in place.
export async function oxKeys(binary, names, { signal } = {}) {
  signal?.throwIfAborted();
  const page = Array.from(names);
  for (const name of page) assert.ok(typeof name === 'string' && !name.includes('\0'));
  if (!page.length) return [];
  const child = spawn(binary, [], { signal, stdio: ['pipe', 'pipe', 'inherit'] });
  const [[code], output] = await Promise.all([
    once(child, 'close'), text(child.stdout),
    pipeline(page.map(name => name + '\0'), child.stdin),
  ]);
  assert.equal(code, 0, 'key parser failed');
  const rows = output.split('\n');
  assert.equal(rows.pop(), '', 'truncated key response');
  assert.equal(rows.length, page.length, 'wrong key response count');
  return page.map((key, i) => ({ key, parsed: JSON.parse(rows[i]) }));
}

function label(value) {
  assert.ok(typeof value === 'string' && value.length);
  return value;
}

function u32(value) {
  assert.ok(Number.isInteger(value) && value >= 0 && value <= 0xffffffff);
  return value;
}

function u64(value) {
  assert.ok(typeof value === 'bigint' || Number.isSafeInteger(value) ||
    (typeof value === 'string' && /^(0|[1-9][0-9]*)$/.test(value)));
  assert.ok(BigInt(value) >= 0n && BigInt(value) <= 0xffffffffffffffffn);
  return String(value);
}

function tags(partnerId, part) {
  return [partnerId == null ? '' : label(partnerId), part == null ? '' : label(part)];
}

// Bind a logical request or reserved background operation before dispatch.
// Retries keep the position and get a new F0B attempt. Distinguish parallel
// sends, pages or ranges within one attempt with a separate part tag.
export function oxPosition({ requestId, database, partnerId, part }) {
  const { namespaceId, objectId, number } = database;
  return JSON.stringify([label(requestId), label(namespaceId), label(objectId), u32(number), ...tags(partnerId, part)]);
}

export function oxShardPosition({ namespaceId, shard, generation, term, commit, partnerId, part }) {
  return JSON.stringify([label(namespaceId), u32(shard), u32(generation), u64(term), u64(commit ?? 0),
    ...tags(partnerId, part)]);
}

// Restarts replace a connection, never a case. A reissued operation
// must advance its attempt even if the old receipt was never answered.
const deliveries = new WeakMap();

// One receiver per test process connection. The transport must close the
// old receiver on disconnect. Only the operation awaiting this receipt
// pauses. There is no case-wide queue or lookup of the newest attempt.
export function oxReceiver(barriers, node) {
  label(node);
  let closed = false;
  const receipts = new Set();
  if (!deliveries.has(barriers)) deliveries.set(barriers, new Set());
  const steps = deliveries.get(barriers);
  function close() {
    closed = true;
    receipts.clear();
  }
  barriers.onCleanup(close);
  return {
    close,
    async receive({ step, receiptId, detail }) {
      if (closed || barriers.signal.aborted) return null;
      const exact = barriers.step(node, step.operation, step.position, step.attempt);
      assert.deepEqual(step, exact, 'foreign observation');
      const id = label(receiptId);
      const key = JSON.stringify(exact);
      assert.ok(!receipts.has(id) && !steps.has(key), 'repeated observation');
      receipts.add(id);
      steps.add(key);
      await barriers.reach(exact, detail);
      if (closed || barriers.signal.aborted) return null;
      return { step: exact, receiptId: id };
    },
  };
}
