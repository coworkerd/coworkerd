import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { join } from 'node:path';
import { withBarriers } from './barriers.mjs';
import { oxKeys, oxPosition } from './ox.mjs';
import { oxDrainPartner } from './ox-open.mjs';

// The caller supplies a private directory containing only the restarted
// partner's journal. list() returns the entire disposable bucket as an
// ordered array of { key, etag, size } from an independent store client.
export async function oxPartnerRestart(binary, {
  keys, list, database, requestId, directory, bucket, term, commit, attempt, retry,
}) {
  assert.ok(Number.isSafeInteger(attempt) && Number.isSafeInteger(retry) && retry > attempt);
  assert.deepEqual(await readdir(directory), ['partner-records']);
  const node = 'second';
  const instance = 'other';
  const options = { node, instance, database, requestId, directory, bucket, term, commit };
  const position = oxPosition({ database, requestId, partnerId: node });
  const journal = () => readdir(join(directory, 'partner-records'));
  const records = names => names.filter(name => name.endsWith('.record'));
  const first = await journal();
  assert.equal(records(first).length, 1);
  assert.ok(!first.includes('closed'));
  const initial = await list();
  const expected = { namespaceId: database.namespaceId, objectId: database.objectId,
    generation: 1, term: String(term) };
  const end = String(commit.number);
  async function addition(previous, key, fields) {
    const current = await list();
    assert.equal(current.length, previous.length + 1);
    assert.deepEqual(current.filter(row => row.key !== key), previous);
    const added = current.find(row => row.key === key);
    assert.ok(added?.etag && added.size > 0);
    const [result] = await oxKeys(keys, [added.key]);
    assert.deepEqual(result.parsed, { ...expected, ...fields });
    return current;
  }

  const controller = new AbortController();
  const stop = new Error('stop after partner create');
  let active, published;
  await assert.rejects(withBarriers('partner-create', async b => {
    const hint = b.hold(b.step(node, 'partner-hint-after', position, attempt));
    const log = b.hold(b.step(node, 'partner-log-after', position, attempt));
    active = oxDrainPartner(binary, b, { ...options, attempt });
    // Join even on a failed independent check while a receipt is held.
    b.onCleanup(() => active.catch(() => {}));
    const ready = await Promise.race([active, hint.reached]);
    const closed = await journal();
    assert.ok(closed.includes('closed'));
    assert.deepEqual(records(closed), records(first));
    const before = await addition(initial, ready.key, { kind: 'hint', shard: 0, commit: end, dueUnixMs: '0' });
    hint.release();
    const created = await Promise.race([active, log.reached]);
    assert.deepEqual(records(await journal()), records(first));
    published = await addition(before, created.key, { kind: 'small-log', number: 0, first: end, last: end });
    controller.abort(stop);
  }, { signal: controller.signal }), error => error === stop);
  await assert.rejects(active);
  assert.deepEqual(records(await journal()), records(first));

  await withBarriers('partner-retry', async b => {
    const gate = b.hold(b.step(node, 'partner-settled', position, retry));
    const resumed = oxDrainPartner(binary, b, { ...options, attempt: retry });
    b.onCleanup(() => resumed.catch(() => {}));
    const answer = await Promise.race([resumed, gate.reached]);
    assert.equal(answer.postChecksum, commit.postChecksum);
    const done = await journal();
    assert.ok(done.includes('closed'));
    assert.deepEqual(records(done), []);
    assert.deepEqual(await list(), published);
    gate.release();
    await resumed;
  });
}
