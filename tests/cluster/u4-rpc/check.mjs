import assert from 'node:assert/strict';

export const count = 1000;
export const expected = seq => ({ seq, value: 'item-' + (seq ** 2 + 17) });

// Peer RPC exposes the lease code on the exception, but its dispatch
// evidence can be confined to the structured refusal in the message.
// A remote application error spelling that code is not a lease refusal.
export function beforeDispatch(reply) {
  if (reply.ok) return false;
  const { code, message, remote, dispatched } = reply.error;
  if (remote === true) return false;
  if (dispatched === false) return true;
  const prefix = 'LEASE_EXPIRED: ';
  if (code !== 'LEASE_EXPIRED' || !message?.startsWith(prefix)) return false;
  const detail = JSON.parse(message.slice(prefix.length));
  return detail.code === code && detail.status === 503 && detail.dispatched === false &&
    detail.error === 'execution rejected before start';
}

export function checkContents({ operations, calls, rows }, token, attempts) {
  assert.deepEqual(operations, [{ token, marker: 'submitted-' + token }], 'logical operation');
  assert.equal(rows.length, count, 'facet row count');
  for (const [i, row] of rows.entries()) assert.deepEqual(row, expected(i + 1), 'facet row ' + (i + 1));
  // A request refused before dispatch cannot have reached the root SQL write.
  const dispatched = attempts.filter(a => !beforeDispatch(a.reply));
  assert.deepEqual(calls, dispatched.map(({ attempt }, i) => ({ id: i + 1, token, attempt })),
    'root must contain each dispatched attempt once, in order');
  assert.ok(calls.length >= 2, 'missing the first write before the slow facet was refused');
}

export function passes(reads) {
  const result = {};
  for (const method of ['HEAD', 'GET']) {
    const rows = reads.filter(r => r.method === method);
    const counts = new Uint32Array(count);
    const durations = [];
    let ordered = true;
    for (const [i, row] of rows.entries()) {
      assert.ok(row.seq >= 1 && row.seq <= count);
      assert.equal(row.status, method === 'HEAD' ? 200 : 206);
      assert.ok(row.end >= row.start, 'incomplete read');
      ++counts[row.seq - 1];
      if (row.seq !== (i % count) + 1) ordered = false;
      if ((i + 1) % count === 0) durations.push(row.end - rows[i + 1 - count].start);
    }
    const full = Math.min(...counts);
    result[method] = { files: counts.filter(Boolean).length, requests: rows.length,
      full, extra: rows.length - full * count, ordered, durationsMs: ordered ? durations : [] };
  }
  return result;
}
