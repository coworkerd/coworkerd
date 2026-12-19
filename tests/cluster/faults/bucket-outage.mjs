import assert from 'node:assert/strict';

// One controller per disposable bucket. Wrap the store operation, not the
// client retry loop. A missing reply closes the fixture connection in both
// cases: only the independent trace says whether storage saw the request.
export function bucketOutage(barriers) {
  const cuts = { read: 0, write: 0 };
  let mode = 'connected';
  let change = 0;

  function set(next) {
    barriers.signal.throwIfAborted();
    assert.ok(['connected', 'read', 'write', 'both'].includes(next), 'unknown bucket fault');
    assert.notEqual(next, mode, 'bucket mode unchanged');
    mode = next;
    ++change;
    for (const side of ['read', 'write']) {
      if (mode === side || mode === 'both') cuts[side] = change;
    }
    barriers.observe(barriers.step('storage', 'mode', change, 1), { mode });
  }

  // Use a logical position, never the request URL. Keep bytes and headers
  // on the wire. The shared barrier holds the result *after* the operation.
  async function request(step, perform) {
    barriers.signal.throwIfAborted();
    const { operation } = step;
    const read = ['GET', 'HEAD', 'LIST'].includes(operation);
    assert.ok(read || ['PUT', 'POST', 'DELETE'].includes(operation), 'unknown bucket operation');
    const side = read ? 'read' : 'write';
    const blocked = mode === side || mode === 'both';
    barriers.observe(step, { mode, change, outcome: blocked ? 'refused' : 'sent' });
    if (blocked) return;

    const start = change;
    let reply;
    const complete = async () => {
      reply = await perform();
      return { status: reply.status };
    };
    if (read) await barriers.reach(step, await complete());
    else await barriers.afterWrite(step, complete);
    barriers.signal.throwIfAborted();

    // A cut and restoration can both occur while this response is held.
    // A cut of the opposite direction leaves this response deliverable.
    const lost = cuts[side] > start;
    barriers.observe(step, { mode, change, outcome: lost ? 'lost' : 'returned' });
    if (!lost) return reply;
  }

  return { set, request };
}
