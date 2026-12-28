import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { frozenStore } from './frozen-store.mjs';

async function listen(t, handler) {
  const server = createServer(handler).listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => { server.closeAllConnections(); server.close(); });
  return server.address().port;
}

async function fixture(t) {
  const stored = [];
  const storage = await listen(t, async (req, res) => {
    let body = '';
    for await (const part of req) body += part;
    stored.push(`${req.method} ${req.url} ${body}`);
    res.end('kept');
  });
  const store = frozenStore({ host: '127.0.0.1', port: storage });
  const control = 'http://127.0.0.1:' + await listen(t, store.control);
  return {
    stored,
    node: 'http://127.0.0.1:' + await listen(t, store.listener('node-1')) + '/coworkerd/',
    tell: async path => (await fetch(control + path)).json(),
  };
}

test('a frozen store takes requests, answers none and serves them after the release', async t => {
  const { node, stored, tell } = await fixture(t);
  assert.equal(await (await fetch(node + 'before')).text(), 'kept');
  await tell('/freeze');
  let answered = false;
  const held = fetch(node + 'held').then(reply => { answered = true; return reply.text(); });
  await assert.rejects(fetch(node + 'lost', { method: 'PUT', body: 'late', signal: AbortSignal.timeout(100) }));
  await delay(100);
  assert.equal(answered, false);
  assert.deepEqual(stored, ['GET /coworkerd/before ']);
  const waiting = (await tell('/events')).events.filter(event => !event.end);
  assert.deepEqual(waiting.map(event => event.key), ['held', 'lost']);
  await tell('/release');
  assert.equal(await held, 'kept');
  for (let i = 0; stored.length < 3 && i < 100; ++i) await delay(10);
  assert.ok(stored.includes('PUT /coworkerd/lost late'), 'a write whose client left still lands');
});

test('the store stands still from the request that was named, and that one is held', async t => {
  const { node, stored, tell } = await fixture(t);
  const reached = tell('/freeze?node=node-1&method=LIST&key=^members/$');
  await delay(50);
  await (await fetch(node + 'members/node-1/0000000001')).text();
  const listing = fetch(node + '?list-type=2&prefix=members%2F');
  const { at } = await reached;
  const { events } = await tell('/events');
  assert.equal(events.at(-1).key, 'members/');
  assert.equal(events.at(-1).end, undefined);
  assert.ok(at >= events.at(-1).start);
  assert.equal(stored.length, 1);
  await tell('/release');
  assert.equal((await listing).status, 200);
});

test('a delayed answer ends after a call that did not wait for it', async t => {
  const { node, tell } = await fixture(t);
  await tell('/delay?ms=150');
  await (await fetch(node + 'slow')).text();
  const [event] = (await tell('/events')).events;
  assert.ok(event.end - event.start >= 145);
});
