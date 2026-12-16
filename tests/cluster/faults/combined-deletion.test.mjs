import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { text } from 'node:stream/consumers';
import test from 'node:test';
import { checkLateCreate, lateRefusal } from './combined-deletion.case.mjs';
import { delayedCreate } from './combined-relay.mjs';
import { keys } from './first-smoke-relay.mjs';

async function listen(server, t) {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  return 'http://127.0.0.1:' + server.address().port;
}

test('the competing create reaches storage first and does not release the held request', async t => {
  const writes = [];
  const store = createServer(async (req, res) => {
    if (req.method === 'PUT') writes.push([req.url, await text(req)]);
    res.end('<IsTruncated>false</IsTruncated>');
  });
  await listen(store, t);
  const { proxy, control } = delayedCreate('127.0.0.1', store.address().port);
  const api = await listen(proxy, t);
  const local = await listen(control, t);
  const command = async path => (await fetch(local + '/' + path)).json();
  const write = async (key, body) => {
    const reply = await fetch(api + '/coworkerd/' + key, { method: 'PUT', body,
      headers: { 'if-none-match': '*' }, signal: AbortSignal.timeout(5000) });
    assert.equal(reply.status, 200);
    await reply.text();
  };
  const id = 'a'.repeat(64);
  const registration = 'namespaces/' + id;
  await write(registration, 'registered');
  const { key } = await command('arm/3');
  assert.equal(key, keys.manifest('3'));
  const first = write(key, 'edit');
  assert.deepEqual(await command('held'), { key, conditional: true });
  await write(key, 'deleting');
  await write(registration + '.deleted', 'namespace');
  await write(keys.deleted, 'permanent');
  assert.deepEqual(writes.map(([, body]) => body), ['registered', 'deleting', 'namespace', 'permanent']);
  const { order } = await command('release');
  await first;
  assert.deepEqual(writes.at(-1), ['/coworkerd/' + key, 'edit']);
  const query = new URLSearchParams({ prefix: keys.manifests, 'start-after': key });
  await (await fetch(api + '/coworkerd?' + query)).text();
  await (await fetch(api + '/coworkerd/' + keys.deleted)).text();
  const { events } = await command('trace');
  const check = rows => checkLateCreate({ events: rows }, order, key, [id]);
  check(events);
  assert.throws(() => check(events.slice(0, -1)), /final tenant mark/);
  assert.throws(() => check(events.filter(e => e.key !== registration)), /registration/);
  assert.throws(() => check(events.filter(e => e.key !== keys.deleted)), /permanent tenant mark/);
  assert.throws(() => check(events.filter(e => e.key !== key || e.start <= order)), /actually land/);
  assert.throws(() => check(events.filter(e => e.method !== 'LIST')), /successor scan/);
  for (const target of [keys.current, keys.position('a'.repeat(16), '1')]) {
    await write(target, 'late publication');
    const late = (await command('trace')).events.at(-1);
    assert.throws(() => check([...events, late]), /publication after/);
  }
});

test('the losing writer must refuse the edit with a known outcome', () => {
  const reply = (status, code) => lateRefusal({ status, text: JSON.stringify({ code }) });
  assert.equal(reply(409, 'CONFLICT'), 'CONFLICT');
  assert.equal(reply(503, 'STORAGE_UNAVAILABLE'), 'STORAGE_UNAVAILABLE');
  assert.throws(() => reply(503, 'DEPLOYMENT_OUTCOME_UNKNOWN'));
  assert.throws(() => reply(200, 'CONFLICT'));
});
