import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { text } from 'node:stream/consumers';
import { once } from 'node:events';
import test from 'node:test';
import { checkRetry } from './ownership-replies.case.mjs';
import { ownershipRelay } from './ownership-relay.mjs';

async function serve(t, handle) {
  const server = createServer(handle).listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  return server.address().port;
}

for (const [rule, suffix, fault] of [['T4', '', 'late'], ['T4', '', 'lost'], ['E5', '.end', 'lost']]) {
  test(rule + ': relay loses a create reply ' + fault + ' and preserves the signed target and bytes', async t => {
    const key = 'do/' + 'a'.repeat(64) + '/shards/4/terms/00000001' + suffix;
    const path = '/coworkerd/' + key + '?part=one';
    const body = '{"term":1}';
    const received = [];
    const host = '127.0.0.1';
    const port = await serve(t, async (req, res) => {
      assert.equal(req.url, path);
      if (req.method === 'PUT') {
        assert.equal(req.headers['if-none-match'], '*');
        received.push(await text(req));
        res.writeHead(received.length === 1 ? 200 : 412).end();
      } else res.writeHead(received.length ? 200 : 404).end(received[0]);
    });
    const relay = ownershipRelay({ host, port });
    const control = 'http://' + host + ':' + await serve(t, relay.control);
    const endpoint = 'http://' + host + ':' + await serve(t, relay.listener('a')) + path;
    const arm = await fetch(control + '/?' + new URLSearchParams({ key, fault }), { method: 'POST' });
    assert.equal(arm.status, 204);
    const put = () => fetch(endpoint, { method: 'PUT', headers: { 'if-none-match': '*' }, body });
    await assert.rejects(put(), /fetch failed/);
    if (fault === 'late') {
      assert.equal((await fetch(endpoint)).status, 404);
      assert.equal((await put()).status, 412);
    }
    assert.equal(await (await fetch(endpoint)).text(), body);
    assert.deepEqual(received, fault === 'late' ? [body, body] : [body]);
    const traffic = await (await fetch(control)).json();
    const check = () => checkRetry({ traffic, entries: [{ key, body }] }, key, 'a', fault);
    check();
    const last = traffic.events.pop();
    assert.throws(check, /read back/);
    traffic.events.push(last);
    traffic.events.filter(e => e.method === 'PUT').at(-1).digest = 'different';
    assert.throws(check, /changed proposal/);
  });
}

test('I3: omit one end from LIST only and restore the original page', async t => {
  const host = '127.0.0.1';
  const prefix = 'do/' + 'b'.repeat(64) + '/shards/3/terms/';
  const end = prefix + '00000001.end';
  const names = [prefix + '00000001', end, prefix + '00000002'];
  const page = keys => '<ListBucketResult><KeyCount>' + keys.length + '</KeyCount>' +
    keys.map(key => '<Contents><Key>' + encodeURIComponent(key) + '</Key></Contents>').join('') +
    '<NextContinuationToken>opaque</NextContinuationToken></ListBucketResult>';
  const port = await serve(t, (req, res) => res.end(req.url.includes('?') ? page(names) : 'mark'));
  const relay = ownershipRelay({ host, port });
  const control = 'http://' + host + ':' + await serve(t, relay.control);
  const arm = fault => fetch(control + '/?' + new URLSearchParams({ key: end, fault }), { method: 'POST' });
  const endpoint = 'http://' + host + ':' + await serve(t, relay.listener('b')) + '/coworkerd/';
  const list = async (suffix = '') =>
    (await fetch(endpoint + '?list-type=2&prefix=' + encodeURIComponent(prefix) + suffix)).text();
  assert.equal((await arm('omit')).status, 204);
  assert.equal(await list(), page([names[0], names[2]]));
  assert.equal(await (await fetch(endpoint + end)).text(), 'mark');
  assert.equal((await arm('restore')).status, 204);
  assert.equal(await list(), page(names));
  assert.equal(await list('&start-after=' + encodeURIComponent(end)), page(names));
  const { events } = await (await fetch(control)).json();
  assert.deepEqual(events.map(e => e.omitted), [end, undefined, undefined, undefined]);
  assert.equal(events.at(-1).after, end);
});

const term = 'shards/3/terms/00000001';
const facet = 'objects/' + 'a'.repeat(64) + '/facets/00000001.deleted';
for (const [suffix, fault] of [[term, 'absent'], [term, 'landed'], [facet, 'landed']]) {
  const name = suffix === facet ? 'permanent facet mark' : 'R1 term';
  test('prevent read-back until restart with the ' + name + ' ' + fault, async t => {
    const host = '127.0.0.1';
    const key = 'do/' + 'b'.repeat(64) + '/' + suffix;
    let value;
    const port = await serve(t, async (req, res) => {
      if (req.method === 'PUT') value = await text(req);
      res.writeHead(value ? 200 : 404).end(value);
    });
    const relay = ownershipRelay({ host, port });
    const control = 'http://' + host + ':' + await serve(t, relay.control);
    const arm = fault => fetch(control + '/?' + new URLSearchParams({ key, fault }), { method: 'POST' });
    const endpoint = 'http://' + host + ':' + await serve(t, relay.listener('b')) + '/coworkerd/' + key;
    assert.equal((await arm(fault)).status, 204);
    t.after(() => arm('resume').catch(() => {}));
    const seen = async field => {
      for (let n = 0; n < 100; ++n) {
        const trace = await (await fetch(control)).json();
        if (trace.events.some(e => e[field])) return;
      }
      assert.fail('R1: no ' + field);
    };
    const held = assert.rejects(fetch(endpoint, { method: 'PUT', body: 'old' }), /fetch failed/);
    await seen('held');
    const read = assert.rejects(fetch(endpoint), /fetch failed/);
    await seen('blocked');
    assert.equal(value, fault === 'landed' ? 'old' : undefined);
    assert.equal((await arm('resume')).status, 204);
    await Promise.all([held, read]);
    assert.equal((await fetch(endpoint)).status, fault === 'landed' ? 200 : 404);
  });
}
