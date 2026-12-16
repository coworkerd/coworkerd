// Runs only in the backend of an isolated takeover case.
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { createServer, request } from 'node:http';
import { parseListing } from './storage/bucket-fill-client.mjs';
import { requestShape } from './storage/s3-request.mjs';

async function snapshot(release) {
  const credential = JSON.parse(await readFile('/store/server.json', 'utf8'));
  async function read(key, query, missing = false) {
    const { path, headers } = requestShape('storage', 'GET', key, { credential, query });
    const response = await fetch('http://storage:8333' + path, { headers, signal: AbortSignal.timeout(5000) });
    const text = await response.text();
    if (response.status === 200 && !missing) return text;
    assert.ok(missing || key === release, 'unexpected storage error ' + key);
    assert.equal(response.status, 404, 'bucket read ' + key);
    const xml = text.trim().replace(/^<\?xml[^?]*\?>\s*/, '');
    const fields = /^<Error(?:\s+[^>]*)?>([^]*)<\/Error>$/.exec(xml)?.[1];
    assert.ok(fields && /^\s*(?:<([\w:-]+)>[^<]*<\/\1>\s*)+$/.test(fields), 'bad S3 error');
    assert.deepEqual(fields.match(/<Code>[^<]*<\/Code>/g), ['<Code>NoSuchKey</Code>']);
  }
  const marker = JSON.parse(await read('cluster/bucket'), (key, value, token) =>
    key === 'format' ? token.source : value);
  assert.equal(marker.format, '1879048193', 'expected a disposable integration bucket');
  if (release !== undefined) {
    assert.match(release, /^do\/[a-f0-9]{64}\/shards\/\d+\/epochs\/0000000000000001\.released$/);
    const body = await read(release);
    console.log(JSON.stringify(body === undefined ? null : { key: release, body }));
    return;
  }
  const { keys, truncated } = parseListing(await read('', { prefix: 'do/', 'list-type': '2' }));
  assert.ok(!truncated, 'single-object fixture exceeded a page');
  const entries = [];
  for (const key of keys.filter(key => key.includes('/epochs/'))) {
    entries.push({ key, body: await read(key) });
    if (/[0-9a-f]{16}$/.test(key)) {
      for (const suffix of ['.start', '.released']) {
        if (!keys.includes(key + suffix)) await read(key + suffix, {}, true);
      }
    }
  }
  const traffic = await (await fetch('http://127.0.0.1:8765')).json();
  assert.ok(!traffic.overflow);
  console.log(JSON.stringify({ keys, entries, traffic }));
}

function relay() {
  let seq = 0;
  let overflow = false;
  const events = [];
  for (const index of [1, 2, 3, 4]) {
    createServer((incoming, outgoing) => {
      const { headers, method, url } = incoming;
      const [path, query] = url.split('?', 2);
      const params = new URLSearchParams(query);
      const key = params.get('prefix') ?? decodeURIComponent(path.replace(/^\/coworkerd\//, ''));
      const event = { node: 'node-' + index, method: params.has('list-type') ? 'LIST' : method, key, start: ++seq };
      const keep = key.startsWith('do/');
      if (keep) {
        if (events.length < 4096) events.push(event);
        else overflow = true;
      }
      function digest(stream) {
        const hash = createHash('sha256');
        stream.on('data', part => hash.update(part));
        stream.on('end', () => { event.digest = hash.digest('hex'); });
      }
      const upstream = request({ host: 'storage', port: 8333, method, path: url, headers }, reply => {
        event.status = reply.statusCode;
        if (keep && method === 'GET') digest(reply);
        reply.on('end', () => { event.end = ++seq; });
        outgoing.writeHead(reply.statusCode, reply.headers);
        reply.pipe(outgoing);
      });
      if (keep && method === 'PUT') digest(incoming);
      upstream.on('error', () => outgoing.destroy());
      incoming.pipe(upstream);
    }).listen(8334 + index);
  }
  createServer((_, res) => res.end(JSON.stringify({ events, overflow, seq }))).listen(8765, '127.0.0.1');
}

if (process.argv[2] === 'snapshot') await snapshot(process.argv[3]);
else relay();
