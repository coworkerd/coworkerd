// Mounted in the isolated storage relay. Its control port is loopback only.
// Forward signed headers and the original target unchanged. Never record them.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createServer, request } from 'node:http';
import { buffer, text } from 'node:stream/consumers';
import { requestShape } from '../storage/s3-request.mjs';

const operation = process.argv[2];
const prefix = /^do\/[a-f0-9]{64}\/objects\/[a-f0-9]{64}\/00000000\//;
if (operation === 'probe') {
  const directory = process.argv[3];
  assert.equal(directory.match(prefix)?.[0], directory);
  const credential = JSON.parse(await readFile('/fixture/server.json'));
  async function get(key, query, etag) {
    const shape = requestShape('storage', 'GET', key, { credential, query });
    if (etag) shape.headers['if-match'] = etag;
    const response = await new Promise((resolve, reject) => {
      request({ ...shape, host: 'storage', port: 8333, signal: AbortSignal.timeout(5000) }, resolve)
        .on('error', reject).end();
    });
    assert.equal(response.statusCode, 200, 'fixture GET');
    if (etag) assert.equal(response.headers.etag, etag);
    return response;
  }
  const list = await text(await get('', { 'list-type': '2', prefix: directory, 'max-keys': '32' }));
  assert.match(list, /<IsTruncated>false<\/IsTruncated>/);
  const files = [];
  for (const [, entry] of list.matchAll(/<Contents>(.*?)<\/Contents>/gs)) {
    const key = entry.match(/<Key>([^<]+)<\/Key>/)?.[1];
    const etag = entry.match(/<ETag>([^<]+)<\/ETag>/)?.[1].replaceAll(/&quot;|&#34;/g, '"');
    const size = Number(entry.match(/<Size>(\d+)<\/Size>/)?.[1]);
    assert.ok(key?.startsWith(directory) && etag && size <= 256 * 1024);
    const file = { key, etag, size };
    if (key.endsWith('.ltx')) {
      const bytes = await buffer(await get(key, {}, etag));
      assert.equal(bytes.length, size);
      file.body = bytes.toString('base64');
    }
    files.push(file);
  }
  assert.equal(files.length, Number(list.match(/<KeyCount>(\d+)<\/KeyCount>/)?.[1]));
  console.log(JSON.stringify(files));
} else if (operation) {
  const reply = await fetch('http://127.0.0.1:8765/' + operation, { signal: AbortSignal.timeout(30_000) });
  assert.equal(reply.status, 200);
  console.log(await reply.text());
} else {
  const before = Promise.withResolvers(), after = Promise.withResolvers();
  const forward = Promise.withResolvers(), finish = Promise.withResolvers();
  let creates = 0;
  createServer(async (req, res) => {
    switch (req.url) {
      case '/before': return res.end(JSON.stringify(await before.promise));
      case '/after': return res.end(JSON.stringify(await after.promise));
      case '/forward': forward.resolve(); break;
      case '/finish': finish.resolve(); return res.end(JSON.stringify({ creates }));
      case '/close': forward.resolve(); finish.resolve(); break;
      default: res.statusCode = 404;
    }
    res.end('{}');
  }).listen(8765, '127.0.0.1');

  createServer(async (incoming, outgoing) => {
    const { method, url, headers } = incoming;
    const path = decodeURIComponent(url.split('?')[0].replace(/^\/coworkerd\//, ''));
    const hold = method === 'PUT' && prefix.test(path) && path.includes('/log0-');
    if (hold) {
      creates++;
      before.resolve({ key: path, conditional: headers['if-none-match'] === '*' });
      await forward.promise;
    }
    const upstream = request({ host: 'storage', port: 8333, method, path: url, headers }, async reply => {
      reply.on('error', () => outgoing.destroy());
      if (hold) {
        after.resolve({ key: path, status: reply.statusCode });
        await finish.promise;
      }
      outgoing.writeHead(reply.statusCode, reply.headers);
      reply.pipe(outgoing);
    });
    upstream.on('error', () => outgoing.destroy());
    incoming.on('error', () => upstream.destroy());
    outgoing.on('close', () => { if (!outgoing.writableFinished) upstream.destroy(); });
    incoming.pipe(upstream);
  }).listen(8335);
}
