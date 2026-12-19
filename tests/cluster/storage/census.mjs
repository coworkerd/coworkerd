// Runs inside one Compose project. Preserve the original signed host, path
// and body. Keep only keys and case names, never request headers or bodies.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createServer, request } from 'node:http';
import { parseListing } from './bucket-fill-client.mjs';
import { requestShape } from './s3-request.mjs';

function serve() {
  const writes = new Map();
  let active = process.env.FIRST_CASE;
  const relay = createServer((incoming, outgoing) => {
    const { method, url, headers } = incoming;
    const name = active;
    const upstream = request({ host: 'store', port: 8333, method, headers, path: url }, reply => {
      const [path, query] = url.split('?', 2);
      const params = new URLSearchParams(query);
      if (reply.statusCode >= 200 && reply.statusCode < 300 && path.startsWith('/coworkerd/') &&
          path !== '/coworkerd/' && ((method === 'PUT' && !params.has('uploadId')) ||
          (method === 'POST' && params.has('uploadId')))) {
        const key = decodeURIComponent(path.slice('/coworkerd/'.length));
        if (!writes.has(key)) writes.set(key, new Set());
        writes.get(key).add(name);
      }
      outgoing.writeHead(reply.statusCode, reply.headers);
      reply.on('error', () => outgoing.destroy());
      reply.pipe(outgoing);
    });
    upstream.on('error', () => outgoing.destroy());
    incoming.on('error', () => upstream.destroy());
    incoming.pipe(upstream);
  });
  relay.listen(8333);
  createServer((request, response) => {
    if (request.url === '/finish') {
      relay.close(() => response.end(JSON.stringify([...writes].map(([key, names]) => [key, [...names]]))));
    } else {
      active = request.url.slice(1);
      response.end('ok');
    }
  }).listen(9000, '127.0.0.1');
}

async function list() {
  const credential = JSON.parse(await readFile('/fixture/deploy.json', 'utf8'));
  const keys = [];
  const tokens = new Set();
  const query = { 'list-type': '2' };
  for (;;) {
    const { path, headers } = requestShape('store', 'GET', '', { credential, query });
    const response = await fetch('http://store:8333' + path, { headers, signal: AbortSignal.timeout(10000) });
    assert.equal(response.status, 200, 'bucket census listing');
    const xml = await response.text();
    assert.match(xml, /<IsTruncated>(true|false)<\/IsTruncated>/);
    const page = parseListing(xml);
    keys.push(...page.keys);
    if (!page.truncated) return keys;
    assert.ok(page.token && !tokens.has(page.token), 'missing or repeated continuation token');
    tokens.add(page.token);
    query['continuation-token'] = page.token;
  }
}

if (process.argv[2] === 'serve') serve();
else {
  const result = await fetch('http://127.0.0.1:9000/' + process.argv[2]);
  if (process.argv[2] === 'finish') console.log(JSON.stringify({ writes: await result.json(), final: await list() }));
  else assert.equal(await result.text(), 'ok');
}
