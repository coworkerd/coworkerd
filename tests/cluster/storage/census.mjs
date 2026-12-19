// Runs inside one Compose project. Preserve the original signed host, path
// and body. Keep only keys and case names, never request headers or bodies.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createServer, request } from 'node:http';
import { pathToFileURL } from 'node:url';
import { parseListing } from './bucket-fill-client.mjs';
import { requestShape } from './s3-request.mjs';

// Capture the case at request arrival, even if the response comes back
// during another case. A failed conditional create or a part is not a key.
export function recorder(firstCase, store = { host: 'store', port: 8333 }) {
  const writes = new Map();
  const pending = new Set();
  let active = firstCase;
  const relay = createServer((incoming, outgoing) => {
    const { method, url, headers } = incoming;
    const name = active;
    const [path, query] = url.split('?', 2);
    const upload = new URLSearchParams(query).has('uploadId');
    const create = path.startsWith('/coworkerd/') && path !== '/coworkerd/' &&
      ((method === 'PUT' && !upload) || (method === 'POST' && upload));
    const upstream = request({ ...store, method, headers, path: url }, reply => {
      const accepted = () => {
        const key = decodeURIComponent(path.slice('/coworkerd/'.length));
        if (!writes.has(key)) writes.set(key, new Set());
        writes.get(key).add(name);
      };
      if (create && reply.statusCode >= 200 && reply.statusCode < 300) {
        if (upload) {
          // S3 can return an XML error after sending 200 for completion.
          let xml = '';
          reply.on('data', chunk => { xml += chunk; });
          reply.on('end', () => {
            if (xml.includes('</CompleteMultipartUploadResult>')) accepted();
          });
        } else accepted();
      }
      outgoing.writeHead(reply.statusCode, reply.headers);
      reply.on('error', () => outgoing.destroy());
      // Finish observing a write even when a fault drops the client reply.
      outgoing.on('close', () => reply.resume());
      if (outgoing.destroyed) reply.resume();
      else reply.pipe(outgoing);
    });
    if (create) {
      const done = new Promise(resolve => upstream.once('close', resolve));
      pending.add(done);
      done.then(() => pending.delete(done));
    }
    upstream.on('error', () => outgoing.destroy());
    incoming.on('error', () => upstream.destroy());
    incoming.pipe(upstream);
  });
  return {
    relay,
    select(name) { active = name; },
    async finish() {
      await new Promise(resolve => relay.close(resolve));
      await Promise.all(pending);
      return [...writes].map(([key, names]) => [key, [...names]]);
    },
  };
}

function serve() {
  const recording = recorder(process.env.FIRST_CASE);
  recording.relay.listen(8333);
  createServer(async (request, response) => {
    if (request.url === '/finish') response.end(JSON.stringify(await recording.finish()));
    else {
      recording.select(request.url.slice(1));
      response.end('ok');
    }
  }).listen(9000, '127.0.0.1');
}

async function list() {
  const credential = JSON.parse(await readFile('/fixture/deploy.json', 'utf8'));
  return listPages(async query => {
    const { path, headers } = requestShape('store', 'GET', '', { credential, query });
    const response = await fetch('http://store:8333' + path, { headers, signal: AbortSignal.timeout(10000) });
    assert.equal(response.status, 200, 'bucket census listing');
    return response.text();
  });
}

export async function listPages(getPage) {
  const keys = [];
  const tokens = new Set();
  const query = { 'list-type': '2' };
  for (;;) {
    const xml = await getPage(query);
    assert.match(xml, /<IsTruncated>(true|false)<\/IsTruncated>/);
    const page = parseListing(xml);
    keys.push(...page.keys);
    if (!page.truncated) return keys;
    assert.ok(page.token && !tokens.has(page.token), 'missing or repeated continuation token');
    tokens.add(page.token);
    query['continuation-token'] = page.token;
  }
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) {
  if (process.argv[2] === 'serve') serve();
  else await control();
}

async function control() {
  const result = await fetch('http://127.0.0.1:9000/' + process.argv[2]);
  if (process.argv[2] === 'finish') console.log(JSON.stringify({ writes: await result.json(), final: await list() }));
  else assert.equal(await result.text(), 'ok');
}
