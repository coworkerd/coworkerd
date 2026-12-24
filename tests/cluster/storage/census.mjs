// Runs inside one Compose project. Preserve the original signed host, path
// and body. Record only object names, writer roles and active cases.
import assert from 'node:assert/strict';
import { readdir, readFile } from 'node:fs/promises';
import { createServer, request } from 'node:http';
import { pathToFileURL } from 'node:url';
import { parseListing } from './bucket-fill-client.mjs';
import { requestShape } from './s3-request.mjs';

// Capture the case at request arrival, even if the response comes back
// during another case. A failed conditional create or a part is not a key.
export function recorder(firstCase, store = { host: 'store', port: 8333 }, identities = new Map()) {
  const writes = new Map();
  const pending = new Set();
  let active = firstCase;
  // Only the two multipart fixtures pause a successful first part. The
  // original S3 request and stored bytes reach the backend unchanged.
  const slow = firstCase === 'publication-slow-part';
  const interrupt = firstCase === 'publication-interrupt' || slow;
  const fault = { part: null, lists: 0, agedLists: 0, deletes: 0 };
  let held, releaseLookup;
  let advance = false;
  const relay = createServer((incoming, outgoing) => {
    const { method, url, headers } = incoming;
    const name = active;
    const [path, query] = url.split('?', 2);
    const upload = new URLSearchParams(query).has('uploadId');
    const create = path.startsWith('/coworkerd/') && path !== '/coworkerd/' &&
      ((method === 'PUT' && !upload) || (method === 'POST' && upload));
    const fixture = headers['x-census-fixture'];
    delete headers['x-census-fixture'];
    if (interrupt && method === 'DELETE' && path.includes('/objects/')) ++fault.deletes;
    const upstream = request({ ...store, method, headers, path: url }, reply => {
      // Keep verification of the first publication in flight across the
      // next WAL receipt. Release it once the second log reaches storage.
      if (slow && path.includes('/log0-') && (reply.statusCode === 200 || reply.statusCode === 206)) {
        if (method === 'GET' && !fault.lookup) {
          fault.lookup = path;
          reply.on('error', () => outgoing.destroy());
          const deadline = setTimeout(() => releaseLookup(false), 10000);
          releaseLookup = overlapped => {
            clearTimeout(deadline);
            releaseLookup = undefined;
            fault.overlapped = overlapped;
            if (outgoing.destroyed) return reply.resume();
            outgoing.writeHead(reply.statusCode, reply.headers);
            reply.pipe(outgoing);
          };
          return;
        }
        if (method === 'PUT' && path !== fault.lookup) releaseLookup?.(true);
      }
      if (interrupt && reply.statusCode === 200) {
        const params = new URLSearchParams(query);
        if (!fault.part && method === 'PUT' && path.includes('/snapshot-') &&
            params.get('partNumber') === '1' && upload) {
          fault.part = { key: decodeURIComponent(path.slice('/coworkerd/'.length)),
            id: params.get('uploadId'), bytes: Number(headers['content-length']) };
          if (slow) {
            const start = performance.now();
            reply.on('error', () => outgoing.destroy());
            const pause = setTimeout(() => {
              fault.delayMs = performance.now() - start;
              outgoing.writeHead(reply.statusCode, reply.headers);
              reply.pipe(outgoing);
            }, 6500);
            outgoing.on('close', () => { clearTimeout(pause); reply.resume(); });
            return;
          }
          held = outgoing;
          outgoing.on('close', () => { held = undefined; });
          reply.resume();
          return;
        }
        if (advance && method === 'GET' && params.has('uploads') &&
            fault.part.key.startsWith(params.get('prefix'))) {
          // Date is also an input to the lease clock. Backdate only the
          // matching upload's Initiated time and preserve every other field.
          ++fault.lists;
          let xml = '';
          reply.setEncoding('utf8');
          reply.on('data', chunk => { xml += chunk; });
          reply.on('error', () => outgoing.destroy());
          reply.on('end', () => {
            const aged = xml.replace(/<Upload>[\s\S]*?<\/Upload>/g, entry => {
              if (!entry.includes('<Key>' + fault.part.key + '</Key>') ||
                  !entry.includes('<UploadId>' + fault.part.id + '</UploadId>')) return entry;
              return entry.replace(/<Initiated>([^<]+)<\/Initiated>/, (field, start) => {
                ++fault.agedLists;
                return '<Initiated>' + new Date(Date.parse(start) - 25 * 3600000).toISOString() + '</Initiated>';
              });
            });
            const headers = { ...reply.headers, 'content-length': Buffer.byteLength(aged) };
            delete headers['transfer-encoding'];
            outgoing.writeHead(reply.statusCode, headers);
            outgoing.end(aged);
          });
          return;
        }
      }
      const accepted = () => {
        const key = decodeURIComponent(path.slice('/coworkerd/'.length));
        const access = /^AWS4-HMAC-SHA256 Credential=([^/]+)\//.exec(headers.authorization)?.[1];
        const writer = fixture ? 'fixture' : identities.get(access) ?? 'fixture';
        if (!writes.has(key)) writes.set(key, {});
        const byWriter = writes.get(key);
        (byWriter[writer] ??= new Set()).add(name);
      };
      if (create && reply.statusCode >= 200 && reply.statusCode < 300) {
        if (upload) {
          // S3 can return an XML error after sending 200 for completion.
          let xml = '';
          reply.on('data', chunk => { xml += chunk; });
          reply.on('end', () => {
            if (xml.includes('</CompleteMultipartUploadResult>')) {
              if (slow && fault.part?.key === decodeURIComponent(path.slice('/coworkerd/'.length))) {
                fault.completed = new URLSearchParams(query).get('uploadId');
              }
              accepted();
            }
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
    snapshotState(age) {
      assert.ok(interrupt);
      if (age) {
        assert.ok(fault.part);
        advance = true;
      }
      return fault;
    },
    async finish() {
      releaseLookup?.(false);
      held?.destroy();
      await new Promise(resolve => relay.close(resolve));
      await Promise.all(pending);
      return [...writes].map(([key, writers]) => [key,
        Object.fromEntries(Object.entries(writers).map(([role, names]) => [role, [...names]]))]);
    },
  };
}

async function credential(file) {
  // JSON parse errors can include part of the input.
  try {
    const value = JSON.parse(await readFile(file, 'utf8'));
    if (value.accessKey && value.secretKey) return value;
  } catch {}
  throw new Error('Cannot read census identity');
}

async function serve() {
  const identities = new Map([[(await credential('/fixture/deploy.json')).accessKey, 'apiserver']]);
  for (const node of await readdir('/nodes')) {
    identities.set((await credential(`/nodes/${node}/server.json`)).accessKey, 'node');
  }
  const recording = recorder(process.env.FIRST_CASE, undefined, identities);
  recording.relay.listen(8333);
  createServer(async (request, response) => {
    if (request.url === '/finish') response.end(JSON.stringify(await recording.finish()));
    else if (request.url === '/snapshot-state' || request.url === '/snapshot-age') {
      response.end(JSON.stringify(recording.snapshotState(request.url === '/snapshot-age')));
    } else {
      recording.select(request.url.slice(1));
      response.end('ok');
    }
  }).listen(9000, '127.0.0.1');
}

async function list() {
  const deploy = await credential('/fixture/deploy.json');
  return listPages(async query => {
    const { path, headers } = requestShape('store', 'GET', '', { credential: deploy, query });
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
  if (process.argv[2] === 'serve') await serve();
  else await control();
}

async function control() {
  const result = await fetch('http://127.0.0.1:9000/' + process.argv[2]);
  if (process.argv[2] === 'finish') console.log(JSON.stringify({ writes: await result.json(), final: await list() }));
  else if (['snapshot-state', 'snapshot-age'].includes(process.argv[2])) console.log(await result.text());
  else assert.equal(await result.text(), 'ok');
}
