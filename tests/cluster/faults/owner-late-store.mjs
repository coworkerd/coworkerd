// One listener per node identifies the sender, even for equal keys. Keep
// signed requests inside this disposable project. Only the test can release
// a captured request, through the relay's loopback control socket.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createServer, request } from 'node:http';
import { buffer, text } from 'node:stream/consumers';
import { requestShape } from '../storage/s3-request.mjs';

async function call(method, key, query = {}, body = '', condition) {
  const credential = JSON.parse(await readFile('/fixture/server.json'));
  const shape = requestShape('storage', method, key, { credential, query, body, condition });
  if (method === 'POST') shape.headers['content-length'] = Buffer.byteLength(body);
  const response = await new Promise((resolve, reject) => {
    request({ ...shape, method, host: 'storage', port: 8333, signal: AbortSignal.timeout(8000) }, resolve)
      .on('error', reject).end(body);
  });
  const xml = await text(response);
  assert.equal(response.statusCode, 200, method + ' fixture HTTP ' + response.statusCode);
  assert.doesNotMatch(xml, /<Error[ >]/);
  return { xml, etag: response.headers.etag };
}

// Use the real log's complete page set as a one-part snapshot. The test
// controls completion, not the daemon's snapshot scheduler.
async function stage(key, bytes) {
  const begin = await call('POST', key, { uploads: '' });
  const uploadId = begin.xml.match(/<UploadId>([^<]+)<\/UploadId>/)?.[1];
  assert.ok(uploadId);
  const { etag } = await call('PUT', key, { partNumber: '1', uploadId }, bytes);
  assert.match(etag, /^"[a-fA-F0-9-]+"$/);
  const body = '<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>' + etag +
    '</ETag></Part></CompleteMultipartUpload>';
  return async () => {
    const { xml } = await call('POST', key, { uploadId }, body, { name: 'if-none-match', value: '*' });
    assert.match(xml, /<CompleteMultipartUploadResult/);
    return { key, status: 200 };
  };
}

function hold() {
  return { arrived: Promise.withResolvers(), release: Promise.withResolvers(), completed: Promise.withResolvers() };
}

const owner = hold(), partner = hold(), traffic = [];
let selected, complete, sequence = 0;
async function control([action, ...args]) {
  switch (action) {
    case 'select': {
      const [namespace, object, shard, original, next] = args;
      for (const id of [namespace, object]) assert.match(id, /^[a-f0-9]{64}$/);
      assert.match(shard, /^\d+$/);
      const directory = 'do/' + namespace + '/objects/' + object + '/00000000/';
      selected = { original, next, epochs: 'do/' + namespace + '/shards/' + shard + '/epochs/',
        log: directory + 'log0-0000000000000001-0000000000000002-00000001-0000000000000001.ltx',
        snapshot: directory + 'snapshot-0000000000000002-00000001-0000000000000001.ltx' };
      return selected;
    }
    case 'term': {
      const suffix = args[0];
      assert.ok(['1', '2'].includes(suffix));
      const key = selected.epochs + suffix.padStart(16, '0');
      const entry = JSON.parse((await call('GET', key)).xml);
      const { start } = JSON.parse((await call('GET', key + '.start')).xml);
      return { ...entry, start };
    }
    case 'owner': return owner.arrived.promise;
    case 'partner': return partner.arrived.promise;
    case 'stage':
      complete = await stage(selected.snapshot, owner.bytes);
      return { length: owner.bytes.length };
    case 'complete': return complete();
    case 'release-owner': owner.release.resolve(); return owner.completed.promise;
    case 'release-partner': partner.release.resolve(); return partner.completed.promise;
    case 'traffic': return traffic;
    case 'close': owner.release.resolve(); partner.release.resolve(); return {};
    default: throw new Error('unknown control');
  }
}

if (process.argv[2]) {
  const path = process.argv.slice(2).join('/');
  const reply = await fetch('http://127.0.0.1:8765/' + path, { signal: AbortSignal.timeout(30_000) });
  const body = await reply.text();
  assert.equal(reply.status, 200, body);
  console.log(body);
} else {
  createServer(async (req, res) => {
    try {
      res.end(JSON.stringify(await control(req.url.slice(1).split('/'))));
    } catch (error) {
      res.statusCode = 500;
      res.end(error.message);
    }
  }).listen(8765, '127.0.0.1');
  for (const index of [1, 2, 3, 4]) createServer(async (incoming, outgoing) => {
    const { method, url, headers } = incoming;
    const key = decodeURIComponent(url.split('?')[0].replace(/^\/coworkerd\//, ''));
    const node = 'node-' + index;
    const event = { node, key, method, start: ++sequence };
    if (selected && [selected.log, selected.snapshot, selected.epochs + '0000000000000002.start'].includes(key)) {
      traffic.push(event);
    }
    // The successor needs two answers out of three partners. Hold only
    // one remote partner, leaving the successor and one other uploader.
    const target = method === 'PUT' && key === selected?.log;
    const gate = target && (node === selected.original ? owner : node !== selected.next && partner);
    const held = gate && !gate.seen;
    if (held) {
      gate.seen = true;
      gate.bytes = await buffer(incoming);
      gate.arrived.resolve({ ...event, conditional: headers['if-none-match'] === '*',
        blob: gate.bytes.toString('base64') });
      await gate.release.promise;
    }
    const upstream = request({ host: 'storage', port: 8333, method, path: url, headers }, reply => {
      event.end = ++sequence;
      event.status = reply.statusCode;
      if (held) gate.completed.resolve(event);
      reply.on('error', () => outgoing.destroy());
      if (outgoing.destroyed) return reply.resume();
      outgoing.writeHead(reply.statusCode, reply.headers);
      reply.pipe(outgoing);
    });
    upstream.on('error', error => {
      if (held) gate.completed.resolve({ error: error.code });
      outgoing.destroy();
    });
    // A complete body already accepted by the relay can reach the bucket
    // even if the sender disconnects before completion.
    if (held) return upstream.end(gate.bytes);
    incoming.on('error', () => upstream.destroy());
    outgoing.on('close', () => { if (!outgoing.writableFinished) upstream.destroy(); });
    incoming.pipe(upstream);
  }).listen(8334 + index);
}
