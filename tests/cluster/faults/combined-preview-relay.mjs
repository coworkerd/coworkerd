import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import { observer } from './first-smoke-relay.mjs';
import { readLtx, replay } from './restart-replay.mjs';

// Restrict this probe to the small images already checked by the independent
// reader. Page order contributes to the digest even when the XOR does not change.
export function orderedDigest(pages) {
  assert.ok(pages.length > 0);
  const size = pages[0].length;
  assert.ok(size * pages.length <= 0x40000000 && size >= 512 && size <= 65536 && (size & (size - 1)) === 0);
  const sha = createHash('sha256');
  const field = Buffer.alloc(4);
  const integer = value => {
    field.writeUInt32BE(value);
    sha.update(field);
  };
  integer(size);
  integer(pages.length);
  for (const [index, page] of pages.entries()) {
    assert.equal(page.length, size);
    integer(index + 1);
    sha.update(page);
  }
  return sha.digest('hex');
}

// Decode only the tiny fixture's object writes. Keep numeric fields and
// digests, with no requests, database bytes or headers in the trace.
export function previewRelay(host, port) {
  let invalid = false;
  const { relay, snapshot } = observer(32768);
  const files = new Map();
  const forward = relay('node', host, port);
  const node = createServer((req, res) => {
    if (req.method !== 'PUT' || !req.url.startsWith('/coworkerd/do/')) return forward.emit('request', req, res);
    let bytes = 0;
    const chunks = [];
    req.on('data', part => {
      bytes += part.length;
      if (bytes <= 1 << 20) chunks.push(part);
      else invalid = true;
    });
    const start = snapshot().order + 1;
    req.on('end', () => {
      try {
        const data = Buffer.concat(chunks);
        if (data.toString('latin1', 0, 4) !== 'LTX1') return;
        const file = readLtx(data);
        const fields = { first: String(file.first), last: String(file.last), checksum: String(file.after),
          time: String(data.readBigInt64BE(32)) };
        if (file.first === 1n) {
          const { pages } = replay([{ ...file, kind: 'snapshot' }]);
          fields.imageSha256 = orderedDigest(pages);
        }
        files.set(start, fields);
      } catch {
        invalid = true;
      } finally {
        chunks.length = 0;
      }
    });
    forward.emit('request', req, res);
  });
  const state = () => {
    const trace = snapshot();
    if (trace.overflow || invalid) throw Error('incomplete database trace');
    return trace.events.filter(e =>
      (e.client === 'node' && e.key.startsWith('do/')) ||
      (e.method === 'PUT' && ((e.client === 'node' && e.key.startsWith('alarm-wake/')) ||
        (e.client === 'api' && e.key.startsWith('namespaces/')))))
      .map(e => ({ ...e, file: files.get(e.start) }));
  };
  return { node, init: relay('init', host, port), api: relay('api', host, port),
    peer: relay('trial', 'node-1-peer', 8934), state: () => ({ events: state(), order: snapshot().order }) };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  if (process.argv[2] === 'read') {
    const res = await fetch('http://127.0.0.1:8080/', { signal: AbortSignal.timeout(10000) });
    if (!res.ok) throw Error('missing database evidence');
    console.log(await res.text());
  } else {
    const run = previewRelay('storage', 8333);
    run.init.listen(8333);
    run.api.listen(8334);
    run.node.listen(8335);
    run.peer.listen(8934);
    createServer((req, res) => {
      try {
        res.end(JSON.stringify(run.state()));
      } catch {
        res.writeHead(400).end();
      }
    }).listen(8080, '127.0.0.1');
  }
}
