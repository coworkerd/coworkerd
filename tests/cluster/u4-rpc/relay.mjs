import { createServer, request } from 'node:http';
import { setTimeout as delay } from 'node:timers/promises';

// Delay only HEAD and GET on the numbered database's small logs. Never
// log query strings, headers or response bodies from the object store.
let prefix, delayMs;
const reads = [];
createServer(async (incoming, outgoing) => {
  const { url, method, headers } = incoming;
  const key = decodeURIComponent(url.split('?')[0]);
  const match = prefix && key.startsWith(prefix) &&
    /^log0-([0-9a-f]{16})-\1-00000001\.ltx$/.exec(key.slice(prefix.length));
  let row;
  if (match && ['GET', 'HEAD'].includes(method)) {
    row = { method, seq: parseInt(match[1], 16), start: Date.now() };
    reads.push(row);
    await delay(delayMs);
  }
  const upstream = request({ host: 'storage', port: 8333, path: url, method, headers }, response => {
    if (row) {
      row.status = response.statusCode;
      response.on('end', () => { row.end = Date.now(); });
    }
    outgoing.writeHead(response.statusCode, response.headers);
    response.on('error', () => outgoing.destroy());
    response.pipe(outgoing);
  });
  upstream.on('error', () => outgoing.destroy());
  incoming.on('error', () => upstream.destroy());
  outgoing.on('close', () => { if (!outgoing.writableFinished) upstream.destroy(); });
  incoming.pipe(upstream);
}).listen(8335);

createServer(async (req, res) => {
  if (req.method === 'PUT' && !prefix) {
    let data = '';
    for await (const bytes of req) data += bytes;
    ({ prefix, delayMs } = JSON.parse(data));
    res.end('armed');
  } else {
    res.end(JSON.stringify(reads));
  }
}).listen(8765, '127.0.0.1');
