import { once } from 'node:events';
import { createServer, request } from 'node:http';
import { buffer } from 'node:stream/consumers';
import { parseListing } from '../storage/bucket-fill-client.mjs';

// Observe the native probe's signed requests without retaining credentials,
// authorization data or database bodies. The independent HEADs bypass this relay.
export async function withObservedBucket(port, run) {
  const lists = [];
  const ranges = [];
  const puts = [];
  const requests = [];
  let sequence = 0;
  const server = createServer((incoming, outgoing) => {
    const { method, url, headers } = incoming;
    const [path, query] = url.split('?', 2);
    const params = new URLSearchParams(query);
    const key = decodeURIComponent(path.slice(path.indexOf('/', 1) + 1));
    if (method === 'PUT') puts.push(key);
    const entry = { method, key, prefix: params.get('prefix'), dispatch: ++sequence };
    requests.push(entry);
    const upstream = request({ host: '127.0.0.1', port, method, path: url, headers }, res => {
      Object.assign(entry, { status: res.statusCode, etag: res.headers.etag });
      res.once('end', () => { entry.completed = ++sequence; });
      outgoing.writeHead(res.statusCode, res.headers);
      if (method === 'GET' && params.has('list-type') && res.statusCode === 200) {
        const entry = { key: params.get('prefix') ?? '', cursor: params.get('continuation-token') ?? '' };
        lists.push(entry);
        buffer(res).then(bytes => {
          const page = parseListing(bytes.toString());
          entry.next = page.token ?? '';
          entry.names = page.keys;
          outgoing.end(bytes);
        }, error => outgoing.destroy(error));
      } else {
        if (method === 'GET' && headers.range) {
          ranges.push({ key, range: headers.range, ifMatch: headers['if-match'],
            status: res.statusCode, etag: res.headers.etag });
        }
        res.pipe(outgoing);
      }
      res.on('error', error => outgoing.destroy(error));
    });
    incoming.on('error', error => upstream.destroy(error));
    upstream.on('error', error => outgoing.destroy(error));
    incoming.pipe(upstream);
  });
  server.listen(0, '127.0.0.1');
  try {
    await once(server, 'listening');
    return await run({ port: server.address().port, lists, ranges, puts, requests });
  } finally {
    server.closeAllConnections();
    await new Promise((accept, reject) => server.close(error => error ? reject(error) : accept()));
  }
}
