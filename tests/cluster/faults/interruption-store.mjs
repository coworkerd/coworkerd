// One port per node. Stream only synthetic database traffic and shard
// metadata to the client observer. Never record credentials or page data.
import { createServer, request } from 'node:http';

let observer, serial = 0;
createServer((_, response) => {
  if (observer) return response.writeHead(409).end();
  observer = response;
  response.flushHeaders();
}).listen(8765);

for (let i = 1; i <= 4; ++i) {
  createServer((client, response) => {
    const { method, url, headers } = client;
    const prefix = new URL(url, 'http://storage').searchParams.get('prefix');
    const key = prefix ?? decodeURIComponent(url.split('?')[0].replace(/^\/coworkerd\//, ''));
    const metadata = method === 'PUT' && key.includes('/epochs/');
    const trace = observer && key.startsWith('do/') && (metadata || key.includes('/objects/'));
    const id = ++serial;
    const emit = fields => trace && observer.write(JSON.stringify({ id, ...fields }) + '\n');
    emit({ node: 'node-' + i, key, method, list: prefix != null, range: headers.range });
    let body = '';
    if (metadata) client.on('data', chunk => { body += chunk.toString(); });
    const upstream = request({ host: 'storage', port: 8333, method, path: url, headers }, reply => {
      let bytes = 0;
      if (trace) {
        reply.on('data', chunk => { bytes += chunk.length; });
        reply.on('end', () => emit({ status: reply.statusCode, bytes, body: body || undefined }));
      }
      reply.on('error', () => response.destroy());
      response.writeHead(reply.statusCode, reply.headers);
      reply.pipe(response);
    });
    upstream.on('error', () => response.destroy());
    client.on('error', () => upstream.destroy());
    client.pipe(upstream);
  }).listen(8334 + i);
}
