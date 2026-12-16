import { createServer, request } from 'node:http';

// The observer sees only node traffic in this disposable project. Preserve the
// signed target and host. Capture small synthetic logs, never credentials.
if (process.argv[2] === 'read') {
  console.log(await (await fetch('http://127.0.0.1:8765')).text());
} else {
  const events = [];
  let overflow = false, budget = 512 * 1024, sequence = 0;
  for (const index of [1, 2, 3]) {
    createServer((client, response) => {
      const { method, url, headers } = client;
      const key = decodeURIComponent(url.split('?')[0].replace(/^\/coworkerd\//, ''));
      const event = { node: 'node-' + index, method, key, begin: ++sequence,
        range: headers.range, match: headers['if-match'] };
      const log = key.startsWith('do/') && key.endsWith('.ltx');
      const metadata = method === 'PUT' && key.startsWith('do/') && key.includes('/epochs/');
      const capture = log || metadata;
      if (capture) {
        if (events.length < 128) events.push(event);
        else overflow = true;
      }
      function collect(stream) {
        const parts = [];
        stream.on('data', part => {
          budget -= part.length;
          if (budget >= 0) parts.push(part);
          else overflow = true;
        });
        stream.on('end', () => { event.bytes = Buffer.concat(parts).toString('base64'); });
      }
      const upstream = request({ host: 'storage', port: 8333, method, path: url, headers }, reply => {
        event.status = reply.statusCode;
        event.etag = reply.headers.etag;
        if (capture && method === 'GET') collect(reply);
        reply.on('end', () => { event.end = ++sequence; });
        reply.on('error', () => response.destroy());
        response.writeHead(reply.statusCode, reply.headers);
        reply.pipe(response);
      });
      upstream.on('error', () => response.destroy());
      client.on('error', () => upstream.destroy());
      if (capture && method === 'PUT') collect(client);
      client.pipe(upstream);
    }).listen(8334 + index);
  }
  createServer((_, res) => res.end(JSON.stringify({ events, overflow }))).listen(8765, '127.0.0.1');
}
