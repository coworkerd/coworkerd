// A node-specific DNS alias identifies the caller. Keep the signed host and
// request intact. Never retain headers, body, query string or credentials.
import { createServer, request } from 'node:http';
import { pipeline } from 'node:stream';

if (['read', 'ping'].includes(process.argv[2])) {
  const response = await fetch('http://127.0.0.1:8334/' + process.argv[2]);
  if (!response.ok) throw Error('audit read failed');
  console.log(await response.text());
} else {
  const deletes = [];
  createServer((incoming, outgoing) => {
    const { method, headers, url } = incoming;
    const node = /^u5-(node-[123])(?::8333)?$/.exec(headers.host)?.[1];
    if (!node) return outgoing.writeHead(400).end();
    const [path, query] = url.split('?', 2);
    const write = request({ host: 'storage', port: 8333, method, headers, path: url }, reply => {
      if (method === 'DELETE') {
        deletes.push({ at: Date.now(), node, key: decodeURIComponent(path.slice('/coworkerd/'.length)),
          multipart: new URLSearchParams(query).has('uploadId'), status: reply.statusCode });
      }
      outgoing.writeHead(reply.statusCode, reply.headers);
      pipeline(reply, outgoing, () => {});
    });
    pipeline(incoming, write, error => { if (error) outgoing.destroy(); });
    write.on('error', () => outgoing.destroy());
  }).listen(8333, '0.0.0.0');
  createServer((req, res) => res.end(req.url === '/read' ? JSON.stringify(deletes) : 'ok')).listen(8334, '127.0.0.1');
}
