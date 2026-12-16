import { createServer, request } from 'node:http';
import { fileURLToPath } from 'node:url';

// Observe the signed request in flight. Do not issue additional store requests,
// retain headers or bodies, or forward a reconstructed query string.
function target(client, method, url) {
  const { pathname, searchParams } = new URL(url, 'http://relay');
  if (client === 'trial') return { method, key: pathname };
  if (method === 'GET' && /^\/coworkerd\/?$/.test(pathname)) {
    return { method: 'LIST', key: searchParams.get('prefix') ?? '' };
  }
  return { method, key: decodeURIComponent(pathname.replace(/^\/coworkerd\//, '')) };
}

export function observer() {
  const events = [];
  let order = 0;
  function relay(client, host, port) {
    return createServer((incoming, outgoing) => {
      const { method, url, headers } = incoming;
      const event = { client, ...target(client, method, url), start: ++order };
      events.push(event);
      const upstream = request({ host, port, method, path: url, headers }, response => {
        response.on('error', () => outgoing.destroy());
        response.on('end', () => {
          event.status = response.statusCode;
          event.end = ++order;
        });
        outgoing.writeHead(response.statusCode, response.headers);
        response.pipe(outgoing);
      });
      upstream.on('error', () => outgoing.destroy());
      outgoing.on('close', () => {
        if (!outgoing.writableFinished) upstream.destroy();
      });
      incoming.pipe(upstream);
    });
  }
  return { relay, snapshot: () => ({ order, events }) };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  if (process.argv[2] === 'read') {
    console.log(await (await fetch('http://127.0.0.1:8080')).text());
  } else {
    const { relay, snapshot } = observer();
    relay('init', 'storage', 8333).listen(8333);
    relay('api', 'storage', 8333).listen(8334);
    relay('node', 'storage', 8333).listen(8335);
    relay('trial', 'node-1-peer', 8934).listen(8934);
    createServer((req, res) => res.end(JSON.stringify(snapshot()))).listen(8080, '127.0.0.1');
  }
}
