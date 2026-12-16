import { createServer } from 'node:http';
import { fileURLToPath } from 'node:url';
import { observer } from './first-smoke-relay.mjs';

// Every client has a distinct listener. A partner has to send a real
// file to this relay before the namespace can be deleted. Keep the
// original request streams and forward them only on explicit release.
export function partnerRelay(host, port) {
  const { relay, snapshot } = observer(8192);
  const arrival = Promise.withResolvers();
  const release = Promise.withResolvers();
  let owner, prefix, boundary;
  const held = [], denied = [];
  function proxy(node) {
    const upstream = relay(node, host, port);
    return createServer(async (req, res) => {
      if (prefix && req.method === 'PUT' && req.url.startsWith(prefix)) {
        if (node === owner && boundary === undefined) {
          // Leave partner confirmations and all metadata traffic alone.
          // No owner log can cover this commit before the incident.
          denied.push(snapshot().order);
          req.resume();
          return res.writeHead(503).end();
        }
        if (boundary === undefined) {
          const item = { node, key: req.url.slice('/coworkerd/'.length),
            order: snapshot().order, conditional: req.headers['if-none-match'] === '*' };
          held.push(item);
          arrival.resolve(item);
          await release.promise;
        }
      }
      upstream.emit('request', req, res);
    });
  }
  const control = createServer(async (req, res) => {
    const send = body => res.end(JSON.stringify(body));
    const match = /^\/arm\/(node-[123])\/([a-f0-9]{64})\/([a-f0-9]{64})$/.exec(req.url);
    if (match && !owner) {
      owner = match[1];
      prefix = '/coworkerd/do/' + match[2] + '/objects/' + match[3] + '/00000000/log0-';
      return send({ owner });
    }
    if (req.url === '/held' && owner) return send(await arrival.promise);
    if (req.url === '/release') {
      boundary ??= snapshot().order;
      release.resolve();
      arrival.resolve(null);
      return send({ held, boundary, denied });
    }
    if (req.url === '/trace') return send(snapshot());
    res.writeHead(400).end();
  });
  return { control, proxy, api: relay('api', host, port) };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const operation = process.argv[2];
  if (operation) {
    const result = await fetch('http://127.0.0.1:8080/' + operation, { signal: AbortSignal.timeout(15000) });
    if (!result.ok) throw new Error('relay command failed ' + result.status);
    console.log(await result.text());
  } else {
    const { api, proxy, control } = partnerRelay('storage', 8333);
    api.listen(8334);
    for (let i = 1; i <= 3; ++i) proxy('node-' + i).listen(8334 + i);
    control.listen(8080, '127.0.0.1');
  }
}
