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

// The upload receipt omits the operator's trial report. Keep only a
// successful definition hash from the trial peer, never its diagnostics.
function observeTrial(response, event) {
  const chunks = [];
  let bytes = 0;
  const limit = 1 << 20; // Same response budget as exchangeTrial.
  response.on('data', chunk => {
    bytes += chunk.length;
    if (bytes <= limit) chunks.push(chunk);
  });
  response.on('end', () => {
    if (bytes > limit) return;
    let verdict;
    try {
      verdict = JSON.parse(Buffer.concat(chunks).toString());
    } catch {
      return;
    }
    if (verdict?.ok === true && verdict.nodeId === 'node-1' && verdict.workerId === 'smoke/hello' &&
        verdict.versionId === 'v1' && verdict.requestedRevision === '1' && verdict.viewRevision === '1' &&
        typeof verdict.definitionHash === 'string' && /^[0-9a-f]{64}$/.test(verdict.definitionHash)) {
      event.definition = verdict.definitionHash;
    }
  });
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
        if (client === 'trial' && response.statusCode === 200) observeTrial(response, event);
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
