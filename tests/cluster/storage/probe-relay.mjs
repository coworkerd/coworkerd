import { Agent, createServer, request } from 'node:http';

// Only the packaged init uses this relay. Preserve the signed Host and complete
// target on the wire. Never retain URLs, headers, credential files or bodies.
const agents = new WeakMap();
const probeTarget = /^\/coworkerd\/check\/storage-([a-f0-9]{16}-\d+)\/concurrent-[a-f0-9]{12}-(\d+)(?:\?|$)/;
const server = createServer((incoming, outgoing) => {
  const probe = incoming.url.match(probeTarget);
  const { method, socket } = incoming;
  if (!agents.has(socket)) {
    // The packaged client sends one request at a time on a kept connection.
    // Give each product socket its own upstream connection.
    const agent = new Agent({ keepAlive: true, maxSockets: 1 });
    agents.set(socket, agent);
    socket.once('close', () => agent.destroy());
  }
  const started = performance.now();
  let writer = '';
  let recorded = false;
  const finish = fields => {
    if (!probe || recorded) return;
    recorded = true;
    console.log('native-probe ' + JSON.stringify({
      probe: probe[1], round: Number(probe[2]), method,
      ...(method === 'PUT' && /^[0-7]$/.test(writer) && { writer: Number(writer) }),
      elapsedMs: Math.round(performance.now() - started),
      ...fields,
    }));
  };
  if (probe && method === 'PUT') {
    incoming.on('data', chunk => {
      if (writer.length < 2) writer += chunk.subarray(0, 2).toString();
    });
  }
  const upstream = request({
    host: 'storage', port: 8333, method, path: incoming.url, headers: incoming.headers, agent: agents.get(socket),
  }, response => {
    let errorXml = '';
    if (probe && response.statusCode >= 400) {
      response.on('data', chunk => {
        if (errorXml.length < 2048) errorXml += chunk.subarray(0, 2048 - errorXml.length).toString();
      });
    }
    const status = response.statusCode;
    response.on('error', () => {
      finish({ status, cause: 'upstream-response-interrupted' });
      outgoing.destroy();
    });
    response.on('end', () => {
      const code = errorXml.match(/<Code>([A-Za-z][A-Za-z0-9]{0,63})<\/Code>/)?.[1];
      finish({ status, code });
    });
    outgoing.writeHead(status, response.headers);
    response.pipe(outgoing);
  });
  upstream.on('error', error => {
    const code = ['ECONNREFUSED', 'ECONNRESET', 'EPIPE', 'ETIMEDOUT', 'EAI_AGAIN'].find(code => code === error.code);
    finish({ cause: 'upstream-request-error', code });
    outgoing.destroy();
  });
  outgoing.on('close', () => {
    if (outgoing.writableFinished) return;
    finish({ cause: 'product-closed-before-response' });
    upstream.destroy();
  });
  incoming.pipe(upstream);
});

server.listen(8333, '0.0.0.0');
