import assert from 'node:assert/strict';
import { createServer, request } from 'node:http';
import { fileURLToPath } from 'node:url';

// One arm per disposable cluster. The case supplies fresh roots with initial
// cuts already installed. Never pause membership, discovery or a term write.
// Only the native key parser in the controller decides what a PUT proves.
export class UploadGate {
  #blocked = new Map();
  #ready = Promise.withResolvers();
  #state = 'open';
  #events = [];
  #seq = 0;

  arm(roots) {
    assert.equal(this.#state, 'open');
    assert.equal(roots.length, 2);
    const prefixes = new Map();
    for (const { nodeId, namespaceId, objectId } of roots) {
      assert.ok(['node-1', 'node-2'].includes(nodeId));
      assert.match(namespaceId, /^[a-f0-9]{64}$/);
      assert.match(objectId, /^[a-f0-9]{64}$/);
      prefixes.set(nodeId, 'do/' + namespaceId + '/objects/' + objectId + '/');
    }
    assert.equal(new Set(prefixes.values()).size, 2);
    this.#blocked = prefixes;
    this.#state = 'held';
  }

  put(node, key) {
    if (!key.startsWith('do/')) return {};
    assert.ok(this.#events.length < 1024, 'partition upload trace overflow');
    const held = this.#state === 'held' && this.#blocked.has(node) && key.startsWith(this.#blocked.get(node));
    const e = { node, key, held, arrival: ++this.#seq };
    this.#events.push(e);
    return {
      wait: held ? this.#ready.promise : undefined,
      forward: () => { e.sent = ++this.#seq; },
      finish: status => { e.status = status; e.end = ++this.#seq; },
    };
  }

  release() {
    assert.notEqual(this.#state, 'open');
    this.#state = 'released';
    this.#ready.resolve();
  }

  status() {
    return { state: this.#state, events: structuredClone(this.#events) };
  }
}

const control = 'http://127.0.0.1:8780/';
function serve() {
  const gate = new UploadGate();
  for (const i of [1, 2, 3]) {
    createServer(async (incoming, outgoing) => {
      const { headers, method, url } = incoming;
      incoming.on('error', () => outgoing.destroy());
      outgoing.on('error', () => incoming.destroy());
      let receipt;
      if (method === 'PUT') {
        const [path] = url.split('?', 1);
        receipt = gate.put('node-' + i, decodeURIComponent(path.replace(/^\/coworkerd\//, '')));
        if (receipt.wait) await receipt.wait;
      }
      if (incoming.destroyed || outgoing.destroyed) return;
      receipt?.forward?.();
      const next = request({ host: 'storage', port: 8333, method, path: url, headers }, response => {
        response.on('error', () => outgoing.destroy());
        response.on('end', () => receipt?.finish?.(response.statusCode));
        outgoing.writeHead(response.statusCode, response.headers);
        response.pipe(outgoing);
      });
      next.on('error', () => outgoing.destroy());
      outgoing.on('close', () => { if (!outgoing.writableFinished) next.destroy(); });
      incoming.pipe(next);
    }).listen(8380 + i);
  }
  createServer((req, reply) => {
    try {
      assert.equal(req.method, 'POST');
      const [action, params] = req.url.slice(1).split('?');
      if (action === 'arm') gate.arm(JSON.parse(decodeURIComponent(params)));
      else if (action === 'release') gate.release();
      else assert.equal(action, 'status');
      reply.end(JSON.stringify(gate.status()));
    } catch {
      reply.writeHead(409).end();
    }
  }).listen(8780, '127.0.0.1');
}
if (fileURLToPath(import.meta.url) === process.argv[1]) {
  const [, , action, roots] = process.argv;
  if (!action) serve();
  else {
    const response = await fetch(control + action + (roots ? '?' + encodeURIComponent(roots) : ''), {
      method: 'POST', signal: AbortSignal.timeout(5000),
    });
    assert.equal(response.status, 200, 'upload gate command failed');
    console.log(await response.text());
  }
}
