// Only the disposable project's advertised peer ports pass through this service.
// A peer can already have a channel open when the case closes the link.
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { lookup } from 'node:dns/promises';
import { createServer as httpServer } from 'node:http';
import { createConnection, createServer } from 'node:net';
import { fileURLToPath } from 'node:url';

const nodes = ['node-1', 'node-2', 'node-3', 'node-4'];
export function peerPort(node) {
  assert.ok(nodes.includes(node), 'expected a cluster fixture node');
  return 18001 + nodes.indexOf(node);
}

export class PeerRelay {
  #instance = randomUUID();
  #pair;
  #channels = new Set();
  #attempt = 0;
  #blocked = new Map();
  #dropped = {};

  #reject({ from, to, close }) {
    if (this.#blocked.get(from) !== to) return false;
    ++this.#dropped[to];
    close();
    return true;
  }

  accept(from, to, close) {
    const channel = { from, to, close };
    if (this.#reject(channel)) return;
    this.#channels.add(channel);
    return () => this.#channels.delete(channel);
  }

  status() {
    return { ...this.#pair, instance: this.#instance, attempt: this.#attempt,
      state: this.#blocked.size ? 'isolated' : 'connected' };
  }

  // A previous lookup or recovery command can finish after a newer change,
  // including the final restore. Never roll the fixture back for it.
  change(left, right, state, attempt, addresses) {
    assert.ok(Number.isSafeInteger(attempt) && attempt > this.#attempt, 'stale peer transition');
    assert.ok(nodes.includes(left) && nodes.includes(right) && left !== right);
    assert.ok(state === 'connected' || state === 'isolated');
    const previousDrops = this.#dropped;
    if (state === 'isolated') {
      const [a, b] = addresses;
      assert.ok(a && b && a !== b);
      this.#blocked = new Map([[a, right], [b, left]]);
      this.#dropped = { [left]: 0, [right]: 0 };
    } else {
      this.#blocked.clear();
      this.#dropped = {};
    }
    this.#pair = { left, right };
    this.#attempt = attempt;
    for (const channel of this.#channels) this.#reject(channel);
    return { ...this.status(), atMs: performance.now(), previousDrops };
  }
}

export function forwardPeer(relay, client, node, connect = createConnection) {
  const remove = relay.accept(client.remoteAddress, node, () => client.destroy());
  if (!remove) return;
  const peer = connect(8934, node + '-peer');
  client.on('error', () => client.destroy());
  peer.on('error', () => peer.destroy());
  client.on('close', () => { remove(); peer.destroy(); });
  peer.on('close', () => client.destroy());
  client.pipe(peer).pipe(client);
}

const control = 'http://127.0.0.1:18000';
function serve() {
  const relay = new PeerRelay();
  for (const node of nodes) {
    createServer(client => forwardPeer(relay, client, node)).listen(peerPort(node), '0.0.0.0');
  }
  // Compose exec inside this service is the only controller. Restoring needs
  // neither a working DNS lookup nor a running member.
  httpServer(async (request, response) => {
    try {
      const [, left, right, state, number] = request.url.split('/');
      assert.ok(request.method === 'POST' && nodes.includes(left) && nodes.includes(right));
      if (state === 'status') return response.end(JSON.stringify(relay.status()));
      const addresses = state === 'isolated' ? await Promise.all([left, right].map(async node =>
        (await lookup(node + '-peer', { family: 4 })).address)) : [];
      response.end(JSON.stringify(relay.change(left, right, state, Number(number), addresses)));
    } catch {
      response.writeHead(409).end('peer transition failed');
    }
  }).listen(18000, '127.0.0.1');
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  if (process.argv.length === 2) serve();
  else {
    const response = await fetch(control + '/' + process.argv.slice(2).join('/'), { method: 'POST' });
    assert.ok(response.ok, 'peer relay refused transition');
    console.log(await response.text());
  }
}
