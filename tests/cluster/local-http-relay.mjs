import assert from 'node:assert/strict';
import { eventually, request } from './cluster.mjs';

const tenantName = 'local-http-relay';
const origin = 'http-relay-origin:8080';

export function configureLocalHttpRelay() {
  return {
    ingressPlacement: true,
    processPool: { count: 1 },
    durableObjects: { processes: 0 },
    egress: {
      defaultPolicy: 'deny',
      clusterAddresses: ['apiserver:8940'],
      tenants: [{ tenant: tenantName, allowInternal: [origin] }],
    },
  };
}

export async function localHttpRelay(cluster) {
  const [node] = cluster.nodes;
  const upstream = cluster.project + '-http-relay-origin';
  await cluster.command('docker', ['run', '--detach', '--rm', '--name', upstream,
    '--network', cluster.project + '_backend', '--network-alias', 'http-relay-origin',
    'node:22-trixie', 'node', '-e', `
      const waiting = new Map();
      require('node:http').createServer((req, res) => {
        const [, action, id] = req.url.split('/');
        if (action === 'wait') {
          waiting.set(id, res);
          res.once('close', () => waiting.delete(id));
        } else if (action === 'release') {
          waiting.get(id).end(id);
          res.end('released');
        } else {
          res.end([...waiting.keys()].sort().join(','));
        }
      }).listen(8080, '0.0.0.0');
    `]);
  try {
    const control = path => cluster.command('docker', ['exec', upstream, 'node', '-e', `
      fetch('http://127.0.0.1:8080' + process.argv[1])
        .then(async response => console.log(await response.text()));
    `, path]);
    await eventually('private HTTP origin is ready', async () => {
      assert.equal(await control('/pending'), '');
    });
    const tenant = await cluster.tenant(tenantName);
    await cluster.deploy(tenant, 'probe', `export default { async fetch(request) {
      const route = new URL(request.url).pathname.split('/').at(-1);
      const wait = id => fetch('http://${origin}/wait/' + id, { signal: request.signal });
      if (route === 'events') {
        const encoder = new TextEncoder();
        const stream = new ReadableStream({
          start(controller) { controller.enqueue(encoder.encode('data: first\\n\\n')); },
          async pull(controller) {
            const response = await wait('events');
            controller.enqueue(encoder.encode('data: ' + await response.text() + '\\n\\n'));
            controller.close();
          },
        });
        return new Response(stream, { headers: { 'content-type': 'text/event-stream' } });
      }
      if (route === 'waiting' || route === 'cancel') return wait(route);
      if (request.method === 'POST') return new Response(await request.text());
      return new Response(request.cf.nodeId);
    } };`, { wrangler: { compatibility_flags: ['enable_request_signal'] } });
    const path = '/' + tenant.name + '/probe';
    const url = cluster.urls[node] + path;
    const probe = () => request(cluster.urls[node], path);
    await eventually('the local HTTP Worker is ready', async () => {
      assert.deepEqual(await probe(), { status: 200, text: node });
    });
    assert.deepEqual(await request(cluster.urls[node], path, { method: 'HEAD' }), { status: 200, text: '' });

    const cancel = new AbortController();
    const deadline = AbortSignal.any([cluster.signal, AbortSignal.timeout(20000)]);
    const events = await fetch(url + '/events', { signal: deadline });
    assert.equal(events.status, 200);
    assert.match(events.headers.get('content-type'), /^text\/event-stream/);
    const reader = events.body.getReader();
    try {
      const decoder = new TextDecoder();
      let first = '';
      while (!first.endsWith('\n\n')) {
        const { value, done } = await reader.read();
        assert.equal(done, false, 'the stream stays open after its first event');
        first += decoder.decode(value, { stream: true });
      }
      assert.equal(first, 'data: first\n\n');
      const waiting = fetch(url + '/waiting', { signal: deadline });
      waiting.catch(() => {});
      const removed = assert.rejects(fetch(url + '/cancel', {
        signal: AbortSignal.any([deadline, cancel.signal]),
      }), { name: 'AbortError' });
      removed.catch(() => {});
      await eventually('three upstream requests are held', async () => {
        assert.equal(await control('/pending'), 'cancel,events,waiting');
      });
      assert.equal((await cluster.state(node)).placement.proxyingIngress, 0);
      assert.deepEqual(await probe(), { status: 200, text: node });
      const posted = await fetch(url, { method: 'POST', body: 'upload', signal: deadline });
      assert.equal(posted.status, 200);
      assert.equal(await posted.text(), 'upload');

      cancel.abort();
      await removed;
      await eventually('the aborted request closes its upstream exchange', async () => {
        assert.equal(await control('/pending'), 'events,waiting');
      });
      assert.equal(await control('/release/events'), 'released');
      assert.equal(await control('/release/waiting'), 'released');
      let rest = '';
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        rest += decoder.decode(value, { stream: true });
      }
      assert.equal(rest + decoder.decode(), 'data: events\n\n');
      const response = await waiting;
      assert.equal(response.status, 200);
      assert.equal(await response.text(), 'waiting');
      await eventually('completed ingress requests return their admission', async () => {
        assert.equal((await cluster.state(node)).placement.inFlight.roots, 0);
      });
    } finally {
      cancel.abort();
      await reader.cancel().catch(() => {});
    }
  } finally {
    await cluster.command('docker', ['stop', '--time', '2', upstream], { cleanup: true });
  }
}
