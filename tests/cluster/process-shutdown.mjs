import assert from 'node:assert/strict';
import { setTimeout as delay } from 'node:timers/promises';

const restartBackoffMs = 80;

export const immediateShutdownOptions = {
  singleNode: true,
  budgetLifetime: {
    tenant: 'immediate-shutdown', leaseMs: 30000,
    // Leave the node's TCP writer blocked until its bounded shutdown expires.
    originSource: `require('node:net').createServer(socket => {
      socket.pause();
      socket.on('error', () => {});
    }).listen(8080, '0.0.0.0');`,
  },
  configureNode: () => ({
    drainTimeoutMs: 0, loadCheck: false, quarantineProcesses: 1,
    processPool: { count: 1, restartBackoffMs }, durableObjects: { processes: 0 },
    egress: { tcpPrivatePorts: ['8080'] },
  }),
};

export async function immediateShutdown(cluster) {
  const [node] = cluster.nodes;
  const container = await cluster.compose(['ps', '-q', node]);
  const tenant = await cluster.tenant('immediate-shutdown');
  await cluster.deploy(tenant, 'slow', `import { connect } from 'cloudflare:sockets';
    export default { async fetch() {
      const socket = connect('budget-origin:8080');
      await socket.opened;
      const writer = socket.writable.getWriter();
      return new Response(new ReadableStream({ async start(controller) {
        const chunk = new Uint8Array(65536);
        await writer.write(chunk);
        controller.enqueue(new Uint8Array([1]));
        for (let n = 0; n < 512; n++) await writer.write(chunk);
        controller.close();
      } }));
    } };`);
  const response = await fetch(cluster.urls[node] + '/' + tenant.name + '/slow', {
    signal: AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]),
  });
  assert.equal(response.status, 200);
  const reader = response.body.getReader();
  try {
    assert.deepEqual((await reader.read()).value, new Uint8Array([1]));
    await delay(250);  // Fill the TCP send buffer while the ordinary process owns the call.
    const state = await cluster.state(node);
    assert.equal(state.egress.tcp.connections, 1);
    const victim = state.processes.entries.find(p => p.processClass === 'quarantine' && p.state === 'ready');
    assert.ok(victim?.pid > 1 && state.server.pid > 1);
    await cluster.compose(['exec', '-T', node, 'sh', '-ec', 'kill -KILL "$1"; kill -TERM "$2"',
      'sh', String(victim.pid), String(state.server.pid)]);
    assert.equal(await cluster.command('docker', ['wait', container], { timeout: 15000 }), '0');
    const log = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node]);
    assert.match(log, /\[server-drain\] .*"event":"immediate"/);
    const records = prefix => log.split('\n').filter(line => line.startsWith(prefix))
      .map(line => JSON.parse(line.slice(prefix.length)));
    const events = records('[process] ').filter(row => row.processId === victim.processId);
    const reaped = events.find(e => e.event === 'reap' && e.generation === victim.generation);
    const tunnel = records('[egress] ').find(e => e.kind === 'tcp' && e.rule === 'drain');
    assert.ok(reaped && tunnel && tunnel.observedAtUnixMs - reaped.observedAtUnixMs > restartBackoffMs,
      'the supervisor ran past the restart backoff while closing the TCP tunnel');
    assert.deepEqual(events.filter(e => e.event === 'spawn').map(e => e.generation), [victim.generation]);
  } finally {
    await reader.cancel().catch(() => {});
  }
}
