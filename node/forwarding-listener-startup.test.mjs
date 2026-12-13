import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { ADDRCONFIG } from 'node:dns';
import { lookup } from 'node:dns/promises';
import { once } from 'node:events';
import { cp, mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { setTimeout as delay } from 'node:timers/promises';

const [daemon, threaded] = process.argv.slice(2);
const hello = fileURLToPath(new URL('../docker/examples/hello/', import.meta.url));
const directory = await mkdtemp(join(tmpdir(), 'cow-listeners-'));
const children = [];

async function availablePorts(count) {
  const servers = Array.from({ length: count }, () => createServer());
  try {
    return await Promise.all(servers.map(async server => {
      server.listen(0, '127.0.0.1');
      await once(server, 'listening');
      return server.address().port;
    }));
  } finally {
    await Promise.all(servers.map(server => new Promise(resolve => server.close(resolve))));
  }
}

async function start(nodeId, ingressAddress, peerListenAddress, loops = '2') {
  const stack = join(directory, nodeId);
  const workers = join(stack, 'workers');
  const config = join(stack, 'config.json');
  await mkdir(stack);
  await cp(hello, workers, { recursive: true });
  await writeFile(config, JSON.stringify({
    nodeId, peerListenAddress,
    management: { allowWithoutToken: true },
    sandbox: { mode: 'off' },
    durableObjects: { processes: 0 },
    processPool: { count: 1 },
  }));
  const env = { ...process.env, COWORKERD_FORWARDING_LOOPS_FOR_TEST: loops, COWORKERD_QUARANTINE_PROCESSES: '0' };
  delete env.COWORKERD_MANAGEMENT_TOKEN;
  const child = spawn(daemon, [join(workers, 'manifest.json'), threaded, ingressAddress, 'unused', 'unused', config],
    { env, stdio: ['ignore', 'pipe', 'pipe'] });
  const started = { child, output: '', closed: once(child, 'close') };
  for (const stream of [child.stdout, child.stderr]) stream.setEncoding('utf8').on('data', buffer => {
    started.output += buffer;
  });
  children.push(started);
  return started;
}

async function get(port, path, address = '127.0.0.1') {
  const host = address.includes(':') ? `[${address}]` : address;
  return fetch(`http://${host}:${port}${path}`, {
    headers: { connection: 'close' },
    signal: AbortSignal.timeout(1500),
  });
}

async function waitForReadiness(node, port) {
  const timeout = AbortSignal.timeout(15000);
  while (!timeout.aborted) {
    assert.equal(node.child.exitCode, null, node.output);
    const response = await get(port, '/__coworkerd/ready').catch(() => null);
    if (response?.ok) return;
    await response?.body?.cancel();
    await delay(100);
  }
  assert.fail(`Node did not become ready.\n${node.output}`);
}

async function assertOccupant(port, address) {
  const response = await get(port, '/__coworkerd/state', address);
  assert.equal(response.status, 200);
  assert.equal(response.headers.get('x-coworkerd-forwarding-loop'), null);
  const state = await response.json();
  assert.equal(state.nodeId, 'listener-owner');
  assert.deepEqual(state.peerConnections, {});
  assert.deepEqual(state.forwardingPeerConnections, {});
}

async function assertRefused(node, reason) {
  const [code, signal] = await Promise.race([
    node.closed,
    delay(8000, null, { ref: false }).then(() => assert.fail(`Rejected node still running.\n${node.output}`)),
  ]);
  assert.equal(signal, null, node.output);
  assert.notEqual(code, 0, node.output);
  assert.match(node.output, reason);
}

try {
  const [ingress, peer, otherIngress, otherPeer] = await availablePorts(4);
  const zero = await start('zero-forwarding-loops', `127.0.0.1:${ingress}`, `127.0.0.1:${peer}`, '0');
  await assertRefused(zero, /at least one forwarding loop is required.*COWORKERD_FORWARDING_LOOPS_FOR_TEST/);

  const owner = await start('listener-owner', `localhost:${ingress}`, `localhost:${peer}`);
  await waitForReadiness(owner, ingress);
  for (const { address } of await lookup('localhost', { all: true, hints: ADDRCONFIG })) {
    await assertOccupant(ingress, address);
  }

  const sameIngress = await start('same-ingress', `127.0.0.1:${ingress}`, `127.0.0.1:${otherPeer}`);
  await assertRefused(sameIngress, new RegExp(`TCP listen port reserved by another coworkerd node.*${ingress}`));
  const samePeer = await start('same-peer', `127.0.0.1:${otherIngress}`, `127.0.0.2:${peer}`);
  await assertRefused(samePeer, new RegExp(`TCP listen port reserved by another coworkerd node.*${peer}`));

  for (let connection = 0; connection < 8; ++connection) await assertOccupant(ingress);
  const response = await get(ingress, '/');
  assert.equal(response.status, 200);
  assert.equal(response.headers.get('x-coworkerd-forwarding-loop'), null);
  assert.match(await response.text(), /^Hello from Coworkerd/);
} finally {
  await Promise.all(children.map(async ({ child, closed }) => {
    if (child.exitCode === null && child.signalCode === null) {
      child.kill('SIGTERM');
      await Promise.race([closed, delay(5000, null, { ref: false })]);
      if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
    }
    await closed;
  }));
  await rm(directory, { recursive: true, force: true });
}
