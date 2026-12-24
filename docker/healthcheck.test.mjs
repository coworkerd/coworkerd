import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:net';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

const entrypoint = fileURLToPath(new URL('./entrypoint.sh', import.meta.url));

async function probe(role, answer, expected) {
  const server = createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = '127.0.0.1:' + server.address().port;
  const variable = role === 'node' ? 'COWORKERD_LISTEN_ADDRESS' : 'COWORKERD_CONTROL_LISTEN_ADDRESS';
  const connected = once(server, 'connection');
  const child = spawn('bash', [entrypoint, 'healthcheck', role], {
    env: { ...process.env, [variable]: address }, timeout: 8000,
  });
  const exit = once(child, 'exit');
  let socket;
  try {
    [socket] = await Promise.race([connected, exit.then(() => assert.fail('probe did not connect'))]);
    let error;
    socket.on('error', e => { error = e; });
    await once(socket, 'data');
    await answer(socket);
    assert.deepEqual(await exit, [expected, null]);
    assert.ifError(error);
  } finally {
    socket?.destroy();
    server.close();
    if (child.exitCode === null) child.kill();
  }
}

for (const role of ['node', 'apiserver']) {
  test(role + ' drains both ready and unavailable replies', async () => {
    for (const [status, code] of [['200 OK', 0], ['503 Service Unavailable', 1]]) {
      await probe(role, async socket => {
        socket.write('HTTP/1.0 ' + status + '\r\nContent-Length: 6\r\n\r\n');
        await delay(75);
        assert.equal(socket.destroyed, false, 'probe closed before the body');
        socket.write('re');
        await delay(75);
        assert.equal(socket.destroyed, false, 'probe closed partway through the body');
        socket.write('ady\n');  // The real services keep the connection open.
      }, code);
    }
  });
}

test('only a complete status line determines readiness, even if the reply stalls', async () => {
  await Promise.all(['node', 'apiserver'].flatMap(role => [
    probe(role, socket => socket.end('HTTP/1.0 200 OK'), 1),
    probe(role, socket => socket.end('HTTP/1.0 200 OK\r\nContent-Length: 6\r\n\r\nx'), 0),
    probe(role, socket => socket.write('HTTP/1.0 200 OK\r\n'), 0),
    probe(role, () => {}, 1),
    lateStatus(role),
  ]));
});

async function lateStatus(role) {
  const start = performance.now();
  await probe(role, async socket => {
    await delay(1900);
    socket.write('HTTP/1.0 200 OK\r\n');
  }, 0);
  assert.ok(performance.now() - start < 2500, role + ' left too little time before Compose stops the probe');
}
