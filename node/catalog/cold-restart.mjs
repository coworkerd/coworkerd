import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { promisify } from 'node:util';

const [, , test, kernel] = process.argv;
const directory = await mkdtemp(join(tmpdir(), 'catalog-restart-'));
const ids = ['default', 'a', 'b', 'c'];
const scripts = ids.map(id =>
  `export default { fetch() { return new Response('worker/${id}'); } };`);
let child;
try {
  for (const [i, id] of ids.entries()) await writeFile(join(directory, id + '.js'), scripts[i]);
  const services = ids.map(id => `(name = "${id}", worker = (compatibilityDate = "2025-01-01",
    modules = [(name = "main.js", esModule = embed "${id}.js")]))`);
  const sockets = ids.map(id =>
    `(name = "${id}", address = "127.0.0.1:0", http = (), service = "${id}")`);
  await writeFile(join(directory, 'workers.capnp'), `using W = import "/workerd/workerd.capnp";
const config :W.Config = (services = [${services}], sockets = [${sockets}]);`);
  child = spawn(resolve(kernel), ['serve', 'workers.capnp', '--control-fd=3'],
    { cwd: directory, stdio: ['ignore', 'ignore', 'inherit', 'pipe'] });
  await once(child, 'spawn');
  const ports = new Map();
  const timeout = setTimeout(() => child.kill('SIGKILL'), 30_000);
  try {
    for await (const line of createInterface({ input: child.stdio[3] })) {
      const { event, socket, port } = JSON.parse(line);
      if (event !== 'listen') continue;
      assert.ok(ids.includes(socket) && port > 0 && port < 65536);
      ports.set(socket, port);
      if (ports.size === ids.length) break;
    }
    assert.equal(ports.size, ids.length, 'Worker startup failed');
    const requests = ids.flatMap((id, i) => [id, scripts[i], String(ports.get(id))]);
    await promisify(execFile)(test, ['--restart', ...requests], { timeout: 20_000, killSignal: 'SIGKILL' });
  } finally {
    clearTimeout(timeout);
  }
} finally {
  if (child?.pid && child.exitCode === null && child.signalCode === null) {
    const closed = once(child, 'close');
    child.kill('SIGKILL');
    await closed;
  }
  await rm(directory, { recursive: true, force: true });
}
