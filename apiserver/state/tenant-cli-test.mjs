// Run the command reference against the API adapters and an in-memory registry.
import assert from 'node:assert/strict';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const cwd = await mkdtemp(join(tmpdir(), 'tenant-api-'));
const cli = fileURLToPath(new URL('../../cli/bin/cowctl.mjs', import.meta.url));
const api = spawn(process.argv[2], ['--api'], { stdio: ['pipe', 'pipe', 'inherit'] });
const lines = createInterface({ input: api.stdout })[Symbol.asyncIterator]();
const requests = [], inventoryCalls = [];
const server = createServer(async (req, res) => {
  try {
    const { pathname, searchParams } = new URL(req.url, 'http://localhost');
    assert.equal(pathname, '/v1/tenants');
    requests.push(req.url);
    let body = '';
    req.setEncoding('utf8');
    for await (const chunk of req) body += chunk;
    const value = req.method === 'POST' ? body : JSON.stringify(Object.fromEntries(searchParams));
    api.stdin.write(req.method + ' ' + value + '\n');
    if (req.method === 'GET') inventoryCalls.push((await lines.next()).value);
    const response = await lines.next();
    assert.equal(response.done, false);
    res.writeHead(200, { 'content-type': 'application/json' }).end(response.value);
  } catch (error) {
    res.writeHead(500).end(String(error));
  }
});
async function command(...args) {
  const result = await promisify(execFile)(process.execPath, [cli, 'tenant', ...args], {
    cwd, env: { ...process.env, COWCTL_TOKEN: 'fixture' },
  });
  return result.stdout;
}
try {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  await writeFile(join(cwd, 'cowctl.json'), JSON.stringify({ controlPlane: 'http://127.0.0.1:' + server.address().port }));
  const { tenant } = JSON.parse(await command('create', '--note', '东区', '--json'));
  assert.equal(tenant.id, 'generated-1');
  assert.equal(tenant.name, tenant.id);
  assert.equal(tenant.note, '东区');
  assert.equal(tenant.quotas.secretBytes, 2097152);
  assert.match(await command('create', 'east-2'), /credential create --tenant east-2/);
  const first = JSON.parse(await command('list', '--limit', '1', '--json'));
  assert.deepEqual(first.tenants, [tenant]);
  assert.equal(first.cursor, 'a +/');
  const last = JSON.parse(await command('list', '--cursor', first.cursor, '--limit', '1', '--json'));
  assert.equal(last.tenants.length, 1);
  assert.equal(last.tenants[0].id, 'east-2');
  assert.equal(last.cursor, '');
  const both = JSON.parse(await command('list', '--limit', '2', '--json'));
  assert.deepEqual(both, { tenants: [tenant, last.tenants[0]], cursor: '' });
  assert.deepEqual(JSON.parse(await command('list', '--json')), both);
  assert.match(await command('list'), /^generated-1 .*\neast-2 /);
  assert.deepEqual(requests.slice(2), [
    '/v1/tenants?limit=1', '/v1/tenants?limit=1&cursor=a+%2B%2F',
    '/v1/tenants?limit=2', '/v1/tenants', '/v1/tenants',
  ]);
  assert.deepEqual(inventoryCalls, ['list /1', 'list a +//1', 'list /2', 'list /1000', 'list /1000']);
} finally {
  api.stdin.end();
  server.close();
  server.closeAllConnections();
  await rm(cwd, { recursive: true, force: true });
}
