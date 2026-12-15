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
const requests = [];
const server = createServer(async (req, res) => {
  try {
    const { pathname, searchParams } = new URL(req.url, 'http://localhost');
    assert.equal(pathname, '/v1/tenants');
    requests.push(req.url);
    let body = '';
    req.setEncoding('utf8');
    for await (const chunk of req) body += chunk;
    const value = req.method === 'POST' ? JSON.stringify(JSON.parse(body)) : searchParams.get('cursor') ?? '';
    api.stdin.write(req.method + ' ' + value + '\n');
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
  const last = JSON.parse(await command('list', '--cursor', first.cursor, '--limit', '1', '--json'));
  assert.equal(last.tenants[0].id, 'east-2');
  assert.equal(last.cursor, '');
  const listing = await command('list');
  assert.match(listing, /^generated-1 .*\neast-2 /);
  assert.deepEqual(requests.slice(-2), ['/v1/tenants', '/v1/tenants?cursor=a+%2B%2F']);
} finally {
  api.stdin.end();
  server.close();
  server.closeAllConnections();
  await rm(cwd, { recursive: true, force: true });
}
