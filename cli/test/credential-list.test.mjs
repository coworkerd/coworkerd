import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import test from 'node:test';

const cli = fileURLToPath(new URL('../bin/cowctl.mjs', import.meta.url));
const path = '/v1/tenants/customer/credentials';
const item = { keyId: 'first', scope: 'tenant:customer', createdAtUnixMs: 1 };
const page = (cursor, ...credentials) => ({ tenant: 'customer', cursor, credentials });

async function fixture(t, serve) {
  const cwd = await mkdtemp(join(tmpdir(), 'cowctl-list-'));
  t.after(() => rm(cwd, { recursive: true, force: true }));
  const requests = [];
  const server = createServer((request, response) => {
    requests.push(request.method + ' ' + request.url);
    const answer = serve(requests.length - 1);
    response.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(answer));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(resolve => { server.close(resolve); server.closeAllConnections(); }));
  const controlPlane = `http://127.0.0.1:${server.address().port}`;
  await writeFile(join(cwd, 'cowctl.json'), JSON.stringify({ controlPlane, tenant: 'customer' }));
  const list = (...args) => new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cli, 'credential', 'list', ...args], {
      cwd, signal: t.signal, env: { ...process.env, COWCTL_TOKEN: 'fixture-only-token' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '', stderr = '';
    child.stdout.setEncoding('utf8').on('data', data => { stdout += data; });
    child.stderr.setEncoding('utf8').on('data', data => { stderr += data; });
    child.on('error', reject);
    child.on('close', code => resolve({ code, stdout, stderr }));
  });
  return { list, requests };
}

test('credential list walks empty pages and preserves the opaque cursor', async t => {
  const { list, requests } = await fixture(t, i => [
    page('a +/&=%2F'), page('next', item),
    page('', { ...item, keyId: 'second', description: 'east', expiresAtUnixMs: 3, revokedAtUnixMs: 2 }),
    page(''),
  ][i]);
  const result = await list();
  assert.equal(result.code, 0, result.stderr);
  assert.deepEqual(requests, ['GET ' + path, 'GET ' + path + '?cursor=a+%2B%2F%26%3D%252F', 'GET ' + path + '?cursor=next']);
  assert.match(result.stdout, /^first  tenant:customer  created .*001Z  no expiry\nsecond .*revoked .*002Z  east\n$/);
  assert.equal((await list()).stdout, 'tenant customer: no credentials\n');
});

test('credential list returns one explicit or JSON page without rounding timestamps', async t => {
  const huge = JSON.rawJSON('9007199254740993');
  const { list, requests } = await fixture(t, i => i ? page('more', { ...item, expiresAtUnixMs: huge }) : page('more'));
  assert.equal((await list('--limit', '1')).stdout, 'next cursor: more\n');
  const next = await list('--limit', '1000', '--cursor', 'a +/');
  assert.match(next.stdout, /expires 9007199254740993 ms since the Unix epoch\nnext cursor: more/);
  const result = await list('--json');
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /"expiresAtUnixMs": 9007199254740993/);
  assert.equal(JSON.parse(result.stdout).cursor, 'more');
  for (const limit of ['0', '1001', '1x']) assert.match((await list('--limit', limit)).stderr, /--limit/);
  assert.deepEqual(requests, ['GET ' + path + '?limit=1', 'GET ' + path + '?limit=1000&cursor=a+%2B%2F', 'GET ' + path]);
});

test('credential list rejects cycles and malformed or foreign pages before output', { timeout: 10000 }, async t => {
  const { list, requests } = await fixture(t, i => [
    page('a'), page('b', item), page('a', { ...item, keyId: 'late' }),
    page('seed', item), page(undefined, item), { ...page('', item), tenant: 'neighbor' },
    page('', { ...item, scope: 'tenant:neighbor' }), { tenant: 'customer', cursor: '' },
  ][i] ?? page(''));
  const cycle = await list();
  assert.notEqual(cycle.code, 0);
  assert.match(cycle.stderr, /invalid credential list cursor/);
  assert.match(cycle.stdout, /first/);
  assert.doesNotMatch(cycle.stdout, /late/);
  assert.equal(requests.length, 3);
  for (const args of [['--cursor', 'seed'], ['--json'], [], ['--json'], []]) {
    const bad = await list(...args);
    assert.notEqual(bad.code, 0);
    assert.match(bad.stderr, /invalid credential list (cursor|page)/);
    assert.equal(bad.stdout, '');
  }
});
