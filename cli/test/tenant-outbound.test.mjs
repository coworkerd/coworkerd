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

async function fixture(t, reply) {
  const directory = await mkdtemp(join(tmpdir(), 'cowctl-tenant-outbound-'));
  t.after(() => rm(directory, { recursive: true, force: true }));
  const requests = [], bodies = [];
  const state = { tenant: { name: 'customer', status: 'active', createdAtUnixMs: 0,
    outbound: { worker: 'platform/policy', params: { policy: ['example.test'] } },
    egress: { privateNetwork: false } } };
  const server = createServer(async (request, response) => {
    let body = '';
    for await (const part of request) body += part;
    requests.push({ method: request.method, path: request.url, body: body ? JSON.parse(body) : undefined });
    bodies.push(body);
    const result = reply ? reply(request.url, response) : state;
    response.writeHead(response.statusCode, { 'content-type': 'application/json' }).end(
      typeof result === 'string' ? result : JSON.stringify(result));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise(done => { server.close(done); server.closeAllConnections(); }));
  await writeFile(join(directory, 'cowctl.json'), JSON.stringify({
    controlPlane: `http://127.0.0.1:${server.address().port}`, tenant: 'customer',
  }));
  const run = (args, delay = 0) => new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [cli, ...args], {
      cwd: directory, signal: t.signal, env: { ...process.env, COWCTL_TOKEN: 'fixture-only-token' },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let stdout = '', stderr = '';
    if (delay) {
      child.stdout.pause();
      setTimeout(() => child.stdout.resume(), delay);
    }
    child.stdout.setEncoding('utf8').on('data', data => { stdout += data; });
    child.stderr.on('data', data => { stderr += data; });
    child.on('error', reject);
    child.on('close', code => resolve({ code, stdout, stderr }));
  });
  const invoke = (args, delay) => run(['tenant', ...args], delay);
  return { directory, state, requests, bodies, invoke, run };
}

test('tenant create sends the complete attachment and explicit grant', { timeout: 10000 }, async t => {
  const { directory, requests, invoke } = await fixture(t);
  const params = { params_object: { hosts: ['api.example'], owner: '客户' } };
  await writeFile(join(directory, 'params.json'), JSON.stringify(params));
  const result = await invoke(['create', 'customer', '--outbound-worker', 'platform/policy',
    '--outbound-entrypoint', 'Policy', '--outbound-params-file', 'params.json', '--private-network', '--json']);
  assert.equal(result.code, 0, result.stderr);
  assert.deepEqual(requests, [{ method: 'POST', path: '/v1/tenants', body: {
    name: 'customer', outbound: { worker: 'platform/policy', entrypoint: 'Policy', params },
    egress: { privateNetwork: true },
  } }]);
});

test('tenant updates distinguish absence, replacement, removal and a false grant', { timeout: 10000 }, async t => {
  const { requests, invoke } = await fixture(t);
  for (const args of [
    ['update', 'customer', '--quota', 'workers=10'],
    ['update', 'customer', '--outbound-worker', 'platform/next'],
    ['update', 'customer', '--no-outbound', '--no-private-network'],
  ]) assert.equal((await invoke(args)).code, 0);
  assert.deepEqual(requests.map(r => r.body), [
    { quotas: { workers: 10 } }, { outbound: { worker: 'platform/next' } },
    { outbound: null, egress: { privateNetwork: false } },
  ]);
  assert(requests.every(r => r.method === 'PATCH' && r.path === '/v1/tenants/customer'));
});

test('incomplete or conflicting policy options fail before contacting the API', { timeout: 10000 }, async t => {
  const { directory, requests, invoke } = await fixture(t);
  await writeFile(join(directory, 'array.json'), '[]');
  await writeFile(join(directory, 'broken.json'), '{');
  for (const args of [
    ['--outbound-entrypoint', 'Policy'], ['--outbound-params-file', 'array.json'],
    ['--outbound-worker', 'platform/policy', '--no-outbound'],
    ['--private-network', '--no-private-network'],
    ['--outbound-worker', 'platform/policy', '--outbound-params-file', 'array.json'],
    ['--outbound-worker', 'platform/policy', '--outbound-params-file', 'broken.json'],
    ['--outbound-worker', 'platform/policy', '--outbound-params-file', 'missing.json'],
  ]) assert.notEqual((await invoke(['update', 'customer', ...args])).code, 0, args.join(' '));
  assert.deepEqual(requests, []);
});

test('tenant get prints administrator configuration or attachment presence as returned', { timeout: 10000 }, async t => {
  const { state, invoke } = await fixture(t);
  const admin = await invoke(['get', 'customer', '--json']);
  assert.equal(admin.code, 0, admin.stderr);
  assert.deepEqual(JSON.parse(admin.stdout).tenant.outbound, state.tenant.outbound);
  state.tenant.outbound = { attached: true };
  const tenant = await invoke(['get', 'customer']);
  assert.equal(tenant.code, 0, tenant.stderr);
  assert.match(tenant.stdout, /outbound: attached/);
  assert.match(tenant.stdout, /private network: not granted/);
  assert.doesNotMatch(tenant.stdout, /platform\/policy|example\.test/);
});

test('tenant creation uses the assigned id even with a duplicate note', async t => {
  const { state, requests, invoke } = await fixture(t);
  Object.assign(state.tenant, { id: 'assigned-1', note: 'customer' });
  const result = await invoke(['create', '--note', 'customer', '--quota', 'secretBytes=2097152']);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /^assigned-1 .*\/assigned-1\/ only.*credential create --tenant assigned-1/s);
  assert.deepEqual(requests[0].body, { note: 'customer', quotas: { secretBytes: 2097152 } });
  const id = 'a-' + 'b'.repeat(61);
  state.tenant.id = id;
  const json = await invoke(['create', id, '--note', 'customer', '--json']);
  assert.equal(JSON.parse(json.stdout).tenant.id, id);
  assert.deepEqual(requests[1].body, { id, note: 'customer' });
  assert.equal((await invoke(['get', id])).code, 0);
  assert.equal(requests[2].path, '/v1/tenants/' + id);
});

test('system tenant detail and hourly usage reach the API but writes stay reserved', async t => {
  const record = { tenant: { id: 'default', name: 'default' } };
  const usage = { rows: [{ requests: 7 }] };
  const { requests, invoke, run } = await fixture(t, path => path.includes('/usage?') ? usage : record);
  const detail = await invoke(['get', 'default', '--json']);
  assert.equal(detail.code, 0, detail.stderr);
  assert.deepEqual(JSON.parse(detail.stdout), record);
  const hours = await run(['usage', '--tenant', 'default', '--since', '1700000000000',
    '--until', '1700003600000', '--json']);
  assert.equal(hours.code, 0, hours.stderr);
  assert.deepEqual(JSON.parse(hours.stdout), usage);
  for (const args of [
    ['tenant', 'create', 'default'], ['tenant', 'update', 'default', '--quota', 'workers=2'],
    ['tenant', 'delete', 'default', '--yes'], ['credential', 'create', '--tenant', 'default'],
    ['tenant', 'get', 'bad-'], ['usage', '--tenant', 'bad-'],
  ]) assert.match((await run(args)).stderr, /tenant id/);
  assert.deepEqual(requests.map(r => [r.method, r.path]), [
    ['GET', '/v1/tenants/default'],
    ['GET', '/v1/tenants/default/usage?from=1700000000000&to=1700003600000&by=hour'],
  ]);
});

test('invalid tenant ids and page sizes never reach the API', async t => {
  const { requests, invoke } = await fixture(t);
  for (const id of ['default', '', '-a', 'a-', 'A', 'a'.repeat(64)])
    assert.match((await invoke(['create', id])).stderr, /tenant id/);
  for (const limit of ['0', '1001', '1e1'])
    assert.match((await invoke(['list', '--limit', limit])).stderr, /--limit/);
  assert.equal(requests.length, 0);
});

test('tenant list follows opaque cursors through empty pages unless a page is requested', async t => {
  const page = { tenants: [], cursor: 'a +/&=' };
  const { requests, invoke } = await fixture(t, url => url.includes('cursor=')
    ? { tenants: [{ id: 'east', name: 'old', status: 'active' }], cursor: '' } : page);
  const result = await invoke(['list']);
  assert.equal(result.code, 0, result.stderr);
  assert.match(result.stdout, /^east +active/);
  assert.deepEqual(requests.map(r => r.path), ['/v1/tenants', '/v1/tenants?cursor=a+%2B%2F%26%3D']);
  assert.deepEqual(JSON.parse((await invoke(['list', '--json'])).stdout), page);
  assert.match((await invoke(['list', '--limit', '1'])).stdout, /next cursor: a /);
  assert.equal((await invoke(['list', '--limit', '1000', '--cursor', page.cursor])).code, 0);
  assert.deepEqual(requests.slice(2).map(r => r.path), [
    '/v1/tenants', '/v1/tenants?limit=1', '/v1/tenants?limit=1000&cursor=a+%2B%2F%26%3D',
  ]);
});

test('tenant list rejects a cursor cycle', { timeout: 10000 }, async t => {
  let count = 0;
  const { invoke } = await fixture(t, () => ({
    tenants: [{ id: 'row-' + count, status: 'active' }], cursor: ['a', 'b', 'a', ''][count++],
  }));
  const result = await invoke(['list']);
  assert.notEqual(result.code, 0);
  assert.match(result.stderr, /invalid tenant list cursor/);
  assert.match(result.stdout, /row-1/);
  assert.doesNotMatch(result.stdout, /row-2/);
  assert.equal(count, 3);
});

test('tenant list refuses a missing continuation before printing the page', async t => {
  const { invoke } = await fixture(t, () => ({ tenants: [{ id: 'orphan', status: 'active' }] }));
  for (const args of [['list'], ['list', '--json']]) {
    const result = await invoke(args);
    assert.notEqual(result.code, 0);
    assert.match(result.stderr, /invalid tenant list cursor/);
    assert.equal(result.stdout, '');
  }
});

test('a slow pipe receives the entire tenant page and continuation', { timeout: 15000 }, async t => {
  const host = ('x'.repeat(60) + '.').repeat(3) + 'example.test';
  const tenants = Array.from({ length: 1000 }, (_, i) => ({
    id: 'east-' + i, status: 'active', hostnames: ['a' + i + '.' + host, 'b' + i + '.' + host],
  }));
  const page = { tenants, cursor: 'more +/' };
  const { invoke } = await fixture(t, () => page);
  const human = await invoke(['list', '--limit', '1000'], 600);
  assert.equal(human.code, 0, human.stderr);
  const lines = human.stdout.trimEnd().split('\n');
  assert.equal(lines.length, 1001);
  for (const [i, row] of tenants.entries())
    assert.deepEqual(lines[i].split(/ +/), [row.id, row.status, row.hostnames.join(',')]);
  assert.equal(lines.at(-1), 'next cursor: ' + page.cursor);
  const json = await invoke(['list', '--limit', '1000', '--json'], 600);
  assert.equal(json.code, 0, json.stderr);
  assert.deepEqual(JSON.parse(json.stdout), page);
});

test('tenant quotas cross the JSON boundary without binary64 rounding', async t => {
  let value;
  const reply = url => {
    const row = '{"id":"east","status":"active","createdAtUnixMs":0,"quotas":{"secretBytes":' + value + '}}';
    return url === '/v1/tenants' ? '{"tenants":[' + row + '],"cursor":""}' : '{"tenant":' + row + '}';
  };
  const { requests, bodies, invoke } = await fixture(t, reply);
  for (value of ['9007199254740991', '9007199254740993', '18446744073709551615']) {
    for (const args of [['list'], ['get', 'east'], ['update', 'east', '--quota', 'secretBytes=' + value]]) {
      const result = await invoke([...args, '--json']);
      assert.equal(result.code, 0, result.stderr);
      assert.equal(result.stdout.match(/"secretBytes":\s*(\d+)/)?.[1], value);
    }
    assert.equal(bodies.at(-1).match(/"secretBytes":(\d+)/)?.[1], value);
    assert.ok((await invoke(['get', 'east'])).stdout.includes('secretBytes=' + value));
  }
  const count = requests.length;
  for (const n of ['0', '18446744073709551616']) {
    const result = await invoke(['update', 'east', '--quota', 'secretBytes=' + n]);
    assert.notEqual(result.code, 0);
  }
  const duplicate = await invoke(['update', 'east', '--quota', 'workers=2', '--quota', 'workers=3']);
  assert.match(duplicate.stderr, /duplicate quota/);
  assert.equal(requests.length, count);
});

test('tenant get and usage preserve large hourly and total counters', async t => {
  const counters = '{"requests":9007199254740993,"egressBytes":9007199254740992,"logLines":18446744073709551615,' +
    '"cpuMs":12.25,"isolateMs":1700}';
  const { run } = await fixture(t, url => url === '/v1/tenants/default'
    ? '{"tenant":{"id":"default","status":"active","createdAtUnixMs":0},"usageLast24h":' + counters + '}'
    : '{"from":0,"to":3600000,"nodes":["a","b"],"rows":[{"hour":0,"tenant":"default",' +
      counters.slice(1) + '],"total":' + counters + '}');
  for (const args of [['tenant', 'get', 'default'], ['usage', '--tenant', 'default'], ['usage', '--all']]) {
    const occurrences = args[0] === 'usage' ? 2 : 1;
    const json = await run([...args, '--json']);
    assert.equal(json.code, 0, json.stderr);
    for (const field of ['"requests": 9007199254740993', '"egressBytes": 9007199254740992',
      '"logLines": 18446744073709551615']) assert.equal(json.stdout.split(field).length - 1, occurrences);
    const human = await run(args);
    assert.equal(human.code, 0, human.stderr);
    const text = '9007199254740993 requests, 12.3 CPU ms, 9007199254740992 egress bytes, ' +
      '18446744073709551615 log lines, 1.7 isolate-seconds';
    assert.equal(human.stdout.split(text).length - 1, occurrences);
    assert.doesNotMatch(human.stdout, /incomplete|unavailable|no recorded hours/);
  }
});

test('usage and tenant get distinguish incomplete, unavailable, empty and zero usage', async t => {
  const partial = { complete: false, requests: JSON.rawJSON('9007199254740993'), cpuMs: 12.25,
    egressBytes: JSON.rawJSON('18446744073709551615'), logLines: 8, isolateMs: 1700 };
  const unavailable = { complete: false, unavailable: true, nodes: 0, nodeRows: 0 };
  const zero = { complete: true, requests: 0, cpuMs: 0, egressBytes: 0, logLines: 0, isolateMs: 0 };
  const partialText = '9007199254740993 requests, 12.3 CPU ms, 18446744073709551615 egress bytes, ' +
    '8 log lines, 1.7 isolate-seconds (incomplete)';
  const zeroText = '0 requests, 0.0 CPU ms, 0 egress bytes, 0 log lines, 0.0 isolate-seconds';
  let detail, range;
  const { run } = await fixture(t, url => url === '/v1/tenants/default' ? detail : range);
  for (const [total, text, hours] of [
    [partial, partialText, [[partial, partialText], [unavailable, 'unavailable']]],
    [unavailable, 'unavailable', [[unavailable, 'unavailable']]],
    [{ complete: true, nodes: 0, nodeRows: 0 }, 'no recorded hours', []],
    [zero, zeroText, [[zero, zeroText]]],
  ]) {
    detail = { tenant: { id: 'default', status: 'active', createdAtUnixMs: 0 }, usageLast24h: total };
    const from = Date.UTC(2026, 0, 1);
    for (const args of [['usage', '--all'], ['usage', '--tenant', 'default'], ['tenant', 'get', 'default']]) {
      const all = args.includes('--all');
      const rows = hours.map(([row], i) => ({ hour: '2026-01-01T0' + i,
        startUnixMs: from + i * 3600000, ...(all && { tenant: 'default' }), ...row }));
      range = { ...(!all && { tenant: 'default' }), from, to: from + 7200000, by: 'hour', nodes: ['a', 'b'], rows, total };
      const human = await run(args);
      assert.equal(human.code, 0, human.stderr);
      const lines = human.stdout.trimEnd().split('\n');
      if (args[0] === 'tenant') assert.equal(lines.at(-1), '  last 24 h: ' + text);
      else assert.deepEqual(lines.slice(1), [
        ...rows.map((row, i) => '  ' + row.hour + (all ? ' default' : '') + '  ' + hours[i][1]), '  total  ' + text,
      ]);
      const json = await run([...args, '--json']);
      assert.equal(json.code, 0, json.stderr);
      assert.equal(json.stdout.trim(), JSON.stringify(args[0] === 'tenant' ? detail : range, null, 2));
    }
  }
});

test('usage reports a tenant filter requirement separately from a storage failure', async t => {
  let status, code, reason;
  const { run } = await fixture(t, (url, response) => {
    response.statusCode = status;
    return { code, reason };
  });
  for ([status, code, reason] of [
    [422, 'USAGE_TENANT_REQUIRED', 'query one tenant at a time'],
    [503, 'STORAGE_UNAVAILABLE', 'cannot read usage'],
  ]) {
    const result = await run(['usage', '--all']);
    assert.notEqual(result.code, 0);
    assert.equal(result.stdout, '');
    assert.ok(result.stderr.includes(code + ': ' + reason), result.stderr);
    assert.equal(result.stderr.includes('cowctl usage --tenant'), status === 422);
  }
});
