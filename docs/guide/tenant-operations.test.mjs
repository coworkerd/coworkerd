// Run from the repository root with node --test docs/guide/tenant-operations.test.mjs.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';

const read = name => readFileSync(new URL(name, import.meta.url), 'utf8');
const guide = read('install.md');
const release = read('../releases/0.7.0.md');

function section(title) {
  const block = guide.split(/^#{2,4} /m).find(text => text.startsWith(title + '\n'));
  assert.ok(block, title);
  return block;
}

function example(block, language) {
  const text = block.split('```' + language + '\n')[1]?.split('\n```')[0];
  assert.ok(text, 'missing ' + language + ' example');
  return text;
}

test('fresh setup uses the selected endpoint, bucket and persistent proposal', () => {
  const setup = section('Fresh setup for 0.7');
  const command = example(setup, 'bash').replace(/\\\n/g, '').split(/\s+/);
  assert.deepEqual(command, [
    'coworkerd-apiserver', 'tool', 'init',
    '--storage-endpoint', '"$COWORKERD_STORAGE_ENDPOINT"',
    '--storage-bucket', '"$COWORKERD_STORAGE_BUCKET"',
    '--setup-file', '"$SETUP_FILE"',
  ]);
  const verification = setup.split('\n').find(line => line.startsWith('| Only the proposal line'));
  assert.match(verification, /Never send another marker PUT/);
  assert.match(setup, /standard error.*including its final newline/);
});

test('node grants cover tenant reads and exclude credentials and desired state writes', () => {
  const policy = section('Tenant storage permissions in 0.7');
  const grants = {};
  for (const row of policy.split('\n').filter(line => line.startsWith('| `'))) {
    const [, paths, access] = row.split('|');
    for (const [, key] of paths.matchAll(/`([^`]+)`/g)) {
      assert.ok(!(key in grants), 'duplicate grant for ' + key);
      grants[key] = access.trim();
    }
  }
  assert.deepEqual(grants, {
    'cluster/bucket': 'Read', 'cluster/format/1': 'Read', 'cluster/format/do-root-1': 'Read',
    'cluster/features/': 'Read and list', 'cluster/changes/': 'Read and list',
    'cluster/retired-nodes/': 'Read', 'tenant-ids/': 'Read', 'namespaces/': 'Read',
    'hostnames/': 'Read and list', 'tenants/': 'Read and list', 'credentials/': 'None',
  });
});

const usage = section('Usage retention and export in 0.7');

test('retention examples and release warning match the 31-day limit', () => {
  const hours = 31 * 24;
  const rows = [...usage.matchAll(/^\| (\d+) \| (\d+) \|$/gm)].map(([, a, b]) => [+a, +b]);
  assert.deepEqual(rows.map(([configured]) => configured), [0, 24, hours, hours + 1]);
  for (const [configured, effective] of rows) {
    assert.equal(effective, configured > 0 && configured <= hours ? configured : hours);
  }
  for (const doc of [usage, release]) {
    const prose = doc.replace(/\s+/g, ' ');
    assert.match(prose, /Zero no longer means unlimited retention/);
    assert.match(prose, /744 hours \(31 days\)/);
    assert.match(prose, /Export within 31 days/);
  }
});

test('the usage export selects exactly 1 May 2026 UTC with an exclusive end', () => {
  const [request, query] = example(usage, 'http').split('?');
  assert.equal(request, 'GET /v1/tenants/acme/usage');
  assert.deepEqual([...new URLSearchParams(query)], [
    ['from', String(Date.UTC(2026, 4, 1))], ['to', String(Date.UTC(2026, 4, 2))], ['by', 'hour'],
  ]);
});

test('the export warns about a failed request above the unsigned 64-bit limit', () => {
  const prose = usage.replace(/\s+/g, ' ');
  const limit = prose.match(/whole request to fail with no total if any required sum exceeds ([0-9,]+)/);
  assert.ok(limit);
  assert.equal(BigInt(limit[1].replaceAll(',', '')), (1n << 64n) - 1n);
  assert.match(prose, /including the tenant detail request/);
});

test('deployment confirmation preserves the published position beyond 2^53', () => {
  const status = section('Checking a tenant deployment in 0.7');
  const {revision, change} = JSON.parse(example(status, 'json'));
  assert.match(change.writer, /^[0-9a-f]{16}$/);
  assert.match(change.sequence, /^[1-9][0-9]*$/);
  assert.notEqual(change.sequence, String(Number(change.sequence)));
  assert.notEqual(change.sequence, revision);
  const [request, query] = example(status, 'http').split('?');
  assert.equal(request, 'GET /v1/tenants/acme/deployment');
  assert.deepEqual([...new URLSearchParams(query)], [['writer', change.writer], ['sequence', change.sequence]]);
});
