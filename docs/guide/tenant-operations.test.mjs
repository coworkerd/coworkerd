// Run from the repository root with node --test docs/guide/tenant-operations.test.mjs.
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';

const read = name => readFileSync(new URL(name, import.meta.url), 'utf8');
const guide = read('install.md');
const release = read('../releases/0.7.0.md');
const prose = text => text.replace(/\s+/g, ' ');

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

function table(block, header) {
  const matches = block.split('\n\n').filter(text => text.startsWith(header + '\n'));
  assert.equal(matches.length, 1, header);
  const [, separator, ...rows] = matches[0].split('\n');
  const width = header.split('|').length - 2;
  assert.equal(separator, '|' + ' --- |'.repeat(width));
  return rows.map(row => {
    const cells = row.split('|').map(s => s.trim());
    assert.equal(cells.length, width + 2, row);
    assert.equal(cells.shift(), '', row);
    assert.equal(cells.pop(), '', row);
    return cells;
  });
}

test('fresh setup uses the selected endpoint, bucket and persistent proposal', () => {
  const setup = section('Fresh setup for 0.7');
  const command = example(setup, 'bash').replace(/\\\n/g, '');
  assert.doesNotMatch(command, /[\r\n]/);
  assert.deepEqual(command.split(/[ \t]+/), [
    'coworkerd-apiserver', 'tool', 'init',
    '--storage-endpoint', '"$COWORKERD_STORAGE_ENDPOINT"',
    '--storage-bucket', '"$COWORKERD_STORAGE_BUCKET"',
    '--setup-file', '"$SETUP_FILE"',
  ]);
  const outcomes = table(setup, '| Saved state | What a retry can do |');
  assert.equal(outcomes.length, 3);
  const [pending, sent, missing] = outcomes;
  assert.match(pending[0], /complete `pending` line$/);
  assert.equal(pending[1], 'Try first use again with the original id.');
  assert.match(sent[0], /^Only the proposal line remains/);
  assert.match(sent[1], /^Check the marker against the saved format and id\. Never send another marker PUT\./);
  assert.match(missing[0], /marker is missing/);
  assert.match(missing[1], /^Keep the reservation\./);
  assert.match(prose(setup), /standard error before dispatch, verbatim including its final newline\./);
});

test('node grants cover tenant reads and exclude credentials and desired state writes', () => {
  const policy = section('Tenant storage permissions in 0.7');
  const grants = {};
  const rows = table(policy, '| Object or prefix | Node access | Purpose |');
  const probes = table(policy, '| Identity | Temporary keys | What the check establishes |');
  assert.deepEqual(probes.map(([identity]) => identity), ['Deploy', 'Node', 'Node']);
  assert.equal(policy.split('\n').filter(line => line.includes('|')).length, rows.length + probes.length + 4);
  for (const [paths, access] of rows) {
    for (const path of paths.split(', ')) {
      const name = path.match(/^`([^`]+)`$/);
      assert.ok(name, 'unparsed grant ' + path);
      const key = name[1];
      assert.ok(!(key in grants), 'duplicate grant for ' + key);
      grants[key] = access;
    }
  }
  assert.deepEqual(grants, {
    'cluster/bucket': 'Read', 'cluster/format/1': 'Read', 'cluster/format/do-root-1': 'Read',
    'cluster/features/': 'Read and list', 'cluster/changes/': 'Read and list',
    'cluster/retired-nodes/': 'Read and list', 'tenant-ids/': 'Read', 'namespaces/': 'Read',
    'hostnames/': 'Read and list', 'tenants/': 'Read and list', 'credentials/': 'None',
  });
});

const usage = section('Usage retention and export in 0.7');

test('retention examples and release warning match the 31-day limit', () => {
  const hours = 31 * 24;
  const rows = table(usage, '| Configured hours | Effective hours |');
  assert.deepEqual(rows.map(([configured]) => configured), ['0', '24', '744', '745']);
  for (const [configured, effective] of rows) {
    const requested = Number(configured);
    assert.equal(effective, String(requested > 0 && requested <= hours ? requested : hours));
  }
  const entries = guide.split('\n').filter(row => row.startsWith('| `usage.retentionHours` |'));
  assert.equal(entries.length, 1);
  assert.match(entries[0], /^\| `usage\.retentionHours` \| `744` \| In 0\.7, `0` and values above `744` mean 744 hours\. Export within 31 days /);
  assert.match(prose(release), /Values of `0` or above `744` both select 744 hours\. Export within 31 days /);
  for (const doc of [usage, release]) {
    assert.match(prose(doc), /Zero no longer means unlimited retention\./);
    assert.match(prose(doc), /744 hours \(31 days\)/);
    assert.match(prose(doc), /Export within 31 days/);
  }
});

test('a sealed hour stays closed across a shorter window and a restart with longer retention', () => {
  const sweeps = table(usage, '| Sweep time | Configured hours | First retained hour |');
  assert.deepEqual(sweeps.map(([, hours]) => hours), ['48', '24', '48', '48']);
  const hour = 3600000;
  let first = 0;
  for (const [at, hours, retained] of sweeps) {
    const candidate = (Math.floor(Date.parse(at.replace(' ', 'T') + 'Z') / hour) - Number(hours)) * hour;
    first = Math.max(first, candidate);
    assert.equal(retained, new Date(first).toISOString().slice(0, 16).replace('T', ' '));
  }
});

test('the usage export selects exactly 1 May 2026 UTC with an exclusive end', () => {
  const from = Date.UTC(2026, 4, 1), to = Date.UTC(2026, 4, 2);
  assert.equal(example(usage, 'http'), 'GET /v1/tenants/acme/usage?from=' + from + '&to=' + to + '&by=hour');
});

test('the export warns about a failed request above the unsigned 64-bit limit', () => {
  const max = ((1n << 64n) - 1n).toLocaleString('en-US');
  const rule = 'The 0.7 contract requires the whole request to fail with no total if any required sum exceeds ' +
      max + '. This applies to a sum across nodes or hours, including the tenant detail request.';
  assert.ok(prose(usage).includes(rule), rule);
});

test('tenant reads recheck the deletion mark after listing revisions', () => {
  const state = section('Tenant state and routes in 0.7');
  const steps = state.replace(/\n {3}/g, ' ').split('\n').filter(line => /^\d+\. /.test(line));
  assert.equal(steps.length, 3);
  assert.match(steps[0], /^1\. Verify the registration `tenant-ids\/acme` and check for `tenant-ids\/acme\.deleted`\./);
  assert.equal(steps[1], '2. List `tenants/acme/manifest/` to the end. Read the highest ten-digit revision, then ' +
    'list later names. Follow any higher revision and repeat until none is newer.');
  assert.match(steps[2], /^3\. Check `tenant-ids\/acme\.deleted` again after the final listing\./);
  assert.match(prose(usage), /Export before deleting a tenant\./);
});

test('deployment confirmation preserves the published position beyond 2^53', () => {
  const status = section('Checking a tenant deployment in 0.7');
  const {revision, change} = JSON.parse(example(status, 'json'));
  assert.match(change.writer, /^[0-9a-f]{16}$/);
  assert.match(change.sequence, /^[1-9][0-9]*$/);
  assert.notEqual(change.sequence, String(Number(change.sequence)));
  assert.notEqual(change.sequence, revision);
  assert.equal(example(status, 'http'),
      'GET /v1/tenants/acme/deployment?writer=' + change.writer + '&sequence=' + change.sequence);
});
