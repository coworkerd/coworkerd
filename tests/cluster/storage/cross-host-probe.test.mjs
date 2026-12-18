import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const exec = promisify(execFile);
const probe = fileURLToPath(new URL('./cross-host-probe.mjs', import.meta.url));

test('product readback compares tenant facts and publications only after complete listings', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'storage-probe-'));
  const config = join(dir, 'config.json');
  const keys = ['tenant-ids/cow318', 'tenants/cow318/manifest/00000000000000000002',
    'cluster/changes/0123456789abcdef/00000000000000000003', 'do/example/epochs/1'];
  let truncated = false;
  const reads = [];
  const server = createServer((req, res) => {
    const url = new URL(req.url, 'http://localhost');
    const prefix = url.searchParams.get('prefix');
    if (prefix) {
      const items = keys.filter(k => k.startsWith(prefix)).map(k => `<Contents><Key>${k}</Key></Contents>`);
      return res.end(`<ListBucketResult><IsTruncated>${truncated}</IsTruncated>${items.join('')}</ListBucketResult>`);
    }
    const key = url.pathname.slice('/coworkerd/'.length);
    reads.push(key);
    res.end(key);
  });
  t.after(async () => {
    server.close();
    await rm(dir, { recursive: true, force: true });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  await writeFile(config, JSON.stringify({ ports: [server.address().port] }));
  const run = () => exec(process.execPath, [probe, config, 'product-revisions']);
  const report = JSON.parse((await run()).stdout);
  assert.ok(report.equalListings && report.equalBodies);
  assert.deepEqual(reads.splice(0).sort(), keys.toSorted());
  truncated = true;
  await assert.rejects(run(), e => e.code === 1 && JSON.parse(e.stdout).equalListings === false);
  assert.deepEqual(reads, []);
});
