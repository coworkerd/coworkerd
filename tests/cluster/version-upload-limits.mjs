import assert from 'node:assert/strict';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { json, request } from './cluster.mjs';

// Use the real package converter, then submit the archive through the public upload API.
// This also lets the tests exercise manifest fields independently of cowctl's options.
async function packageVersion(cluster, tenant, worker, version, source) {
  const { adapt } = await import('../../cli/adapter.mjs');
  const directory = join(cluster.directory, `${tenant.name}-${worker}-${version}-package`);
  const output = join(directory, 'output');
  await mkdir(directory, { recursive: true });
  await writeFile(join(directory, 'index.js'), source);
  const config = join(directory, 'wrangler.json');
  await writeFile(config, JSON.stringify({ name: worker, main: 'index.js', compatibility_date: '2026-10-01' }));
  await adapt({ config, output, workerId: worker, versionId: version });
  const manifest = JSON.parse(await readFile(join(output, 'manifest.json'), 'utf8'));
  manifest.routes = [];
  await writeFile(join(output, 'manifest.json'), JSON.stringify(manifest));
  const archive = join(directory, 'package.tar');
  await cluster.command('tar', ['--format=ustar', '-cf', archive, '-C', output, 'manifest.json', worker],
    { env: { COPYFILE_DISABLE: '1' } });
  return readFile(archive);
}

const cpuLoad = `
  let result = 1;
  for (let i = 0; i < 50_000_000; ++i) result = Math.imul(result ^ i, 16777619);
  export default { fetch() { return new Response(String(result)); } };
`;
const memoryLoad = `
  const retained = new Uint8Array(64 * 1024 * 1024);
  retained.fill(1);
  export default { fetch() { return new Response(String(retained.length)); } };
`;

export async function trialLoadLimits(cluster) {
  const tenant = await cluster.tenant('trial-limits');
  for (const [worker, source, low, high, limit] of [
    ['cpu', cpuLoad, { cpuMs: 1, memoryMiB: 128 }, { cpuMs: 2000, memoryMiB: 128 }, 'cpu'],
    ['memory', memoryLoad, { cpuMs: 2000, memoryMiB: 16 }, { cpuMs: 2000, memoryMiB: 128 }, 'memory'],
  ]) {
    await checkTrialLimits(cluster, tenant, worker, source, low, high, limit);
  }
}

async function checkTrialLimits(cluster, tenant, worker, source, low, high, limit) {
  const path = `${tenant.path}/workers/${worker}`;
  const response = await fetch(`${cluster.urls.apiserver}${path}/versions/v1`, {
    method: 'PUT', headers: { authorization: `Bearer ${tenant.token}`, 'content-type': 'application/x-tar' },
    body: await packageVersion(cluster, tenant, worker, 'v1', source), signal: AbortSignal.timeout(30000),
  });
  json({ status: response.status, text: await response.text() }, 200, 'stage a version without activating');
  const before = await cluster.api(path, { token: tenant.token });
  const version = before.versions.find(entry => entry.versionId === 'v1');
  assert.ok(version);
  const body = {
    workerId: `${tenant.name}/${worker}`, versionId: 'v1', definitionHash: version.definitionHash,
    contentHash: version.contentHash, routed: true,
  };
  const trial = async limits => json(await request(cluster.urls[cluster.nodes[0]], '/__coworkerd/trial-load', {
    method: 'POST', token: cluster.management, body: { ...body, limits }, timeout: 10000,
  }), 200, 'trial with prospective limits');
  for (const limits of [null, { cpuMs: 0 }, { memoryMiB: -1 }, { cpuMs: 1.5 }, { other: 1 }]) {
    json(await request(cluster.urls[cluster.nodes[0]], '/__coworkerd/trial-load', {
      method: 'POST', token: cluster.management, body: { ...body, limits },
    }), 400, 'malformed prospective limits');
  }
  const refused = await trial(low);
  assert.equal(refused.ok, false, JSON.stringify(refused));
  assert.equal(refused.category, 'LIMIT_EXCEEDED', JSON.stringify(refused));
  assert.equal(refused.limit, limit, JSON.stringify(refused));
  const accepted = await trial(high);
  assert.equal(accepted.ok, true, JSON.stringify(accepted));
  const after = await cluster.api(path, { token: tenant.token });
  assert.deepEqual(after, before, 'trial-only limits must not change the active version or Worker limits');
}
