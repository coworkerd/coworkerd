import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { eventually, json, request } from './cluster.mjs';

// Use the real package converter, then submit the archive through the public upload API.
// This also lets the tests exercise manifest fields independently of cowctl's options.
let packageSequence = 0;
async function buildVersion(cluster, tenant, worker, version, source, limits, edit = () => {}) {
  const { adapt } = await import('../../cli/adapter.mjs');
  const directory = join(cluster.directory, `${tenant.name}-${worker}-${version}-package-${++packageSequence}`);
  const output = join(directory, 'output');
  await mkdir(directory, { recursive: true });
  await writeFile(join(directory, 'index.js'), source);
  const config = join(directory, 'wrangler.json');
  await writeFile(config, JSON.stringify({ name: worker, main: 'index.js', compatibility_date: '2026-10-01' }));
  await adapt({ config, output, workerId: worker, versionId: version });
  const manifest = JSON.parse(await readFile(join(output, 'manifest.json'), 'utf8'));
  manifest.routes = [];
  if (limits !== undefined) manifest.workers[0].limits = limits;
  edit(manifest);
  await writeFile(join(output, 'manifest.json'), JSON.stringify(manifest));
  const archive = join(directory, 'package.tar');
  await cluster.command('tar', ['--format=ustar', '-cf', archive, '-C', output, 'manifest.json', worker],
    { env: { COPYFILE_DISABLE: '1' } });
  return { output, archive: await readFile(archive) };
}
async function packageVersion(...args) { return (await buildVersion(...args)).archive; }


export async function versionUploadLimits(cluster, suffix = '') {
  const tenant = await cluster.tenant(`upload-limits${suffix}`, { maxWorkerCpuMs: 3000, maxWorkerMemoryMiB: 256 });
  await cluster.api(tenant.path, { method: 'PATCH', body: { defaultLimits: { cpuMs: 1, memoryMiB: 128 } } });
  const read = worker => cluster.api(`${tenant.path}/workers/${worker}`, { token: tenant.token });
  const activate = (worker, version, body, status = 200) => cluster.api(`${tenant.path}/workers/${worker}/versions/${version}:activate`,
    { method: 'POST', token: tenant.token, body, status, timeout: 15000 });
  const upload = async (worker, version, source, limits, activated = true, status = 200, edit) => {
    const archive = await packageVersion(cluster, tenant, worker, version, source, limits, edit);
    const response = await fetch(`${cluster.urls.apiserver}${tenant.path}/workers/${worker}/versions/${version}?activate=${activated}`, {
      method: 'PUT', headers: { authorization: `Bearer ${tenant.token}`, 'content-type': 'application/x-tar' },
      body: archive, signal: AbortSignal.timeout(30000),
    });
    return json({ status: response.status, text: await response.text() }, status, `upload ${worker}@${version}`);
  };
  const good = { cpuMs: 2000, memoryMiB: 256 };
  const assertLoadFailed = answer => {
    assert.equal(answer.code, 'LOAD_FAILED', JSON.stringify(answer));
    assert.equal(answer.category, 'LIMIT_EXCEEDED', JSON.stringify(answer));
  };
  // First upload: no administrator change to defaults between the failure and success.
  assertLoadFailed(await upload('first', 'v1', cpuLoad, undefined, true, 422));
  assert.equal((await cluster.api(`${tenant.path}/workers/first`, { token: tenant.token, status: 404 })).code, 'WORKER_NOT_FOUND');
  await upload('first', 'v1', cpuLoad, good);
  let state = await read('first');
  assert.equal(state.activeVersion, 'v1');
  assert.deepEqual(state.limits, good);
  // Later upload without limits must trial under the Worker's own limits, not the 1 ms tenant default.
  await upload('first', 'v2', cpuLoad);
  assert.deepEqual((await read('first')).limits, good);
  await cluster.api(`${tenant.path}/workers/first`, { method: 'PATCH', token: tenant.token, body: { limits: { cpuMs: 2500 } } });
  await activate('first', 'v1', {});
  assert.deepEqual((await read('first')).limits, { cpuMs: 2500 }, 'rollback preserves PATCH limits');
  await activate('first', 'v1', { limits: good });
  assert.deepEqual((await read('first')).limits, good, 'same-version activation applies changed limits');
  assert.equal((await activate('first', 'v1', { limits: good })).unchanged, true);
  assert.equal((await activate('first', 'v1', {})).unchanged, true);
  state = await read('first');
  const refused = await upload('first', 'broken', 'throw new Error("load refused"); export default { fetch() {} };', { cpuMs: 3000 }, true, 422);
  assert.equal(refused.code, 'LOAD_FAILED');
  assert.deepEqual(await read('first'), state, 'failed trial preserves pointer, limits and published versions');
  assertLoadFailed(await activate('first', 'v1', { limits: {} }, 422));
  assert.deepEqual(await read('first'), state, 'reset to inherited budget must pass a trial before changing state');
  const extra = await upload('first', 'extra', cpuLoad, good, true, 400,
    manifest => manifest.workers.push({ workerId: 'other', limits: good }));
  assert.equal(extra.code, 'INVALID_REQUEST');
  assert.match(extra.reason, /limits may only name Worker/);
  assert.deepEqual(await read('first'), state);
  await cluster.api(`${tenant.path}/workers/other`, { token: tenant.token, status: 404 });
  // Staging cannot save prospective limits or create a Worker on a rejected upload.
  const staging = await upload('staged', 'v1', cpuLoad, good, false, 400);
  assert.equal(staging.code, 'INVALID_REQUEST');
  await cluster.api(`${tenant.path}/workers/staged`, { token: tenant.token, status: 404 });
  await upload('staged', 'v1', cpuLoad, undefined, false);
  const staged = await read('staged');
  assertLoadFailed(await activate('staged', 'v1', {}, 422));
  assert.deepEqual(await read('staged'), staged);
  await activate('staged', 'v1', { limits: good });
  assert.deepEqual((await read('staged')).limits, good);
  // Upload, explicit activation and PATCH use the same ceiling and error code.
  for (const limits of [{ cpuMs: 3001 }, { memoryMiB: 257 }]) {
    const patch = await cluster.api(`${tenant.path}/workers/first`, { method: 'PATCH', token: tenant.token, body: { limits }, status: 422 });
    const activation = await activate('first', 'v1', { limits }, 422);
    const uploaded = await upload('first', 'over', cpuLoad, limits, true, 422);
    assert.equal(patch.code, 'QUOTA_EXCEEDED');
    assert.deepEqual(activation, patch);
    assert.deepEqual(uploaded, patch);
  }
  for (const limits of [null, [], { cpuMs: 0 }, { memoryMiB: -1 }, { cpuMs: 1.5 }]) {
    assert.equal((await activate('first', 'v1', { limits }, 400)).code, 'INVALID_REQUEST');
  }
  assert.deepEqual(await read('first'), state);
  const cli = join(cluster.directory, `${tenant.name}-cli`);
  await mkdir(cli);
  await writeFile(join(cli, 'index.js'), cpuLoad);
  await writeFile(join(cli, 'wrangler.json'), JSON.stringify({ name: 'cli', main: 'index.js',
    compatibility_date: '2026-10-01', limits: { cpu_ms: 2000 } }));
  await writeFile(join(cli, 'cowctl.json'), JSON.stringify({ tenant: tenant.name, worker: 'cli', controlPlane: cluster.urls.apiserver }));
  await cluster.runCowctl(['deploy', '--version', 'v1', '--memory-mib', '256', '--no-wait'], { cwd: cli, token: tenant.token });
  assert.deepEqual((await read('cli')).limits, good);
  await assert.rejects(cluster.runCowctl(['deploy', '--version', 'v2', '--no-activate'], { cwd: cli, token: tenant.token }),
    /upload without activation takes no limits/);
  assert.equal((await read('cli')).versions.length, 1);
  await cluster.api(tenant.path, { method: 'PATCH', body: { defaultLimits: { cpuMs: 2000, memoryMiB: 16 } } });
  assertLoadFailed(await upload('memory', 'v1', memoryLoad, undefined, true, 422));
  await upload('memory', 'v1', memoryLoad, { memoryMiB: 128 });
  assert.deepEqual((await read('memory')).limits, { memoryMiB: 128 }, 'memory-only upload persists its limit');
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

// The operations tool uses the activation's real plan/trial/write path and its existing pause option.
// Wait for its post-trial marker before changing the tenant, rather than racing a sleep against startup.
async function pausedWrite(cluster, tenant, output, trialCount, duringPause) {
  const name = `${cluster.project}-limits-write`;
  const args = cluster.composeArgs(['run', '--rm', '-T', '--no-deps', '--name', name, 'tool', 'upsert',
    '--tenant', tenant.name, '--manifest', '/work/manifest.json', '--pause-before-flip-ms', '5000']);
  const child = spawn('docker', args, { cwd: cluster.directory,
    env: { ...cluster.env, COWORKERD_PROJECT_DIR: output }, stdio: ['ignore', 'pipe', 'pipe'] });
  let stdout = '', stderr = '', finished = false;
  child.stdout.on('data', bytes => { stdout += bytes; });
  child.stderr.on('data', bytes => { stderr += bytes; });
  const done = new Promise(resolve => {
    child.once('error', error => { stderr += error.message; });
    child.once('close', (code, signal) => { finished = true; resolve({ code, signal }); });
  });
  const timeout = setTimeout(() => child.kill('SIGTERM'), 30000);
  try {
    await eventually('deployment reaches its post-trial pause', async () => {
      assert.equal(finished, false, stderr + stdout);
      assert.ok(stderr.includes(`deployment paused before write; trial-loaded-workers: ${trialCount}`), stderr);
    }, { timeout: 20000, interval: 20 });
    await duringPause();
    assert.equal(finished, false, 'the concurrent update must finish before the paused writer');
    const result = await done;
    assert.equal(result.signal, null, stderr);
    return { ...result, stdout, stderr };
  } finally {
    clearTimeout(timeout);
    if (!finished) {
      await cluster.command('docker', ['rm', '-f', name], { cleanup: true }).catch(() => {});
      child.kill('SIGTERM');
      await done;
    }
  }
}

export async function versionActivationConcurrency(cluster) {
  const tenant = await cluster.tenant('activation-concurrency', { maxWorkerCpuMs: 3000, maxWorkerMemoryMiB: 256 });
  const source = 'export default { fetch() { return new Response("limits"); } };';
  const read = () => cluster.api(`${tenant.path}/workers/app`, { token: tenant.token });
  const patch = cpuMs => cluster.api(`${tenant.path}/workers/app`, { method: 'PATCH', token: tenant.token,
    body: { limits: { cpuMs } } });
  const first = await buildVersion(cluster, tenant, 'app', 'v1', source, { cpuMs: 2000 });
  const uploaded = await fetch(`${cluster.urls.apiserver}${tenant.path}/workers/app/versions/v1?activate=true`, {
    method: 'PUT', headers: { authorization: `Bearer ${tenant.token}`, 'content-type': 'application/x-tar' },
    body: first.archive, signal: AbortSignal.timeout(15000),
  });
  json({ status: uploaded.status, text: await uploaded.text() }, 200, 'initial concurrency fixture');

  let afterPatch;
  const next = await buildVersion(cluster, tenant, 'app', 'v2', source);
  const conflict = await pausedWrite(cluster, tenant, next.output, 1, async () => {
    await patch(2500); afterPatch = await read();
  });
  assert.notEqual(conflict.code, 0, conflict.stdout);
  assert.match(conflict.stderr, /activation limits changed during trial load/);
  assert.deepEqual(await read(), afterPatch, 'a changed inherited budget leaves no activation/version write');

  const limited = await buildVersion(cluster, tenant, 'app', 'v2', source, { cpuMs: 2000 });
  const ceiling = await pausedWrite(cluster, tenant, limited.output, 1, async () => {
    await cluster.api(tenant.path, { method: 'PATCH', body: { quotas: { maxWorkerCpuMs: 1000 } } });
  });
  assert.notEqual(ceiling.code, 0, ceiling.stdout);
  assert.match(ceiling.stderr, /maxWorkerCpuMs:.*above tenant.*ceiling of 1000 ms/);
  assert.deepEqual(await read(), afterPatch, 'a lowered ceiling refuses the actual manifest write');

  await cluster.api(tenant.path, { method: 'PATCH', body: { quotas: { maxWorkerCpuMs: 3000 } } });
  const routes = await buildVersion(cluster, tenant, 'app', 'v1', source, undefined,
    manifest => { manifest.routes = [{ host: '*', pathPrefix: `/${tenant.name}/after`, workerId: 'app' }]; });
  const skipped = await pausedWrite(cluster, tenant, routes.output, 0, () => patch(2100));
  assert.equal(skipped.code, 0, skipped.stderr + skipped.stdout);
  assert.deepEqual(JSON.parse(skipped.stdout).trial.versions, [], 'same-definition route change skips trial');
  await eventually('skipped-trial route update preserves concurrent Worker limits', async () => {
    const state = await read();
    assert.equal(state.activeVersion, 'v1');
    assert.deepEqual(state.limits, { cpuMs: 2100 });
    assert.equal(state.versions.length, 1);
    assert.ok(state.routes.some(route => route.pathPrefix === `/${tenant.name}/after`));
  });
}
