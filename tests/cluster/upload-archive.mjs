import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { eventually, request } from './cluster.mjs';

const exec = promisify(execFile);
const example = fileURLToPath(new URL('../../examples/upload-archive/upload.py', import.meta.url));

export async function uploadArchive(cluster) {
  const tenant = await cluster.tenant('archive-example');
  const source = join(cluster.directory, 'archive-example.js');
  const expected = 'An archive without cowctl: café 牛\n';
  await writeFile(source, `export default { fetch() { return new Response(${JSON.stringify(expected)}); } };\n`);
  const args = [example, source, '--url', cluster.urls.apiserver, '--tenant', tenant.name,
    '--worker', 'hello', '--version', 'v1'];
  // The second upload exercises the documented retry with the identical archive and options.
  for (let attempt = 0; attempt < 2; ++attempt) {
    const { stdout, stderr } = await exec('python3', args, {
      signal: cluster.signal, timeout: 70000, env: { ...process.env, COWCTL_TOKEN: tenant.token },
    });
    assert.equal(stderr, '');
    const uploaded = JSON.parse(stdout);
    assert.equal(uploaded.activated, true);
    assert.equal(uploaded.workerId, `${tenant.name}/hello`);
    assert.equal(uploaded.versionId, 'v1');
    assert.equal(uploaded.files, 3);
    const state = await cluster.api(`${tenant.path}/workers/hello`, { token: tenant.token });
    assert.equal(state.activeVersion, 'v1');
    assert.deepEqual(state.versions.map(version => version.versionId), ['v1']);
  }
  await writeFile(source, 'export default { fetch() { return new Response("changed"); } };\n');
  await assert.rejects(exec('python3', args, {
    signal: cluster.signal, timeout: 70000, env: { ...process.env, COWCTL_TOKEN: tenant.token },
  }), error => {
    assert.match(error.stderr, /HTTP 409:.*VERSION_EXISTS/);
    assert.doesNotMatch(error.stderr, /write may have applied/);
    return true;
  });
  for (const node of cluster.nodes) {
    await eventually(`archive example served by ${node}`, async () => {
      const response = await request(cluster.urls[node], `/${tenant.name}/hello`);
      assert.equal(response.status, 200, response.text);
      assert.equal(response.text, expected);
    });
  }
}
