import assert from 'node:assert/strict';
import { fileURLToPath } from 'node:url';

// Direct trials must name a particular process and must never publish.
// Take the pins and the revision together, then read that immutable base.
export async function directTrial(cluster, node, tenant, worker, label) {
  const view = await cluster.api(`${tenant.path}/workers`, { token: tenant.token });
  const storage = fileURLToPath(new URL('./storage/', import.meta.url));
  const bytes = await cluster.command('docker', [
    'run', '--rm', '--network', `${cluster.project}_backend`, '--user', '10001:10001',
    '--mount', `type=volume,source=${cluster.project}_secrets,target=/var/lib/coworkerd-secrets,volume-subpath=apiserver,readonly`,
    '-v', `${storage}trial-base.mjs:/trial-base.mjs:ro`, '-v', `${storage}s3-request.mjs:/s3-request.mjs:ro`,
    'node:22-trixie', 'node', '/trial-base.mjs', tenant.name, view.revision,
  ]);
  const proposal = trialProposal(view, bytes, worker, label);
  return async limits => {
    const response = await fetch(cluster.urls[node] + '/__coworkerd/trial-load', {
      method: 'POST', signal: AbortSignal.timeout(10000),
      headers: { authorization: `Bearer ${cluster.management}`, 'content-type': 'application/x-ndjson' },
      body: proposal(limits),
    });
    return { status: response.status, text: await response.text() };
  };
}

function trialProposal({ revision, workers }, bytes, worker, label) {
  const edit = JSON.parse(bytes);
  assert.ok(JSON.stringify(edit) === bytes, 'trial fixture must preserve canonical manifest bytes');
  assert.equal(edit.revision, revision);
  const target = workers.find(w => w.workerId === `${edit.tenantId}/${worker}`);
  const versionId = label ?? target.activeVersion;
  const { definitionHash, contentHash } = target.versions.find(v => v.versionId === versionId);
  const entry = edit.workers[worker];
  assert.equal(entry.versions[versionId].definitionHash, definitionHash);
  const active = entry.active;
  // ActivationTrial uses an exact numeric header and the next revision's
  // string in the manifest. Keep the computation of the selected base.
  const header = `{"workerId":${JSON.stringify(target.workerId)},"contentHash":${JSON.stringify(contentHash)},` +
    `"revision":${BigInt(revision)},"timeoutMs":5000}`;
  edit.revision = String(BigInt(revision) + 1n);
  return (limits = active.limits) => {
    entry.active = { versionId, definitionHash, limits };
    return header + '\n' + JSON.stringify(edit);
  };
}
