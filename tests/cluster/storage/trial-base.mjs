// Read just the revision selected by the Worker list in this disposable
// cluster. The fixture's storage credentials stay in the service mount.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { get } from 'node:http';
import { text } from 'node:stream/consumers';
import { requestShape } from './s3-request.mjs';

const [tenant, revision] = process.argv.slice(2);
assert.match(tenant, /^[a-z0-9-]+$/);
assert.match(revision, /^[1-9][0-9]*$/);
const key = `tenants/${tenant}/manifest/${revision.padStart(20, '0')}`;
const credential = JSON.parse(await readFile('/var/lib/coworkerd-secrets/deploy.json', 'utf8'));
const shape = requestShape('storage', 'GET', key, { credential });
const response = await new Promise((resolve, reject) => {
  get({ host: 'storage', port: 8333, ...shape, signal: AbortSignal.timeout(10000) }, resolve).on('error', reject);
});
assert.equal(response.statusCode, 200, 'read trial base');
const bytes = await text(response);
const manifest = JSON.parse(bytes);
assert.equal(manifest.tenantId, tenant);
assert.equal(manifest.revision, revision);
assert.ok(Object.values(manifest.workers).every(w => Object.keys(w.secrets).length === 0));
process.stdout.write(bytes);
