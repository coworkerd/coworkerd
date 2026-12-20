// Runs on the disposable project's backend. The fixture may start an
// upload or mark a namespace. Only the product can finish cleanup.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { requestShape } from './storage/s3-request.mjs';
import { parseListing } from './storage/bucket-fill-client.mjs';

const credential = JSON.parse(await readFile('/store/deploy.json', 'utf8'));
async function send(method, key, query) {
  const { path, headers } = requestShape('storage', method, key, { credential, query });
  const res = await fetch('http://storage:8333' + path, {
    headers, method, redirect: 'error', signal: AbortSignal.timeout(10000),
  });
  assert.equal(res.status, 200, method + ' fixture storage returned ' + res.status);
  return res.text();
}

async function listing(prefix, query, kind) {
  const xml = await send('GET', '', { prefix, ...query });
  assert.ok(xml.includes('<' + kind), 'missing ' + kind);
  // This small, isolated fixture fits on a single page. Never accept a
  // partial view as proof that a directory or its uploads are gone.
  assert.match(xml, /<IsTruncated>false<\/IsTruncated>/);
  const { keys } = parseListing(xml);
  assert.ok(keys.every(key => key.startsWith(prefix)));
  return keys;
}

const [action, prefix] = process.argv.slice(2);
if (action === 'mark') {
  assert.match(prefix, /^[0-9a-f]{64}$/);
  const body = JSON.stringify({ format: 2, namespaceId: prefix, deletedAtUnixMs: Date.now() });
  const { path, headers } = requestShape('storage', 'PUT', 'namespaces/' + prefix + '.deleted',
    { credential, body, condition: { name: 'if-none-match', value: '*' } });
  const reply = await fetch('http://storage:8333' + path, {
    method: 'PUT', headers, body, redirect: 'error', signal: AbortSignal.timeout(5000),
  });
  assert.equal(reply.status, 200, 'T3: namespace mark');
} else {
  if (action === 'start') {
    assert.match(prefix, /^do\/[0-9a-f]{64}\/$/);
    const xml = await send('POST', prefix + 'unfinished', { uploads: '' });
    assert.ok(/<UploadId>[^<]+<\/UploadId>/.test(xml), 'missing upload id');
  } else {
    assert.equal(action, 'list');
  }
  const uploads = await listing(prefix, { uploads: '' }, 'ListMultipartUploadsResult');
  const keys = await listing(prefix, { 'list-type': '2' }, 'ListBucketResult');
  console.log(JSON.stringify({ keys, uploads }));
}
