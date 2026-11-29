import assert from 'node:assert/strict';
import test from 'node:test';
import { requestShape } from './s3-request.mjs';

const credential = { accessKey: 'dummy-access', secretKey: 'dummy-secret' };

test('conditional PUT sends the precondition outside the three signed headers', () => {
  const { headers } = requestShape('storage', 'PUT', 'check/probe', {
    credential, body: 'test', condition: { name: 'if-none-match', value: '*' },
  });
  assert.equal(headers['if-none-match'], '*');
  assert.match(headers.authorization, /SignedHeaders=host;x-amz-content-sha256;x-amz-date, /);
});

test('GET, HEAD and ListObjectsV2 use a host-only presigned URL', () => {
  const listing = { 'list-type': '2', 'max-keys': '1000', prefix: 'members/' };
  for (const [method, key, query] of [['GET', 'check/probe'], ['HEAD', 'check/probe'], ['GET', '', listing]]) {
    const { headers, path } = requestShape('storage', method, key, { credential, query });
    const { searchParams } = new URL(path, 'http://storage:8333');
    assert.deepEqual(headers, { host: 'storage:8333' });
    assert.equal(searchParams.get('X-Amz-SignedHeaders'), 'host');
    assert.equal(searchParams.get('X-Amz-Expires'), '60');
    assert.match(searchParams.get('X-Amz-Signature'), /^[0-9a-f]{64}$/);
    for (const [name, value] of Object.entries(query ?? {})) assert.equal(searchParams.get(name), value);
  }
});
