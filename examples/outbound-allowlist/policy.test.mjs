import assert from 'node:assert/strict';
import {test} from 'node:test';
import policy from './src/index.mjs';

test('the example preserves requests and returns redirects without following them', async () => {
  const original = globalThis.fetch;
  const calls = [];
  globalThis.fetch = async request => {
    calls.push({url: request.url, method: request.method, redirect: request.redirect, body: await request.text()});
    return new Response(null, {status: 302, headers: {location: 'https://other.invalid/'}});
  };
  try {
    const response = await policy.fetch(new Request('https://example.com/data', {method: 'POST', body: 'body'}),
      {ALLOWED_ORIGINS: ['https://example.com']});
    assert.equal(response.status, 302);
    assert.equal(response.headers.get('location'), 'https://other.invalid/');
    assert.deepEqual(calls, [{url: 'https://example.com/data', method: 'POST', redirect: 'manual', body: 'body'}]);
    for (const url of ['https://example.com.other.invalid/', 'http://example.com/', 'https://example.com:8443/']) {
      assert.equal((await policy.fetch(new Request(url), {ALLOWED_ORIGINS: ['https://example.com']})).status, 403);
    }
    assert.equal((await policy.fetch(new Request('https://example.com/'), {ALLOWED_ORIGINS: []})).status, 403);
    for (const value of [undefined, 'https://example.com', [null], ['https://example.com/'], ['file:///tmp/x']]) {
      assert.equal((await policy.fetch(new Request('https://example.com/'), {ALLOWED_ORIGINS: value})).status, 500);
    }
    assert.equal(calls.length, 1, 'refused and invalid policy decisions never call the network');
  } finally {globalThis.fetch = original;}
});
