// Run inside the test project's backend. Only the test controller selects
// immutable records after the native key parser has classified the listing.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { parseListing } from './bucket-fill-client.mjs';
import { requestShape } from './s3-request.mjs';

const credential = JSON.parse(await readFile('/store-secrets/deploy.json', 'utf8'));
async function get(key, query) {
  const { path, headers } = requestShape('storage', 'GET', key, { credential, query });
  const response = await fetch('http://storage:8333' + path, {
    headers, signal: AbortSignal.timeout(10000), redirect: 'error',
  });
  assert.equal(response.status, 200, 'independent bucket GET returned ' + response.status);
  return response.text();
}

const keys = process.argv.slice(2);
if (keys.length) {
  console.log(JSON.stringify(await Promise.all(keys.map(async key => JSON.parse(await get(key))))));
} else {
  // The fresh bucket has just one worker and three roots. Never silently
  // truncate a history if this fixture grows beyond a single page.
  const xml = await get('', { 'list-type': '2', 'max-keys': '1000', prefix: 'do/' });
  assert.match(xml, /<IsTruncated>false<\/IsTruncated>/);
  const { keys: names, truncated, token } = parseListing(xml);
  assert.ok(names.length && !truncated && token === undefined, 'expected one complete listing');
  console.log(JSON.stringify(names));
}
