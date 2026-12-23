import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { requestShape } from '../storage/s3-request.mjs';

const [action, namespace, object, delay] = process.argv.slice(2);
const control = 'http://127.0.0.1:8765/';
if (action === 'trace') {
  console.log(await (await fetch(control)).text());
} else {
  assert.equal(action, 'seed');
  assert.match(namespace, /^[0-9a-f]{64}$/);
  assert.match(object, /^[0-9a-f]{64}$/);
  const scope = 'do/' + namespace + '/objects/' + object + '/';
  const prefix = scope + '00000001/';
  const credential = JSON.parse(await readFile('/store/server.json', 'utf8'));
  async function put(key, body) {
    const { path, headers } = requestShape('storage', 'PUT', key,
      { credential, body, condition: { name: 'if-none-match', value: '*' } });
    const response = await fetch('http://storage:8333' + path,
      { method: 'PUT', headers, body, signal: AbortSignal.timeout(30000) });
    await response.arrayBuffer();
    assert.equal(response.status, 200, 'creating ' + key);
  }
  const data = await readFile('/history.bin');
  const files = [];
  for (let i = 0; i < data.length;) {
    const length = data.readUInt32BE(i);
    i += 4;
    assert.ok(length && i + length <= data.length, 'incomplete log');
    files.push(data.subarray(i, i + length));
    i += length;
  }
  assert.equal(files.length, 1000);
  await put(scope + 'facets/00000001', JSON.stringify({ format: 2, parent: 0, name: 'history' }));
  await put(prefix + 'cut-0000000000000001-00000001-00000000', '');
  let next = 0;
  await Promise.all(Array.from({ length: 8 }, async () => {
    while (next < files.length) {
      const i = next++;
      const pos = (i + 1).toString(16).padStart(16, '0');
      await put(prefix + 'log0-' + pos + '-' + pos + '-00000001.ltx', files[i]);
    }
  }));
  const body = JSON.stringify({ prefix: '/coworkerd/' + prefix, delayMs: Number(delay) });
  assert.equal(await (await fetch(control, { method: 'PUT', body })).text(), 'armed');
  console.log('Seeded', files.length, 'facet logs with', delay, 'ms per HEAD and GET');
}
