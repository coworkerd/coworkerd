import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { request } from 'node:http';
import { resolve } from 'node:path';
import { promisify } from 'node:util';
import { eventually } from '../cluster.mjs';
import { parseListing } from '../storage/bucket-fill-client.mjs';
import { requestShape } from '../storage/s3-request.mjs';
import { rustfsImage } from '../storage/topology.mjs';
import { oxFirstTerm, oxTakeover } from './ox.mjs';

const binaries = process.argv[2];
assert.ok(binaries, 'expected the directory containing native bucket fixtures');
const binary = name => resolve(binaries, name);
const channel = binary('coworkerd-durable-channel-test');
const keys = binary('coworkerd-data-ox-keys');
const execute = promisify(execFile);
const name = 'coworkerd-ox-' + randomBytes(6).toString('hex');
const credential = {
  accessKey: randomBytes(12).toString('hex'),
  secretKey: randomBytes(24).toString('hex'),
};
const engine = (args, options) => execute('docker', args, { timeout: 120_000, ...options });

const control = new AbortController();
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, () => control.abort(new Error('Interrupted by ' + signal)));
}

const { stdout } = await engine(['run', '--detach', '--name', name, '--user', '10001:10001',
  '--publish', '127.0.0.1::8333', '--tmpfs', '/data:uid=10001,gid=10001,mode=0700',
  '-e', 'RUSTFS_ACCESS_KEY', '-e', 'RUSTFS_SECRET_KEY', '-e', 'RUSTFS_ADDRESS=:8333',
  '-e', 'RUSTFS_VOLUMES=/data/store', '-e', 'RUSTFS_CONSOLE_ENABLE=false', rustfsImage], {
  env: { ...process.env, RUSTFS_ACCESS_KEY: credential.accessKey, RUSTFS_SECRET_KEY: credential.secretKey },
});
const id = stdout.trim();
try {
  assert.match(id, /^[a-f0-9]{64}$/);
  const mapping = await engine(['port', id, '8333/tcp']);
  const address = /^127\.0\.0\.1:(\d+)$/.exec(mapping.stdout.trim());
  assert.ok(address, 'the native bucket must be published on loopback only');
  const port = Number(address[1]);

  function send(bucket, method, query = {}) {
    const shape = requestShape('127.0.0.1', method, '', { credential, query, container: bucket });
    return new Promise((accept, reject) => {
      const signal = AbortSignal.any([control.signal, AbortSignal.timeout(5000)]);
      const req = request({ host: '127.0.0.1', port, method, signal, ...shape }, res => {
        let text = '';
        res.setEncoding('utf8');
        res.on('data', part => { text += part; });
        res.on('error', reject);
        res.on('end', () => accept({ status: res.statusCode, text }));
      });
      req.on('error', reject);
      req.end();
    });
  }

  const scenarios = [
    ['first-term', options => oxFirstTerm(channel, keys, options)],
    ['takeover', options => oxTakeover(channel, keys, options)],
  ];
  for (const [scenario, run] of scenarios) {
    const bucket = 'ox-' + scenario + '-' + randomBytes(6).toString('hex');
    await eventually('create disposable bucket', async () => {
      control.signal.throwIfAborted();
      const { status, text } = await send(bucket, 'PUT');
      assert.ok(status === 200 || /<Code>BucketAlreadyOwnedByYou<\/Code>/.test(text), 'S3 HTTP ' + status);
    }, { timeout: 45_000 });
    const list = async () => {
      const { status, text } = await send(bucket, 'GET', { 'list-type': '2' });
      assert.equal(status, 200, 'independent bucket listing');
      const { keys, truncated } = parseListing(text);
      assert.equal(truncated, false, 'the fixture must fit in one page');
      return keys;
    };
    assert.deepEqual(await list(), [], 'new bucket already contains keys');
    const signal = AbortSignal.any([control.signal, AbortSignal.timeout(90_000)]);
    await run({ port, bucket, ...credential, list, signal });
    console.log('PASS native bucket ' + scenario);
  }
} finally {
  await engine(['rm', '-f', '-v', id]);
}
