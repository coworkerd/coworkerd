import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { createInterface } from 'node:readline';
import { once } from 'node:events';
import { createServer } from 'node:http';

const objects = new Map();
let reads, heads, child, lines;
const store = createServer(async (req, res) => {
  const { pathname, searchParams } = new URL(req.url, 'http://localhost');
  const key = decodeURIComponent(pathname.slice('/ox-lifetime/'.length));
  const reply = (status, body = '') => {
    res.writeHead(status, { 'content-length': Buffer.byteLength(body) });
    res.end(body);
  };
  const tag = bytes => '"' + createHash('sha256').update(bytes).digest('hex') + '"';
  if (searchParams.has('list-type')) {
    const prefix = searchParams.get('prefix') ?? '';
    const after = searchParams.get('start-after') ?? '';
    const items = [...objects.keys()].filter(k => k.startsWith(prefix) && k > after).sort().map(k =>
      `<Contents><Key>${k}</Key><LastModified>${new Date().toISOString()}</LastModified>` +
      `<ETag>${tag(objects.get(k))}</ETag><Size>${objects.get(k).length}</Size></Contents>`).join('');
    return reply(200, `<ListBucketResult><IsTruncated>false</IsTruncated>${items}</ListBucketResult>`);
  }
  if (req.method === 'PUT') {
    const chunks = [];
    for await (const chunk of req) chunks.push(chunk);
    if (req.headers['if-none-match'] === '*' && objects.has(key)) return reply(412);
    objects.set(key, Buffer.concat(chunks));
    return reply(200);
  }
  const bytes = objects.get(key);
  if (!bytes) return reply(404, '<Error><Code>NoSuchKey</Code></Error>');
  res.setHeader('etag', tag(bytes));
  res.setHeader('last-modified', new Date().toUTCString());
  if (key.includes('/log0-') && req.method === 'HEAD') ++heads;
  if (req.headers.range) {
    if (key.includes('/log0-') && ++reads === 1) {
      child.stdin.write('!');
      for (;;) {
        const line = await lines.next();
        assert.ok(!line.done);
        if (line.value === 'waiter-left') break;
        console.log(line.value);
      }
    }
    assert.equal(req.headers['if-match'], tag(bytes));
    const [, start, end] = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range);
    res.setHeader('content-range', `bytes ${start}-${end}/${bytes.length}`);
    return reply(206, bytes.subarray(Number(start), Number(end) + 1));
  }
  return reply(200, bytes);
});
store.listen(0, '127.0.0.1');
await once(store, 'listening');
try {
  for (const scenario of ['root', 'd1', 'exit', 'replace', 'rotate', 'loss', 'namespace', 'tenant', 'drain']) {
    console.log(scenario);
    objects.clear();
    reads = heads = 0;
    child = spawn(process.argv[2], ['data-port-lifetime'], {
      stdio: ['pipe', 'pipe', 'inherit'], timeout: 20000,
    });
    lines = createInterface({ input: child.stdout })[Symbol.asyncIterator]();
    child.stdin.write([store.address().port, 'ox-lifetime', 'fixture', 'fixture', scenario, ''].join('\n'));
    assert.deepEqual(await once(child, 'exit'), [0, null]);
    // Only a replacement generation is supposed to restart the replay.
    assert.equal(reads, scenario === 'replace' ? 2 : 1);
    assert.equal(heads, reads);
  }
} finally {
  store.close();
}
