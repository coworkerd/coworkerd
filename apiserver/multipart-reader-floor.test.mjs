import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:http';
import { promisify } from 'node:util';

const exec = promisify(execFile);
const [apiserver] = process.argv.slice(2);
const markerKey = 'cluster/format/do-root-1';
const legacy = 'coworkerd-do-root-1\n';
const multipart = 'coworkerd-do-root-2\n';

async function runCase(mode) {
  let marker = legacy;
  let puts = 0;
  let lists = 0;
  const supported = { nodeId: 'node', epoch: '1', instance: 'the-reader', durableRootReader: 2 };
  const server = createServer(async (request, response) => {
    const url = new URL(request.url, 'http://local');
    const key = url.pathname.slice('/floor/'.length);
    const end = (status, body = '', headers = {}) => {
      response.writeHead(status, headers);
      response.end(body);
    };
    const epoch = mode === 'changed-membership' && lists > 1 ? '2' : '1';
    const numbered = epoch.padStart(20, '0');
    const registration = `members/node/epochs/${numbered}`;
    const heartbeat = `members/node/${numbered}`;
    const lastModified = new Date(mode === 'stale' ? Date.now() - 80000 : Date.now());
    if (url.searchParams.has('list-type')) {
      lists++;
      if (mode === 'unreadable-view') return end(403);
      if (mode === 'empty-view') return end(200, '<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>');
      const current = (mode === 'changed-membership' ? String(lists) : '1').padStart(20, '0');
      const keys = [`members/node/epochs/${current}`];
      if (mode !== 'missing-heartbeat') keys.push(`members/node/${current}`);
      const rows = keys.sort().map(memberKey => `<Contents><Key>${memberKey}</Key>` +
        `<LastModified>${lastModified.toISOString()}</LastModified></Contents>`);
      return end(200, `<ListBucketResult><IsTruncated>false</IsTruncated>${rows.join('')}</ListBucketResult>`);
    }
    if (key === markerKey) {
      if (request.method === 'GET') return end(200, marker, { ETag: '"root-version"' });
      assert.equal(request.method, 'PUT');
      puts++;
      assert.equal(request.headers['if-match'], '"root-version"');
      assert.match(request.headers.authorization, /SignedHeaders=host;if-match;x-amz-content-sha256;x-amz-date/);
      const chunks = [];
      for await (const chunk of request) chunks.push(chunk);
      assert.equal(Buffer.concat(chunks).toString(), multipart);
      if (mode === 'stale-marker') return end(412, '<Error><Code>PreconditionFailed</Code></Error>');
      marker = multipart;
      if (mode === 'lost-reply') return request.socket.destroy();
      return end(200);
    }
    if (key === registration || key === heartbeat) {
      const record = { ...supported, epoch };
      if (mode === 'old' && key === registration) delete record.durableRootReader;
      if (mode === 'identity' && key === heartbeat) record.instance = 'another-process';
      return end(200, JSON.stringify(record), { 'Last-Modified': lastModified.toUTCString() });
    }
    return end(404);
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  try {
    const env = {
      PATH: process.env.PATH,
      COWORKERD_STORAGE_ENDPOINT: `http://127.0.0.1:${server.address().port}`,
      COWORKERD_STORAGE_BUCKET: 'floor',
      AWS_ACCESS_KEY_ID: 'fixture',
      AWS_SECRET_ACCESS_KEY: 'fixture',
    };
    const step = () => exec(apiserver, ['tool', 'enable-multipart-history'], { env, timeout: 10000 });
    if (mode === 'ready' || mode === 'lost-reply') {
      const expected = { operation: 'enable-multipart-history', durableRootFormat: 2, changed: mode === 'ready' };
      assert.deepEqual(JSON.parse((await step()).stdout), expected);
      assert.equal(marker, multipart);
      assert.equal(puts, 1);
      assert.equal(lists, 2);
      assert.deepEqual(JSON.parse((await step()).stdout), { ...expected, changed: false });
      assert.equal(puts, 1);
      assert.equal(lists, 2);
    } else {
      await assert.rejects(step(), {
        stderr: mode === 'old' ? /lacks the multipart durable-history reader/ :
          mode === 'identity' ? /identity changed or is incomplete/ :
          mode === 'missing-heartbeat' || mode === 'stale' ? /no complete fresh registration and heartbeat/ :
          mode === 'changed-membership' ? /membership changed or the complete check became stale/ :
          mode === 'empty-view' ? /no complete live member view/ :
          mode === 'unreadable-view' ? /403/ : /changed before the conditional upgrade/,
      });
      assert.equal(marker, legacy);
      assert.equal(puts, mode === 'stale-marker' ? 1 : 0);
    }
  } finally {
    server.closeAllConnections();
    await new Promise(resolve => server.close(resolve));
  }
}

for (const mode of ['old', 'identity', 'missing-heartbeat', 'stale', 'changed-membership', 'empty-view',
  'unreadable-view', 'stale-marker', 'lost-reply', 'ready']) {
  await runCase(mode);
}
