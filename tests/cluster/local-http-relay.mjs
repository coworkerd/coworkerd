import assert from 'node:assert/strict';
import { get } from 'node:http';
import { connect } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, request } from './cluster.mjs';

const tenantName = 'local-http-relay';
const origin = 'http-relay-origin:8080';
const chunkBytes = 64 * 1024;
const streamChunks = 2048;

export function configureLocalHttpRelay() {
  return {
    ingressPlacement: true,
    processPool: { count: 1 },
    durableObjects: { processes: 0 },
    egress: {
      defaultPolicy: 'deny',
      clusterAddresses: ['apiserver:8940'],
    },
  };
}

async function readFirstEvent(reader, decoder) {
  let first = '';
  while (!first.endsWith('\n\n')) {
    const { value, done } = await reader.read();
    assert.equal(done, false, 'the stream stays open after its first event');
    first += decoder.decode(value, { stream: true });
  }
  assert.equal(first, 'data: first\n\n');
}

async function readEventTail(reader, decoder) {
  let rest = '';
  for (;;) {
    const { value, done } = await reader.read();
    if (done) return rest + decoder.decode();
    rest += decoder.decode(value, { stream: true });
  }
}

async function proveHeadReuse(url, node, signal) {
  const { port, hostname, host, pathname } = new URL(url);
  const socket = connect({ port: Number(port), host: hostname, signal });
  socket.setEncoding('utf8');
  const chunks = socket[Symbol.asyncIterator]();
  try {
    socket.write(`HEAD ${pathname} HTTP/1.1\r\nHost: ${host}\r\nConnection: keep-alive\r\n\r\n`);
    let head = '';
    while (!head.includes('\r\n\r\n')) {
      const { value, done } = await chunks.next();
      assert.equal(done, false, 'the HEAD connection stays open');
      head += value;
    }
    assert.match(head, /^HTTP\/1\.1 200 /);
    assert.equal(head.slice(head.indexOf('\r\n\r\n') + 4), '', 'HEAD has no body');
    socket.write(`GET ${pathname} HTTP/1.1\r\nHost: ${host}\r\nConnection: close\r\n\r\n`);
    let getResponse = '';
    for (let next = await chunks.next(); !next.done; next = await chunks.next()) getResponse += next.value;
    assert.match(getResponse, /^HTTP\/1\.1 200 /, 'GET returned on the HEAD connection');
    const headerEnd = getResponse.indexOf('\r\n\r\n');
    assert.ok(headerEnd > 0);
    const body = getResponse.slice(headerEnd + 4);
    const chunked = /\r\ntransfer-encoding: chunked\r?$/im.test(getResponse.slice(0, headerEnd));
    assert.equal(body, chunked ? `${node.length.toString(16)}\r\n${node}\r\n0\r\n\r\n` : node);
  } finally {
    socket.destroy();
  }
}

async function proveStalledReader(cluster, node, url, control) {
  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(15000)]);
  const pid = (await cluster.state(node)).server.pid;
  const rss = async () => {
    const value = await cluster.compose(['exec', '-T', node, 'awk', '/^Rss:/ {print $2}', `/proc/${pid}/smaps_rollup`]);
    assert.match(value, /^\d+$/);
    return Number(value);
  };
  const before = await rss();
  let received = 0;
  let req;
  try {
    const response = await new Promise((resolve, reject) => {
      req = get(url + '/stalled', { agent: false, signal }, res => {
        res.on('error', reject);
        res.once('data', chunk => {
          received = chunk.length;
          res.pause();
          resolve(res);
        });
      });
      req.on('error', reject);
    });
    assert.equal(response.statusCode, 200);
    const writtenChunks = async () => Number(await control('/written'));
    const stalledAt = await eventually('Worker writes stall below the stream size', async () => {
      const first = await writtenChunks();
      assert.ok(first > 0, 'the Worker made progress before the reader stalled');
      await delay(400, undefined, { signal });
      assert.equal(await writtenChunks(), first, 'write progress stopped while the response was paused');
      return first;
    }, { timeout: 5000 });
    assert.ok(stalledAt * chunkBytes < 32 * 1024 * 1024, `too many queued bytes at ${stalledAt} chunks`);
    const stalledRss = [];
    for (let i = 0; i < 3; i++) {
      stalledRss.push(await rss());
      await delay(150, undefined, { signal });
    }
    assert.equal(await writtenChunks(), stalledAt, 'the Worker stays blocked while the reader is paused');
    assert.ok(Math.max(...stalledRss) - before < 32 * 1024,
      `node RSS grew while stalled (KiB): baseline ${before}, stalled ${stalledRss.join(', ')}`);
    const beforeResume = received;
    response.on('data', chunk => { received += chunk.length; });
    response.resume();
    await eventually('Worker writes resume when the client reads', async () => {
      assert.ok(await writtenChunks() > stalledAt);
      assert.ok(received > beforeResume, 'the client read more body bytes');
    }, { timeout: 5000 });
    console.log(`  stalled after ${stalledAt} reported chunks, node RSS ${before} -> ${stalledRss.join('/')} KiB`);
  } finally {
    req?.destroy();
  }
}

async function withLocalHttpRelay(cluster, run) {
  const [node] = cluster.nodes;
  const upstream = cluster.project + '-http-relay-origin';
  await cluster.command('docker', ['run', '--detach', '--rm', '--name', upstream,
    '--network', cluster.project + '_backend', '--network-alias', 'http-relay-origin',
    'node:22-trixie', 'node', '-e', `
      const waiting = new Map();
      let written = 0;
      require('node:http').createServer((req, res) => {
        const [, action, id] = req.url.split('/');
        if (action === 'wait') {
          waiting.set(id, res);
          res.once('close', () => waiting.delete(id));
        } else if (action === 'release') {
          waiting.get(id).end(id);
          res.end('released');
        } else if (action === 'progress') {
          written = Number(id);
          res.end('ok');
        } else if (action === 'written') {
          res.end(String(written));
        } else {
          res.end([...waiting.keys()].sort().join(','));
        }
      }).listen(8080, '0.0.0.0');
    `]);
  try {
    const control = (path, options) => cluster.command('docker', ['exec', upstream, 'node', '-e', `
      fetch('http://127.0.0.1:8080' + process.argv[1])
        .then(async response => console.log(await response.text()));
    `, path], options);
    await eventually('private HTTP origin is ready', async () => {
      assert.equal(await control('/pending'), '');
    });
    const tenant = await cluster.tenant(tenantName);
    await cluster.grantPrivateNetwork(tenant);
    await cluster.deploy(tenant, 'probe', `export default { async fetch(request, env, ctx) {
      const route = new URL(request.url).pathname.split('/').at(-1);
      const wait = id => fetch('http://${origin}/wait/' + id, { signal: request.signal });
      if (route === 'events' || route === 'disconnect-events') {
        if (route === 'disconnect-events') {
          request.signal.addEventListener('abort', () => console.log('sse-request-aborted'), { once: true });
        }
        const encoder = new TextEncoder();
        const stream = new ReadableStream({
          start(controller) { controller.enqueue(encoder.encode('data: first\\n\\n')); },
          async pull(controller) {
            const response = await wait(route);
            controller.enqueue(encoder.encode('data: ' + await response.text() + '\\n\\n'));
            controller.close();
          },
        });
        return new Response(stream, { headers: { 'content-type': 'text/event-stream' } });
      }
      if (route === 'stalled') {
        const stream = new TransformStream();
        const writer = stream.writable.getWriter();
        ctx.waitUntil((async () => {
          const chunk = new Uint8Array(${chunkBytes});
          try {
            for (let index = 1; index <= ${streamChunks}; index++) {
              await writer.write(chunk);
              if (index % 8 === 0) {
                const response = await fetch('http://${origin}/progress/' + index, { signal: request.signal });
                await response.text();
              }
            }
            await writer.close();
          } catch (error) {
            if (!request.signal.aborted) throw error;
          }
        })());
        return new Response(stream.readable, { headers: { 'content-type': 'application/octet-stream' } });
      }
      if (route === 'waiting' || route === 'cancel') return wait(route);
      if (request.method === 'POST') return new Response(await request.text());
      return new Response(request.cf.nodeId);
    } };`, { wrangler: { compatibility_flags: ['enable_request_signal'] } });
    const path = '/' + tenant.name + '/probe';
    const url = cluster.urls[node] + path;
    const probe = () => request(cluster.urls[node], path);
    await eventually('the local HTTP Worker is ready', async () => {
      assert.deepEqual(await probe(), { status: 200, text: node });
    });
    await run({ node, tenant, url, probe, control });
  } finally {
    await cluster.command('docker', ['stop', '--time', '2', upstream], { cleanup: true });
  }
}

export async function localHttpRelay(cluster, { acceptingNative = false } = {}) {
  await withLocalHttpRelay(cluster, async ({ node, tenant, url, probe, control }) => {
    acceptingNative ||= Number(cluster.nodeEnvironment?.(node)?.COWORKERD_FORWARDING_LOOPS_FOR_TEST ?? 0) > 0;
    const initialPaths = (await cluster.state(node)).httpForwarder;
    assert.ok(initialPaths, 'node state exposes HTTP forwarder paths');
    const deadline = AbortSignal.any([cluster.signal, AbortSignal.timeout(25000)]);
    await proveHeadReuse(url, node, deadline);
    assert.deepEqual((await cluster.state(node)).httpForwarder,
      { direct: initialPaths.direct + 2, bridge: initialPaths.bridge });

    const cancel = new AbortController();
    const events = await fetch(url + '/events', { signal: deadline });
    assert.equal(events.status, 200);
    assert.match(events.headers.get('content-type'), /^text\/event-stream/);
    const reader = events.body.getReader();
    try {
      const decoder = new TextDecoder();
      await readFirstEvent(reader, decoder);
      const waiting = fetch(url + '/waiting', { signal: deadline });
      waiting.catch(() => {});
      const removed = assert.rejects(fetch(url + '/cancel', {
        signal: AbortSignal.any([deadline, cancel.signal]),
      }), { name: 'AbortError' });
      removed.catch(() => {});
      await eventually('three upstream requests are held', async () => {
        assert.equal(await control('/pending'), 'cancel,events,waiting');
      });
      assert.equal((await cluster.state(node)).placement.proxyingIngress, 0);
      assert.deepEqual(await probe(), { status: 200, text: node });
      const beforeUpload = (await cluster.state(node)).httpForwarder;
      const posted = await fetch(url, { method: 'POST', body: 'upload', signal: deadline });
      assert.equal(posted.status, 200);
      assert.equal(await posted.text(), 'upload');
      // Legacy CONTROL forwarding optimizes only bodyless reads; its POST
      // uses the HTTP bridge. Accepting-owner native forwarding owns upload
      // as well, so this exact POST is direct there. Choose the expectation
      // from the suite configuration, never from the observed counters.
      assert.deepEqual((await cluster.state(node)).httpForwarder, {
        direct: beforeUpload.direct + (acceptingNative ? 1 : 0),
        bridge: beforeUpload.bridge + (acceptingNative ? 0 : 1),
      });

      cancel.abort();
      await removed;
      await eventually('the aborted request closes its upstream exchange', async () => {
        assert.equal(await control('/pending'), 'events,waiting');
      });
      assert.equal(await control('/release/events'), 'released');
      assert.equal(await control('/release/waiting'), 'released');
      assert.equal(await readEventTail(reader, decoder), 'data: events\n\n');
      const response = await waiting;
      assert.equal(response.status, 200);
      assert.equal(await response.text(), 'waiting');
      await eventually('completed ingress requests return their admission', async () => {
        assert.equal((await cluster.state(node)).placement.inFlight.roots, 0);
      });
    } finally {
      cancel.abort();
      await reader.cancel().catch(() => {});
    }

    const disconnected = new AbortController();
    try {
      const stream = await fetch(url + '/disconnect-events', {
        signal: AbortSignal.any([deadline, disconnected.signal]),
      });
      assert.equal(stream.status, 200);
      const reader = stream.body.getReader();
      const decoder = new TextDecoder();
      await readFirstEvent(reader, decoder);
      await eventually('the SSE request is waiting on its origin', async () => {
        assert.equal(await control('/pending'), 'disconnect-events');
      });
      disconnected.abort();
      await assert.rejects(reader.read(), { name: 'AbortError' });
      await eventually('disconnect cancels the Worker and its upstream exchange', async () => {
        assert.equal(await control('/pending'), '');
        assert.equal((await cluster.state(node)).placement.inFlight.roots, 0);
        const { lines } = await cluster.api(`${tenant.path}/workers/probe/logs`, { token: tenant.token });
        assert.ok(lines.some(row => row.message === 'sse-request-aborted'));
      });
    } finally {
      disconnected.abort();
    }

    await proveStalledReader(cluster, node, url, control);
    await eventually('the stalled request returned its admission', async () => {
      assert.equal((await cluster.state(node)).placement.inFlight.roots, 0);
    });
    assert.deepEqual((await cluster.state(node)).httpForwarder,
      { direct: initialPaths.direct + (acceptingNative ? 9 : 8),
        bridge: initialPaths.bridge + (acceptingNative ? 0 : 1) });
    if (acceptingNative) {
      await eventually('all local lifecycle executions have confirmed accepting transport owners', async () => {
        const rows = (await cluster.state(node)).executions.filter(row =>
          row.kind === 'ingress' && row.target === `${tenant.name}/probe@v1`);
        assert.ok(rows.length >= 9, JSON.stringify(rows));
        for (const row of rows) {
          assert.equal(row.openAttempts?.length, 1, JSON.stringify(row));
          assert.equal(row.openAttempts[0].outcome, 'prepared', JSON.stringify(row));
          assert.ok(row.openAttempts[0].nodeOwner > 0, JSON.stringify(row));
        }
      });
    }
  });
}

export async function forwardingLoopHttpDrain(cluster, loop = '0') {
  await withLocalHttpRelay(cluster, async ({ node, url, control }) => {
    const container = await cluster.compose(['ps', '-q', node], { timeout: 5000 });
    assert.ok(container, 'the node is running before the drain');
    const stop = new AbortController();
    const signal = AbortSignal.any([cluster.signal, stop.signal, AbortSignal.timeout(20000)]);
    try {
      const stream = await fetch(url + '/events', { signal });
      assert.equal(stream.status, 200);
      assert.equal(stream.headers.get('x-coworkerd-forwarding-loop'), loop);
      const reader = stream.body.getReader();
      const decoder = new TextDecoder();
      await readFirstEvent(reader, decoder);
      await eventually('the event stream is held at the origin', async () => {
        assert.equal(await control('/pending', { timeout: 5000 }), 'events');
      }, { timeout: 5000 });

      // The response tail is still gated when the same loop completes these
      // ordinary requests on other connections.
      await Promise.all(Array.from({ length: 3 }, async () => {
        const response = await fetch(url, { signal, headers: { connection: 'close' } });
        assert.equal(response.status, 200);
        assert.equal(response.headers.get('x-coworkerd-forwarding-loop'), loop);
        assert.equal(await response.text(), node);
      }));
      await eventually('only the held ingress request remains', async () => {
        assert.equal((await cluster.state(node)).drain.inFlightNow.ingress, 1);
      }, { timeout: 5000 });

      const start = await fetch(cluster.urls[node] + '/__coworkerd/drain', {
        method: 'POST', signal, headers: { authorization: `Bearer ${cluster.management}` },
      });
      assert.equal(start.status, 200);
      const record = await start.json();
      assert.equal(record.draining, true);
      assert.equal(record.inFlightAtStart.ingress, 1);
      const refused = await fetch(url, { signal });
      assert.equal(refused.status, 503);
      assert.equal(refused.headers.get('x-coworkerd-forwarding-loop'), loop);
      assert.equal((await refused.json()).code, 'SERVER_DRAINING');

      assert.equal(await control('/pending', { timeout: 5000 }), 'events',
        'the admitted stream is still open after drain starts');
      assert.equal(await control('/release/events', { timeout: 5000 }), 'released');
      assert.equal(await readEventTail(reader, decoder), 'data: events\n\n');
    } finally {
      stop.abort();
    }

    const status = await eventually('the node exits after completing its admitted request', async () => {
      const status = await cluster.command('docker', ['inspect', '--format',
        '{{.State.Status}} {{.State.ExitCode}}', container], { timeout: 5000 });
      assert.match(status, /^exited \d+$/);
      return status;
    }, { timeout: 20000 });
    assert.equal(status, 'exited 0');
    const logs = await cluster.compose(['logs', '--no-color', '--no-log-prefix', node], { timeout: 5000 });
    const prefix = '[server-drain] ';
    const exit = logs.split('\n').filter(line => line.startsWith(prefix))
      .map(line => JSON.parse(line.slice(prefix.length))).findLast(row => row.event === 'exit');
    assert.ok(exit, 'the node logged its final drain record');
    const record = exit.record;
    const flight = snapshot => snapshot && ({
      ingress: snapshot.ingress, roots: snapshot.roots, processCalls: snapshot.processes.inFlight,
      generations: snapshot.processes.generations.map(({ processId, inFlight, openContexts, drained }) =>
        ({ processId, inFlight, openContexts, drained })),
    });
    console.log('  forward-drain ' + JSON.stringify({
      loop, outcome: record.outcome, timeoutMs: record.timeoutMs, exitCode: record.exitCode,
      start: flight(record.inFlightAtStart), deadline: flight(record.inFlightAtDeadline),
      steps: record.steps.map(({ step, atUnixMs }) => ({ step, ms: atUnixMs - record.startedAtUnixMs })),
      cutIngress: record.cutIngress, killedCalls: record.killedCalls, killedProcesses: record.killedProcesses,
    }));
    assert.ok(['drained', 'waited'].includes(record.outcome), `unexpected process drain outcome: ${record.outcome}`);
    assert.equal(record.inFlightNow.ingress, 0);
    assert.equal(record.cutIngress, 0);
    assert.equal(record.killedCalls, 0);
    assert.equal(record.killedProcesses, 0);
  });
}
