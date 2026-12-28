import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { eventually, json, request } from './cluster.mjs';

const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');

export async function localWebSocketClose(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant('socket-close');
  const worker = tenant.name + '/socket';
  await cluster.deploy(tenant, 'socket', `export default { fetch(request, env, ctx) {
    if (request.headers.get('upgrade')?.toLowerCase() !== 'websocket') return new Response('ready');
    const scenario = new URL(request.url).pathname.split('/').at(-1);
    const invocationId = request.cf.invocationId;
    const [client, socket] = Object.values(new WebSocketPair());
    socket.accept();
    socket.addEventListener('message', () => socket.close(1000, 'worker-first'));
    socket.addEventListener('close', event => {
      if (scenario === 'manual') return;
      socket.close(event.code, event.reason);
      if (scenario === 'worker-first' || scenario === 'client-first') {
        ctx.waitUntil((async () => {
          await scheduler.wait(75);
          console.log('close-signal:' + scenario + ':' + invocationId + ':' + request.signal.aborted + ':' + Date.now());
        })());
      }
    });
    return new Response(null, { status: 101, webSocket: client, headers: { 'x-close-invocation': invocationId } });
  } };`, { wrangler: { compatibility_flags: ['enable_request_signal', 'web_socket_manual_reply_to_close'] } });
  const path = '/' + worker;
  const ready = () => request(cluster.urls[node], path);
  await eventually('the local socket Worker is ready', async () => {
    assert.deepEqual(await ready(), { status: 200, text: 'ready' });
  });
  const next = (socket, event) => once(socket, event, { signal: AbortSignal.timeout(10000) });
  const rows = async tag => (await cluster.compose(['logs', '--no-color', '--no-log-prefix', node]))
    .split('\n').filter(line => line.startsWith(tag + ' ')).map(line => JSON.parse(line.slice(tag.length + 1)));

  async function withSocket(scenario, run) {
    const url = new URL(path + '/' + scenario, cluster.urls[node]);
    url.protocol = 'ws:';
    const socket = new WebSocket(url);
    let invocationId;
    socket.once('upgrade', response => { invocationId = response.headers['x-close-invocation']; });
    try {
      await next(socket, 'open');
      assert.ok(invocationId, `the ${scenario} upgrade reports its invocation`);
      const open = await eventually(`the ${scenario} execution open row is visible`, async () => {
        const match = (await rows('[websocket]')).find(row => row.event === 'open' &&
          row.role === 'execution' && row.workerId === worker && row.invocationId === invocationId);
        assert.ok(match, `execution open row for ${invocationId}`);
        return match;
      });
      const closed = next(socket, 'close').then(([code, reason]) => [code, reason.toString()]);
      closed.catch(() => {});
      await run(socket, open, closed);
    } finally {
      socket.terminate();
    }
  }
  async function closure(open, execution, ingress) {
    return eventually('both close rows have arrived', async () => {
      const seen = (await rows('[websocket]')).filter(row => row.event === 'close' && row.treeId === open.treeId);
      assert.equal(seen.length, 2, 'one close row per local role');
      for (const row of seen) {
        for (const key of ['nodeId', 'workerId', 'versionId', 'tenant', 'forwarded']) assert.equal(row[key], open[key]);
        const executing = row.role === 'execution';
        assert.equal(row.invocationId, executing ? open.invocationId : '');
        assert.equal(row.peerNodeId, executing ? open.nodeId : '');
        if (executing) {
          assert.equal(row.processId, open.processId);
          assert.equal(row.processGeneration, open.processGeneration);
        }
      }
      assert.deepEqual(Object.fromEntries(seen.map(row => [row.role, [row.code, row.direction, row.cause]])),
        { execution, ingress });
    });
  }
  const settlement = async open => (await rows('[phase-time]'))
    .filter(row => row.invocationId === open.invocationId && row.stage.startsWith('websocket-workerd-'))
    .map(row => row.stage);

  async function closeSignal(open, scenario) {
    const prefix = `close-signal:${scenario}:${open.invocationId}:`;
    const nativeSignals = async () => {
      const nativeLog = await cluster.compose(['exec', '-T', node, 'cat', '/var/lib/coworkerd/logs/workerd.log']);
      return nativeLog.split('\n').filter(line => line.startsWith(prefix));
    };
    const route = `${tenant.path}/workers/socket/logs`;
    let lastReply;
    let lastPollAtUnixMs;
    try {
      const signal = await eventually(`the tenant log includes the ${scenario} close-signal for ${open.invocationId}`, async () => {
        lastReply = await cluster.api(route, { token: tenant.token });
        lastPollAtUnixMs = Date.now();
        const matches = lastReply.lines.filter(row => row.message?.startsWith(prefix));
        assert.equal(matches.length, 1);
        const { nodeId, processId, workerId, versionId, message } = matches[0];
        assert.deepEqual({ nodeId, processId, workerId, versionId },
          { nodeId: node, processId: open.processId, workerId: worker, versionId: open.versionId });
        assert.match(message.slice(prefix.length), /^false:\d+$/);
        return message;
      });
      await eventually(`the native log includes the same ${scenario} close-signal`, async () => {
        assert.deepEqual(await nativeSignals(), [signal]);
      });
    } catch (error) {
      const directRoute = `/__coworkerd/logs?worker=${worker}`;
      const [native, direct, state] = await Promise.allSettled([
        nativeSignals(),
        request(cluster.urls[node], directRoute, { token: cluster.management }).then(reply => json(reply, 200, directRoute)),
        cluster.state(node).then(({ tenantLogPosts, processes }) => ({
          tenantLogPosts, workerLogs: processes.output?.workerLogs,
          processOutput: processes.entries.find(row => row.processId === open.processId)?.output,
        })),
      ]);
      console.error('WebSocket close log evidence', JSON.stringify({
        scenario, open, native: native.value ?? native.reason?.message,
        api: lastReply, lastPollAtUnixMs, direct: direct.value ?? direct.reason?.message,
        state: state.value ?? state.reason?.message, collectedAtUnixMs: Date.now(),
      }));
      throw error;
    }
  }

  for (const scenario of ['worker-first', 'client-first']) {
    await withSocket(scenario, async (socket, open, closed) => {
      await eventually('exactly one relay owns this WebSocket', async () => {
        const owners = (await rows('[phase-time]')).filter(row =>
          row.invocationId === open.invocationId &&
          ['websocket-native-retained', 'websocket-accepting-open'].includes(row.stage));
        assert.equal(owners.length, 1);
        assert.equal(owners[0].stage, 'websocket-accepting-open');
      });
      if (scenario === 'worker-first') socket.send('close');
      else socket.close(1000, scenario);
      assert.deepEqual(await closed, [1000, scenario]);
      const direction = scenario === 'worker-first' ? 'worker' : 'client';
      await closure(open, [1000, direction, ''], [1000, direction, '']);
      await eventually('the relay returns its place', async () => {
        assert.equal((await cluster.state(node)).webSockets.inUse, 0);
      });
      // The pinned runtime can return its generic proxy error after a
      // client-first close even with the old two-relay path.
      if (scenario === 'worker-first') {
        await eventually('the native request returns normally', async () => {
          assert.deepEqual(await settlement(open), ['websocket-workerd-complete']);
        });
      }
      await closeSignal(open, scenario);
      assert.ok(!(await settlement(open)).includes('websocket-workerd-grace-expired'));
    });
  }

  // Both registrations pin the same tenant entry. Retiring one must leave
  // the other usable, and only the final close can remove the tenant.
  const places = count => eventually('local WebSocket place count ' + count, async () => {
    const { webSockets } = await cluster.state(node);
    assert.equal(webSockets.inUse, count);
    assert.equal(webSockets.open, count);
    for (const counts of [webSockets.places, webSockets.ingress.tenants, webSockets.execution.tenants]) {
      assert.equal(counts[tenant.name], count || undefined);
    }
  });
  await withSocket('sharing-first', async (first, firstOpen, firstClosed) => {
    await withSocket('sharing-second', async (second, secondOpen, secondClosed) => {
      await places(2);
      first.close(1000, 'first');
      assert.deepEqual(await firstClosed, [1000, 'first']);
      await closure(firstOpen, [1000, 'client', ''], [1000, 'client', '']);
      await places(1);
      second.send('close');
      assert.deepEqual(await secondClosed, [1000, 'worker-first']);
      await closure(secondOpen, [1000, 'worker', ''], [1000, 'worker', '']);
      await places(0);
    });
  });

  await withSocket('manual', async (socket, open, closed) => {
    socket.close(1000, 'manual');
    assert.deepEqual(await closed, [1000, 'manual']);
    await closure(open, [1000, 'client', 'grace'], [1000, 'client', 'grace']);
    await eventually('the grace expiry cancels the unanswered native request', async () => {
      assert.deepEqual(await settlement(open), ['websocket-workerd-grace-expired']);
      assert.equal((await cluster.state(node)).webSockets.inUse, 0);
    });
  });

  await withSocket('process-exit', async (_, open, closed) => {
    const { processes } = await cluster.state(node);
    const current = processes.entries.find(row => row.processId === open.processId && row.generation === open.processGeneration);
    assert.ok(Number.isInteger(current?.pid) && current.pid > 1);
    await cluster.compose(['exec', '-T', node, 'sh', '-c', 'kill -KILL "$1"', 'sh', String(current.pid)]);
    assert.deepEqual(await closed, [1011, 'RESULT_UNCERTAIN']);
    await closure(open, [1011, 'node', 'worker-lost'], [1011, 'worker', '']);
  });
  await eventually('the replacement serves requests', async () => {
    assert.deepEqual(await ready(), { status: 200, text: 'ready' });
  });

  await withSocket('drain', async (_, open, closed) => {
    const result = await request(cluster.urls[node], '/__coworkerd/drain', { method: 'POST', token: cluster.management });
    assert.equal(result.status, 200);
    assert.deepEqual(JSON.parse(result.text).webSockets, { ingress: 1, execution: 1, toldToGoAway: 2 });
    assert.deepEqual(await closed, [1001, 'the node is draining']);
    await closure(open, [1001, 'node', 'drain'], [1001, 'node', 'drain']);
  });
}
