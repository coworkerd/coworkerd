import assert from 'node:assert/strict';
import { rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, json, request } from './cluster.mjs';
import { pinnedIngress } from './pinned-ingress.mjs';

export const statelessOrigin = { tenant: 'stateless-waits', leaseMs: 30_000, delayMs: 1800 };

async function ordinary(cluster) {
  const { processes } = await cluster.state(cluster.nodes[0]);
  const child = processes.entries.find(entry => entry.processClass === 'ordinary');
  assert.ok(child?.lifecycle);
  return { child, rotation: processes.rotation };
}

export async function statelessWarmOwner(cluster) {
  const url = cluster.urls[cluster.nodes[0]];
  await eventually('the initial process has no ordinary copy owners', async () => {
    assert.equal((await ordinary(cluster)).child.lifecycle.copyThreads, 0);
  });
  const tenant = await cluster.tenant('stateless-warm');
  const workerId = `${tenant.name}/counter`;
  await cluster.deploy(tenant, 'counter', `
    let calls = 0;
    export default { fetch() { return new Response(String(++calls)); } };
  `);
  const node = cluster.nodes[0];
  const forwardsBefore = (await cluster.state(node)).httpForwarder.direct;
  const call = () => request(url, '/' + workerId);
  const first = await call();
  assert.equal(first.status, 200);
  const second = await call();
  assert.deepEqual(second, { status: 200, text: String(Number(first.text) + 1) });
  const starts = await eventually('the owner exited and the evaluated isolate stayed warm', async () => {
    const { lifecycle } = (await ordinary(cluster)).child;
    assert.equal(lifecycle.copyThreads, 0);
    assert.ok(lifecycle.residentWorkers.some(copy => copy.workerId === workerId));
    return lifecycle.copyThreadStarts;
  }, { timeout: 5000, interval: 50 });
  assert.deepEqual(await call(), { status: 200, text: String(Number(second.text) + 1) });
  await eventually('the new owner start appears in the node lifecycle snapshot', async () => {
    assert.equal((await ordinary(cluster)).child.lifecycle.copyThreadStarts, starts + 1);
    assert.ok((await cluster.state(node)).httpForwarder.direct >= forwardsBefore + 3);
  }, { timeout: 5000, interval: 50 });
}

export async function statelessColdWait(cluster) {
  const node = cluster.nodes[0];
  const tenant = await cluster.tenant('stateless-cold-wait');
  const workerId = `${tenant.name}/counter`;
  await cluster.deploy(tenant, 'counter', `
    let calls = 0;
    export default { fetch() { return new Response(String(++calls)); } };
  `);
  const loops = await cluster.forwardingLoopCount(node);
  const diagnosticLoops = cluster.nodeEnvironment?.(node)?.COWORKERD_FORWARDING_HEADER_FOR_TEST === '1'
    ? loops : undefined;
  const clients = Array.from({ length: 3 }, () => pinnedIngress(cluster.urls[node], diagnosticLoops));
  try {
    // Establish each TCP connection without warming the Worker.
    for (const client of clients) await client.request('/missing-cold-owner-probe/worker');
    const gate = join(cluster.ordinaryJoinGate, 'hold.load');
    await writeFile(gate, '');
    const path = '/' + workerId;
    const callers = [];
    const ingressOwners = new Map();
    const call = async (client = clients[0], signal = AbortSignal.timeout(20000)) => {
      callers.push(client);
      const { status, text } = await client.request(path, { signal });
      return { status, text };
    };
    const snapshot = async () => {
      const { processes, executions } = await cluster.state(node);
      const child = processes.entries.find(entry => entry.processClass === 'ordinary');
      assert.ok(child?.lifecycle);
      const { copyOwners, copyThreads, resourceBudget } = child.lifecycle;
      const attempts = executions.filter(row => row.target === workerId + '@v1' &&
        row.processId === child.processId && row.processGeneration === child.generation)
        .sort((a, b) => a.sequence - b.sequence);
      return { pid: child.pid, generation: child.generation, copyOwners, copyThreads,
        descriptors: resourceBudget.descriptors, attempts };
    };
    // Each receiving node owner has one native session to the same bootstrapping copy.
    const waitForColdCalls = (count, inFlight, initial) => eventually(
      `${count} prepared Opens and ${inFlight} active calls on one bootstrapping owner`, async () => {
        const current = await snapshot();
        const details = JSON.stringify(current);
        assert.equal(current.copyThreads, 1, details);
        assert.equal(current.copyOwners.length, 1, details);
        assert.equal(current.copyOwners[0].ready, false, details);
        assert.equal(current.copyOwners[0].inFlight, inFlight, details);
        assert.equal(current.attempts.length, count, details);
        const opens = current.attempts.map((row, index) => {
          assert.equal(row.openAttempts?.length, 1, details);
          assert.equal(row.openAttempts[0].outcome, 'prepared', details);
          const [open] = row.openAttempts;
          const client = callers[index];
          const known = client.owner ?? ingressOwners.get(client);
          if (known !== undefined) assert.equal(open.nodeOwner, known, 'receipts retain the pinned owner: ' + details);
          ingressOwners.set(client, open.nodeOwner);
          return open;
        });
        const [firstOpen] = opens;
        const sessions = new Map();
        for (const open of opens) {
          assert.ok(Number.isInteger(open.nodeOwner) &&
            (loops ? open.nodeOwner >= 1 && open.nodeOwner <= loops : open.nodeOwner === 0), details);
          assert.deepEqual([open.owner, open.ownerIncarnation],
            [firstOpen.owner, firstOpen.ownerIncarnation], details);
          const session = sessions.get(open.nodeOwner) ?? { id: open.session, sequences: [] };
          assert.equal(open.session, session.id, details);
          session.sequences.push(open.sequence);
          sessions.set(open.nodeOwner, session);
        }
        assert.equal(new Set([...sessions.values()].map(session => session.id)).size, sessions.size, details);
        for (const session of sessions.values()) {
          assert.deepEqual(session.sequences.sort((a, b) => a - b),
            Array.from({ length: session.sequences.length }, (_, index) => index + 1), details);
        }
        // Six fixed copy-owner descriptors, plus one socket per exact receiving-owner session.
        assert.equal(current.descriptors, 6 + sessions.size, details);
        if (initial) {
          assert.deepEqual([current.pid, current.generation], [initial.pid, initial.generation], details);
          assert.deepEqual(firstOpen, initial.attempts[0].openAttempts[0], details);
        }
        return current;
      }, { timeout: 4000, interval: 25 });
    const first = call();
    first.catch(() => {});
    try {
      const initial = await waitForColdCalls(1, 1);
      const second = call(clients[1]);
      second.catch(() => {});
      await waitForColdCalls(2, 2, initial);
      const controller = new AbortController();
      const cancelled = call(clients[2], controller.signal);
      cancelled.catch(() => {});
      try {
        await waitForColdCalls(3, 3, initial);
      } finally {
        controller.abort();
      }
      await assert.rejects(cancelled, { name: 'AbortError' });
      const remaining = await waitForColdCalls(3, 2, initial);
      assert.equal(await Promise.race([second.then(() => 'answered'), delay(2050, 'waiting')]), 'waiting',
        'the parked call must survive the original two-second native receipt deadline');
      await rm(gate);
      const replies = await Promise.all([first, second]);
      assert.deepEqual(replies.map(reply => reply.status), [200, 200]);
      assert.deepEqual(replies.map(reply => reply.text).sort(), ['1', '2']);
      assert.deepEqual(await call(), { status: 200, text: '3' });
      await eventually('the next receipt retains the first connection owner', async () => {
        const { attempts } = await snapshot();
        assert.equal(attempts.length, 4);
        assert.equal(attempts.at(-1).openAttempts[0].nodeOwner, ingressOwners.get(clients[0]));
      });
      const { owner } = initial.attempts[0].openAttempts[0];
      const sessions = [...new Map(remaining.attempts.map(row => {
        const {nodeOwner, session} = row.openAttempts[0];
        return [nodeOwner, {nodeOwner, session}];
      })).values()];
      console.log(JSON.stringify({event: 'ordinary-cold-owner-wait', owner, sessions, descriptors: remaining.descriptors,
        generation: remaining.generation, prepared: remaining.attempts.length, survivors: replies.map(reply => reply.text)}));
    } finally {
      await rm(gate, { force: true });
      await Promise.allSettled([first]);
    }
  } finally {
    for (const client of clients) client.close();
  }
}

export async function statelessColdCancel(cluster) {
  const node = cluster.nodes[0];
  const tenant = await cluster.tenant('stateless-cold-cancel');
  const workerId = `${tenant.name}/counter`;
  await cluster.deploy(tenant, 'counter', `
    let calls = 0;
    export default { fetch() { return new Response(String(++calls)); } };
  `);
  const path = '/' + workerId;
  const gate = join(cluster.ordinaryJoinGate, 'hold.load');
  await writeFile(gate, '');
  const client = new AbortController();
  const cancelled = fetch(cluster.urls[node] + path, { signal: client.signal });
  cancelled.catch(() => {});
  try {
    await eventually('first call is bootstrapping a cold ordinary owner', async () => {
      const { lifecycle } = (await ordinary(cluster)).child;
      assert.ok(lifecycle.copyOwners.some(owner => !owner.ready && owner.inFlight === 1));
    }, { timeout: 3500, interval: 25 });
    client.abort();
    await assert.rejects(cancelled, { name: 'AbortError' });
    await eventually('the cancelled bootstrap released its call and owner descriptors', async () => {
      const { lifecycle } = (await ordinary(cluster)).child;
      assert.equal(lifecycle.copyThreads, 0);
      assert.equal(lifecycle.resourceBudget.descriptors, 0);
    }, { timeout: 4000, interval: 50 });
    await rm(gate);
    assert.deepEqual(await request(cluster.urls[node], path, { timeout: 8000 }), { status: 200, text: '1' });
  } finally {
    await rm(gate, { force: true });
    client.abort();
    await Promise.allSettled([cancelled]);
  }
}

export async function statelessTenantWaitingIsolation(cluster) {
  const [node] = cluster.nodes;
  const url = cluster.urls[node];
  const blocked = await cluster.tenant('waiting-isolation');
  const waitingWorker = blocked.name + '/wait';
  await cluster.deploy(blocked, 'wait', `
    export default { async fetch(request) {
      if (request.method !== 'POST') return new Response('ready');
      const id = new URL(request.url).searchParams.get('id');
      const payload = await request.text();
      return Response.json({id, payload, node: request.cf.nodeId});
    } };
  `);
  const neighbors = [];
  for (const name of ['waiting-neighbor-a', 'waiting-neighbor-b']) {
    const tenant = await cluster.tenant(name);
    await cluster.deploy(tenant, 'probe', `
      export default { fetch() { return new Response(${JSON.stringify(name)}); } };
    `);
    neighbors.push(tenant);
  }

  assert.deepEqual(await request(url, '/' + waitingWorker), { status: 200, text: 'ready' });
  const sample = async () => {
    const state = await cluster.state(node);
    const children = state.processes.entries.filter(entry => entry.processClass === 'ordinary');
    assert.equal(children.length, 1);
    const [child] = children;
    assert.ok(child.pid > 0 && child.lifecycle && child.state === 'ready');
    const active = child.lifecycle.residentWorkers
      .filter(copy => copy.workerId === waitingWorker)
      .reduce((total, copy) => total + copy.active, 0);
    return {pid: child.pid, generation: child.generation, roots: state.placement.inFlight.roots,
      active, attempts: state.processes.nativeExecutionMemory.attemptBytes};
  };
  const baseline = await eventually('waiting tenant warmed and the node is quiet', async () => {
    const current = await sample();
    assert.equal(current.roots, 0);
    assert.equal(current.active, 0);
    assert.equal(current.attempts, 0);
    return current;
  });
  const sameChild = current => {
    assert.equal(current.pid, baseline.pid);
    assert.equal(current.generation, baseline.generation);
  };

  const waiting = 520;
  const batchSize = 26;
  const controller = new AbortController();
  const signal = AbortSignal.any([cluster.signal, controller.signal, AbortSignal.timeout(45_000)]);
  const offers = [];
  const encoder = new TextEncoder();
  let completed = 0;
  let firstError;
  try {
    for (let index = 0; index < waiting; ++index) {
      const id = String(index);
      let input;
      const upload = new ReadableStream({ start(stream) {
        input = stream;
        stream.enqueue(encoder.encode('hold-' + id));
      } });
      const call = fetch(url + '/' + waitingWorker + '?id=' + id, {
        method: 'POST', body: upload, duplex: 'half', signal,
      }).then(async response => {
        const body = await response.text();
        assert.equal(response.status, 200, id + ' ' + body);
        assert.deepEqual(JSON.parse(body), {id, payload: 'hold-' + id + '-done', node});
      }).catch(error => {
        firstError ??= error;
        throw error;
      }).finally(() => { ++completed; });
      call.catch(() => {});
      offers.push({ input, call });
      if ((index + 1) % batchSize === 0) await delay(10, undefined, { signal });
    }
    const held = await eventually('520 accepted calls wait for their upload tail', async () => {
      if (firstError) throw firstError;
      assert.equal(completed, 0);
      const current = await sample();
      sameChild(current);
      assert.equal(current.roots, waiting);
      assert.equal(current.active, waiting);
      return current;
    }, { timeout: 10000, interval: 40 });

    for (const tenant of neighbors) {
      const probe = await request(url, '/' + tenant.name + '/probe', { timeout: 3000 });
      assert.deepEqual(probe, { status: 200, text: tenant.name });
      assert.equal(completed, 0, 'the probe must finish with every upload still held');
      const current = await sample();
      sameChild(current);
      assert.equal(current.active, waiting);
    }

    for (let start = 0; start < offers.length; start += batchSize) {
      const batch = offers.slice(start, start + batchSize);
      for (const { input } of batch) {
        input.enqueue(encoder.encode('-done'));
        input.close();
      }
      await Promise.all(batch.map(({call}) => call));
    }
    assert.equal(completed, waiting);
    const quiet = await eventually('all waiting invocations and their charges returned', async () => {
      const current = await sample();
      sameChild(current);
      assert.equal(current.roots, baseline.roots);
      assert.equal(current.active, baseline.active);
      assert.equal(current.attempts, baseline.attempts);
      return current;
    });
    console.log(JSON.stringify({waiting, neighbors: neighbors.map(({name}) => name),
      completed, held, quiet}));
  } finally {
    controller.abort();
    await Promise.allSettled(offers.map(({call}) => call));
  }
}

export async function statelessWaits(cluster) {
  const url = cluster.urls[cluster.nodes[0]];
  const tenant = await cluster.tenant(statelessOrigin.tenant);
  const path = `/${tenant.name}/worker`;
  await cluster.deploy(tenant, 'worker', `export default { async fetch(request) {
    const action = new URL(request.url).searchParams.get('action');
    if (action === 'slow') return new Response(await (await fetch('http://budget-origin:8080/')).text());
    if (action === 'sse') {
      return new Response(new ReadableStream({
        start(controller) {
          controller.enqueue(new TextEncoder().encode('data: ready\\n\\n'));
        },
        async pull(controller) {
          await scheduler.wait(3000);
          controller.close();
        },
      }), { headers: { 'content-type': 'text/event-stream' } });
    }
    return new Response('ready');
  } };`);
  await cluster.deploy(tenant, 'other', 'export default { fetch() { return new Response("other"); } };');
  const sameTenant = path.slice(1);
  const assertWaiting = async count => eventually(`${count} waiting calls share one copy`, async () => {
    const { child } = await ordinary(cluster);
    const copies = child.lifecycle.residentWorkers.filter(copy => copy.workerId === sameTenant && copy.active > 0);
    assert.equal(copies.length, 1);
    assert.ok(copies[0].active >= count);
  }, { timeout: 1500, interval: 40 });
  const replies = [];
  const abort = new AbortController();
  const readers = [];
  try {
    for (let i = 0; i < 4; ++i) {
      const response = await fetch(url + path + '?action=sse', { signal: abort.signal });
      assert.equal(response.status, 200);
      const reader = response.body.getReader();
      readers.push(reader);
      assert.match(new TextDecoder().decode((await reader.read()).value), /data: ready/);
    }
    await assertWaiting(4);
    assert.deepEqual(await request(url, path), { status: 200, text: 'ready' });
    assert.deepEqual(await request(url, `/${tenant.name}/other`), { status: 200, text: 'other' });
    await Promise.all(readers.map(async reader => assert.equal((await reader.read()).done, true)));
    for (let i = 0; i < 4; ++i) replies.push(request(url, path + '?action=slow'));
    await assertWaiting(4);
    assert.deepEqual(await request(url, path), { status: 200, text: 'ready' });
    assert.deepEqual(await request(url, `/${tenant.name}/other`), { status: 200, text: 'other' });
    for (const reply of await Promise.all(replies)) assert.deepEqual(reply, { status: 200, text: 'origin' });
  } finally {
    abort.abort();
    await Promise.allSettled(replies);
  }
}

export async function statelessRotation(cluster) {
  const url = cluster.urls[cluster.nodes[0]];
  const { memory, processes } = await cluster.state(cluster.nodes[0]);
  const executionBytes = memory.budgetBytes - Math.floor(memory.budgetBytes / 5);
  assert.equal(processes.configuration.threadedMemoryBytes, Math.floor(executionBytes / processes.entries.length));
  assert.equal(processes.configuration.executionPoolBytes, processes.entries.length > 1 ? executionBytes : 0);
  const tenant = await cluster.tenant('stateless-rotation');
  const path = `/${tenant.name}/worker`;
  await cluster.deploy(tenant, 'worker', 'export default { fetch() { return new Response("ready"); } };');
  const { child: initial } = await ordinary(cluster);
  for (let n = 0; n < 2; ++n) {
    await eventually('quiet process has released its copy threads', async () => {
      const { child } = await ordinary(cluster);
      assert.equal(child.lifecycle.copyThreads, 0);
    });
    assert.deepEqual(await request(url, path), { status: 200, text: 'ready' });
    if ((await ordinary(cluster)).child.generation !== initial.generation) break;
  }
  await eventually('copy-thread counter requested and completed a rotation', async () => {
    const { child, rotation } = await ordinary(cluster);
    assert.ok(child.generation > initial.generation);
    assert.ok(rotation.requestedByReason['thread-starts'] >= 1);
    const record = rotation.recent.find(entry => entry.oldPid === initial.pid);
    assert.equal(record?.outcome, 'completed');
    assert.equal(record.drainFirst, false);
    assert.ok(record.readyAtUnixMs <= record.oldExitedAtUnixMs);
  });
  assert.deepEqual(await request(url, path), { status: 200, text: 'ready' });
}

export async function statelessMemoryRotation(cluster) {
  const [node] = cluster.nodes;
  const { child: before } = await ordinary(cluster);
  const { requests: [rotation] } = json(await request(cluster.urls[node],
    '/__coworkerd/rotate?process=' + before.processId, { method: 'POST', token: cluster.management }),
  200, 'request a rotation without room for two processes');
  await eventually('the old generation exits before its replacement starts', async () => {
    const { child, rotation: state } = await ordinary(cluster);
    const record = state.recent.find(row => row.requestIds.includes(rotation.requestId));
    assert.equal(record?.outcome, 'completed');
    assert.equal(record.drainFirst, true);
    assert.equal(record.oldPid, before.pid);
    assert.equal(record.newPid, child.pid);
    assert.equal(child.generation, before.generation + 1);
    assert.equal(child.state, 'ready');
    assert.ok(record.oldExitedAtUnixMs > 0 && child.spawnedAtUnixMs >= record.oldExitedAtUnixMs);
  });
}

export async function statelessCopyGrowth(cluster) {
  const url = cluster.urls[cluster.nodes[0]];
  const tenant = await cluster.tenant('stateless-growth');
  const workerId = `${tenant.name}/busy`;
  const path = '/' + workerId;
  await cluster.deploy(tenant, 'busy', `
    let calls = 0;
    export default { async fetch(request) {
      const call = ++calls;
      if (new URL(request.url).searchParams.has('busy')) {
        const until = Date.now() + 6500;
        let checksum = call;
        for (let chunk = 0; chunk < 80 && Date.now() < until; ++chunk) {
          for (let i = 0; i < 200_000_000; ++i) {
            checksum = Math.imul(checksum ^ i, 1664525) + 1013904223 | 0;
          }
          await scheduler.wait(1);
        }
        return Response.json({ call, checksum });
      }
      return Response.json({ call });
    } };
  `);
  assert.equal((await request(url, path)).status, 200);
  const busy = request(url, path + '?busy', { timeout: 15000 });
  busy.catch(() => {});
  try {
    const before = await eventually('one busy copy on a node with spare scheduled CPU', async () => {
      const { lifecycle } = (await ordinary(cluster)).child;
      const copies = lifecycle.residentWorkers.filter(copy => copy.workerId === workerId);
      assert.equal(copies.length, 1);
      assert.ok(lifecycle.copyOwners.find(owner => owner.instance === copies[0].instance)?.cpuPermille >= 700);
      assert.ok(lifecycle.copyCpuUsedPermille + 700 <= lifecycle.copyCpuCapacityPermille);
      return lifecycle;
    }, { timeout: 5500, interval: 50 });
    const reply = await request(url, path);
    assert.equal(reply.status, 200);
    assert.equal(JSON.parse(reply.text).call, 1);
    await eventually('the busy logical Worker got exactly one additional copy', async () => {
      const { lifecycle } = (await ordinary(cluster)).child;
      assert.equal(lifecycle.copyThreadStarts, before.copyThreadStarts + 1);
      assert.equal(lifecycle.copyThreads, 2);
      assert.equal(lifecycle.residentWorkers.filter(copy => copy.workerId === workerId).length, 2);
      assert.equal(lifecycle.resourceBudget.copyThreadChargeBytes, 0);
      assert.equal(lifecycle.resourceBudget.copyThreadReservedBytes, 0);
      assert.ok(lifecycle.resourceBudget.processRssBytes > 0);
    }, { timeout: 5000, interval: 50 });
    assert.equal((await busy).status, 200);
    const quiet = await eventually('both quiet owners return their descriptors', async () => {
      const { lifecycle } = (await ordinary(cluster)).child;
      assert.equal(lifecycle.copyThreads, 0);
      assert.equal(lifecycle.resourceBudget.descriptors, 0);
      assert.equal(lifecycle.residentWorkers.filter(copy => copy.workerId === workerId).length, 2);
      assert.equal(lifecycle.resourceBudget.copyThreadReservedBytes, 0);
      return lifecycle;
    });
    assert.equal((await request(url, path)).status, 200);
    await eventually('quiet work reattaches exactly one retained copy', async () => {
      const { lifecycle } = (await ordinary(cluster)).child;
      assert.equal(lifecycle.copyThreadStarts, quiet.copyThreadStarts + 1);
      assert.equal(lifecycle.createdIsolates, quiet.createdIsolates);
    });
  } finally {
    await busy;
  }
}

export async function statelessCopyEviction(cluster) {
  const url = cluster.urls[cluster.nodes[0]];
  const tenant = await cluster.tenant('stateless-eviction');
  const workerId = `${tenant.name}/counter`;
  const path = '/' + workerId;
  const baseline = (await ordinary(cluster)).child;
  await cluster.deploy(tenant, 'counter', `
    let calls = 0;
    export default { fetch() { return new Response(String(++calls)); } };
  `);
  assert.equal((await request(url, path)).status, 200);
  const warm = await eventually('the last owner joined while its slot remained cached', async () => {
    const { lifecycle } = (await ordinary(cluster)).child;
    assert.equal(lifecycle.copyThreads, 0);
    const slot = lifecycle.residentWorkers.find(copy => copy.workerId === workerId);
    assert.ok(slot);
    return { lifecycle, slot };
  }, { timeout: 5000, interval: 50 });
  await eventually('age expiry releases the cached slot and its reservation', async () => {
    const { lifecycle } = (await ordinary(cluster)).child;
    assert.ok(!lifecycle.residentWorkers.some(copy => copy.workerId === workerId));
    assert.ok(lifecycle.resourceBudget.evicted > warm.lifecycle.resourceBudget.evicted);
    assert.equal(lifecycle.resourceBudget.descriptors, 0);
    assert.equal(lifecycle.resourceBudget.residents, baseline.lifecycle.resourceBudget.residents);
    assert.equal(lifecycle.resourceBudget.memoryBytes, baseline.lifecycle.resourceBudget.memoryBytes);
  }, { timeout: 7000, interval: 50 });
  assert.deepEqual(await request(url, path), { status: 200, text: '1' });
  await eventually('the evicted slot is replaced by a newly evaluated isolate', async () => {
    const { lifecycle } = (await ordinary(cluster)).child;
    const reload = lifecycle.residentWorkers.find(copy => copy.workerId === workerId);
    assert.ok(reload);
    assert.notEqual(reload.instance, warm.slot.instance);
  });
}

export async function statelessStreamingBuffers(cluster) {
  const url = cluster.urls[cluster.nodes[0]];
  const tenant = await cluster.tenant('stateless-stream-bytes');
  const workerId = `${tenant.name}/echo`;
  const path = '/' + workerId;
  await cluster.deploy(tenant, 'echo', `
    export default { fetch(request) {
      if (request.method === 'GET') return new Response('ready');
      const reader = request.body.getReader();
      let first = true;
      return new Response(new ReadableStream({
        async pull(controller) {
          if (!first) await scheduler.wait(50);
          first = false;
          const { value, done } = await reader.read();
          if (done) controller.close();
          else controller.enqueue(value);
        },
        cancel(reason) { return reader.cancel(reason); },
      }));
    } };
  `);
  assert.equal((await request(url, path)).status, 200);
  // A completed warm-up can retire its kernel owner before this observation.
  // The retained isolate is the warm state; session reuse is checked below while
  // uploads are explicitly held open, using the actual native receipts.
  await eventually('the ordinary isolate is warm', async () => {
    const { lifecycle } = (await ordinary(cluster)).child;
    assert.ok(lifecycle.residentWorkers.some(copy => copy.workerId === workerId));
  }, { timeout: 4000, interval: 40 });
  const node = cluster.nodes[0];
  const loops = await cluster.forwardingLoopCount(node);
  const count = Math.max(2, loops + 1); // At least two calls must share a dialing owner.
  const before = (await cluster.state(node)).executions.reduce((max, row) => Math.max(max, row.sequence), 0);
  const expected = Buffer.alloc(512 * 1024, 0x61);
  const transfers = [];
  // Exercise ordinary upload and response beyond the fixed envelope floor.
  // The flow checks use a fixed small payload and a deliberately slow reader.
  const abort = new AbortController();
  try {
    const finishUploads = [];
    for (let index = 0; index < count; ++index) {
      const body = new ReadableStream({ start(controller) {
        controller.enqueue(expected.subarray(0, expected.length / 2));
        finishUploads.push(() => {
          controller.enqueue(expected.subarray(expected.length / 2));
          controller.close();
        });
      } });
      const response = await fetch(url + path, { method: 'POST', body, duplex: 'half',
        headers: { 'content-length': String(expected.length) }, signal: abort.signal });
      assert.equal(response.status, 200);
      transfers.push(response);
    }
    await eventually('active streams multiplex one native session per dialing owner', async () => {
      const state = await cluster.state(node);
      const child = state.processes.entries.find(entry => entry.processClass === 'ordinary');
      assert.ok(child?.lifecycle);
      const { lifecycle } = child;
      const active = lifecycle.residentWorkers.filter(copy => copy.workerId === workerId && copy.active);
      assert.equal(active.length, 1);
      assert.equal(active[0].active, count);
      assert.equal(lifecycle.copyThreads, 1);
      const rows = state.executions.filter(row => row.sequence > before && row.target === workerId + '@v1');
      assert.equal(rows.length, count);
      const sessions = new Map();
      const kernelOwners = new Set();
      for (const row of rows) {
        assert.equal(row.processId, child.processId);
        assert.equal(row.processGeneration, child.generation);
        assert.equal(row.openAttempts?.length, 1);
        const [receipt] = row.openAttempts;
        assert.equal(receipt.outcome, 'prepared');
        assert.ok(receipt.owner > 0 && receipt.ownerIncarnation > 0 && receipt.session > 0);
        assert.ok(loops ? receipt.nodeOwner >= 1 && receipt.nodeOwner <= loops : receipt.nodeOwner === 0);
        kernelOwners.add(`${receipt.owner}:${receipt.ownerIncarnation}`);
        if (sessions.has(receipt.nodeOwner)) {
          assert.equal(receipt.session, sessions.get(receipt.nodeOwner), 'same dialing owner reuses its session');
        } else sessions.set(receipt.nodeOwner, receipt.session);
      }
      assert.equal(kernelOwners.size, 1, 'all streams share the same kernel execution owner');
      assert.ok(sessions.size < count, 'at least one session actually multiplexes concurrent calls');
      // Six kernel owner-loop descriptors plus one socket per dialing owner.
      // With loops absent, sessions.size must be one: require exactly seven
      // descriptors, so opening a separate socket per request still fails.
      assert.equal(lifecycle.resourceBudget.descriptors, 6 + sessions.size);
      assert.ok(lifecycle.resourceBudget.processRssBytes > 0);
      const budget = lifecycle.resourceBudget;
      assert.equal(budget.claimHeadroomBytes, budget.memoryMaximum - budget.admissionMaximum);
    }, { timeout: 4000, interval: 40 });
    for (const finish of finishUploads) finish();
    assert.deepEqual(await request(url, path), { status: 200, text: 'ready' });
    for (const response of transfers) assert.deepEqual(Buffer.from(await response.arrayBuffer()), expected);
    const interrupted = await fetch(url + path, { method: 'POST', body: expected, signal: abort.signal });
    assert.equal(interrupted.status, 200);
    const reader = interrupted.body.getReader();
    assert.ok((await reader.read()).value.length > 0);
    abort.abort();
    await eventually('the drained transport and owner returned all ordinary descriptor credits', async () => {
      const { lifecycle } = (await ordinary(cluster)).child;
      assert.equal(lifecycle.copyThreads, 0);
      assert.equal(lifecycle.resourceBudget.descriptors, 0);
      assert.ok(lifecycle.residentWorkers.every(copy => copy.active === 0));
    });
  } finally {
    abort.abort();
  }
}
