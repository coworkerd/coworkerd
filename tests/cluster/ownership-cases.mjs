import assert from 'node:assert/strict';
import { once } from 'node:events';
import { createRequire } from 'node:module';
import { randomBytes } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, json, request, waitForDurableMembership } from './cluster.mjs';
import { fixtureStore } from './fixture-store.mjs';
import { ownership, transition } from './ownership-chain.mjs';

// Only an explicit pre-start refusal is safe to replay, especially on POST.
async function duringTransition(cluster, name, run, worker) {
  let retries = 0;
  const send = async (...args) => {
    for (let attempt = 0; ; ++attempt) {
      const response = await request(...args);
      if (response.status < 400 || attempt === 3 ||
          JSON.parse(response.text)?.error !== 'execution rejected before start') return response;
      await delay(100);
      ++retries;
    }
  };
  try {
    await run(cluster, await fixture(cluster, send, worker));
  } finally {
    console.log(name, 'retries', retries);
  }
}

async function fixture(cluster, send, worker) {
  const tenant = await cluster.tenant('ownership');
  const change = await cluster.deploy(tenant, 'worker', worker ?? `
    import { DurableObject } from 'cloudflare:workers';
    export class Ledger extends DurableObject {
      instance = crypto.randomUUID();
      async fetch(request) {
        if (request.method === 'POST') await this.ctx.storage.put('value', await request.json());
        return Response.json({ instance: this.instance, value: await this.ctx.storage.get('value') });
      }
    }
    export default { fetch(request, env) { return env.LEDGER.getByName('one').fetch(request); } };
  `, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Ledger'] }],
    durable_objects: { bindings: [{ name: 'LEDGER', class_name: 'Ledger' }] },
  } });
  if (send) await cluster.waitForChange(tenant.path, change);
  const view = () => cluster.api(`${tenant.path}/workers/worker/namespaces/Ledger`, { token: tenant.token });
  const call = (node, value) => (send ?? request)(cluster.urls[node], '/' + tenant.name + '/worker', {
    timeout: 30000, ...(value && { method: 'POST', body: value }),
  });
  const read = async node => {
    const result = json(await call(node), 200, 'read through ' + node);
    assert.equal(result.value, 'original');
    return result.instance;
  };
  const open = async node => {
    const write = async () => {
      const first = json(await call(node, 'original'), 200, 'write ledger');
      assert.equal(first.value, 'original');
      return first.instance;
    };
    const instance = send ? await write() : await eventually('open ledger', write);
    const { namespaceId, owners } = await view();
    assert.equal(owners.length, 1);
    const [owner] = owners;
    const listing = () => ownership(cluster, namespaceId, owner.shard);
    return { owner, instance, listing };
  };
  return { read, call, open, view, path: '/' + tenant.name + '/worker' };
}

const stop = (cluster, ...nodes) => cluster.compose(['stop', '--timeout', '45', ...nodes], { timeout: 75000 });
async function start(cluster, ...nodes) {
  await cluster.compose(['start', ...nodes]);
  for (const node of nodes) {
    await eventually(node + ' running', async () => {
      const id = await cluster.compose(['ps', '-q', '--status', 'running', node]);
      assert.ok(id.trim());
    });
    await cluster.refreshUrl(node);
  }
}

export async function rollingRelease(cluster) {
  return duringTransition(cluster, 'durable-rolling-release', roll);
}

async function roll(cluster, { open, read, view }) {
  const { owner, listing } = await open(cluster.nodes[0]);
  const order = [owner.nodeId, ...cluster.nodes.filter(id => id !== owner.nodeId)];
  for (const node of order) {
    const ingress = cluster.nodes.find(id => id !== node);
    let rolling = true;
    let answered = 0;
    const restart = (async () => {
      await stop(cluster, node);
      await start(cluster, node);
      await waitForDurableMembership(cluster);
    })().finally(() => { rolling = false; });
    const traffic = (async () => {
      do {
        await read(ingress);
        ++answered;
        await delay(50);
      } while (rolling);
    })();
    // Finish both jobs before teardown.
    for (const result of await Promise.allSettled([restart, traffic])) {
      if (result.status === 'rejected') throw result.reason;
    }
    assert.ok(answered > 0);
    console.log('rolling', node, 'answered', answered);
  }
  assert.equal((await view()).owners.length, 1);
  const { chain } = await listing();
  const { old, next } = transition(chain, owner, 'released');
  assert.ok(old.partners.length);
  assert.notEqual(next.nodeId, old.nodeId);
  assert.ok(!chain.some(record => record.kind === 'taken'));
}

export async function changePartners(cluster) {
  return duringTransition(cluster, 'durable-change-partners', changePartnersWithTraffic);
}

async function changePartnersWithTraffic(cluster, { open, call, view }) {
  const { owner, instance, listing } = await open(cluster.nodes[0]);
  const before = await listing();
  assert.equal(before.cuts.length, 1);
  const first = before.chain.at(-1);
  assert.equal(first.partners.length, 1);
  assert.equal(first.confirmations, 1);
  const [partner] = first.partners;

  // Keep the actor busy across both transitions. A new instance with
  // the right SQLite contents still violates O2.
  let value = 'original';
  let writes = 0;
  const check = async write => {
    if (write) value = 'value-' + ++writes;
    const result = json(await call(owner.nodeId, write ? value : undefined), 200, 'partner change');
    assert.equal(result.value, value);
    assert.equal(result.instance, instance, 'object evicted during continuation');
  };
  const change = partnerChange(owner, listing, view, before, partner);
  const solo = await change(first, () => stop(cluster, partner), false, check);
  await change(solo, () => start(cluster, partner), true, check);
  console.log('partner changes preserved the object through', writes, 'writes');
}

function partnerChange(owner, listing, view, before, partner) {
  return async (from, action, joining, check) => {
    let changing = true;
    const transitionDone = (async () => {
      await action();
      await eventually('same owner changes partners', async () => {
        const [current] = (await view()).owners;
        assert.equal(current.nodeId, owner.nodeId);
        assert.ok(!current.released && Number(current.epoch) > from.term);
      }, { timeout: 90000 });
    })().finally(() => { changing = false; });
    const traffic = (async () => {
      do {
        await check(true);
        await delay(50);
        await check(false);
      } while (changing);
    })();
    for (const result of await Promise.allSettled([traffic, transitionDone])) {
      if (result.status === 'rejected') throw result.reason;
    }
    await check(false);
    const { chain, cuts } = await listing();
    const { old, next } = transition(chain, { ...owner, epoch: from.term }, 'continued');
    assert.equal(next.nodeId, old.nodeId);
    assert.equal(next.nodeEpoch, old.nodeEpoch);
    assert.equal(next.partners.includes(partner), joining);
    assert.deepEqual(cuts, before.cuts, 'second cut on warm continuation');
    return next;
  };
}

export async function continuation(cluster) {
  return duringTransition(cluster, 'durable-continuation', liveTree, `
    import { DurableObject } from 'cloudflare:workers';
    export class Child extends DurableObject {
      instance = crypto.randomUUID();
      async fetch(request) {
        if (request.method === 'POST') await this.ctx.storage.put('value', await request.json());
        return Response.json({ facet: this.instance, value: await this.ctx.storage.get('value') });
      }
    }
    export class Ledger extends DurableObject {
      instance = crypto.randomUUID();
      async fetch(request) {
        if (request.headers.has('Upgrade')) {
          const [client, socket] = Object.values(new WebSocketPair());
          if (new URL(request.url).searchParams.has('active')) {
            socket.accept();
            socket.addEventListener('message', async e => {
              if (e.data === 'commit') {
                await this.ctx.storage.put('socket', this.instance);
                socket.send('stored:' + await this.ctx.storage.get('socket'));
              } else {
                socket.send(this.instance + ':' + e.data);
              }
            });
          } else {
            this.ctx.acceptWebSocket(socket);
            socket.serializeAttachment('retained');
            this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('tick', 'tock'));
          }
          return new Response(null, { status: 101, webSocket: client });
        }
        const child = this.ctx.facets.get('child', () => ({ class: this.ctx.exports.Child }));
        const result = await (await child.fetch(request)).json();
        return Response.json({ instance: this.instance, ...result });
      }
      webSocketMessage(socket, data) {
        socket.send(this.instance + ':' + socket.deserializeAttachment() + ':' + data);
      }
    }
    export default { fetch(request, env) { return env.LEDGER.getByName('one').fetch(request); } };
  `);
}

async function liveTree(cluster, { open, call, view, path }) {
  const { WebSocket } = createRequire(new URL('../../cli/package.json', import.meta.url))('ws');
  const { owner, listing } = await open(cluster.nodes[0]);
  const before = await listing();
  const first = before.chain.at(-1);
  assert.equal(first.partners.length, 1);
  const [partner] = first.partners;
  const change = partnerChange(owner, listing, view, before, partner);
  const sockets = [];
  const connect = async kind => {
    const url = new URL(path + '/?' + kind, cluster.urls[owner.nodeId]);
    url.protocol = 'ws:';
    const ws = new WebSocket(url, { handshakeTimeout: 10000, perMessageDeflate: false });
    sockets.push(ws);
    ws.on('error', () => {});
    const closed = new AbortController();
    ws.once('close', (code, reason) => closed.abort(new Error(kind + ' closed ' + code + ': ' + reason)));
    const next = async event => {
      const signal = AbortSignal.any([closed.signal, cluster.signal, AbortSignal.timeout(10000)]);
      try {
        return await once(ws, event, { signal });
      } catch (error) {
        throw signal.reason ?? error;
      }
    };
    await next('open');
    return async text => {
      assert.equal(ws.readyState, WebSocket.OPEN);
      const reply = next('message');
      ws.send(text);
      return (await reply)[0].toString();
    };
  };
  try {
    // Parking retires the entire tree. Keep the same connection through
    // a sleeping continuation, its first wake and two live continuations.
    const managed = await connect('managed');
    const parked = async () => assert.equal((await cluster.state(owner.nodeId)).webSockets.parked, 1);
    await eventually('tree parked', parked, { timeout: 30000 });
    const solo = await change(first, () => stop(cluster, partner), false, async () => {
      assert.equal(await managed('tick'), 'tock');
    });
    await parked();
    const wake = await managed('wake');
    const { instance, facet, value } = json(await call(owner.nodeId), 200, 'adopt socket');
    assert.equal(wake, instance + ':retained:wake');
    assert.equal(value, 'original');
    assert.ok(instance && facet);
    const active = await connect('active');
    let writes = 0;
    let expected = value;
    const check = async write => {
      if (write) expected = 'value-' + ++writes;
      const result = json(await call(owner.nodeId, write ? expected : undefined), 200, 'live facet');
      assert.deepEqual(result, { instance, facet, value: expected });
      assert.equal(await active(expected), instance + ':' + expected);
      assert.equal(await managed('tick'), 'tock');
    };
    await check(false);
    const pair = await change(solo, () => start(cluster, partner), true, check);
    // Exercise the first confirmed facet write with the returning
    // partner while it is still up, then keep writing through its stop.
    await check(true);
    await check(false);
    assert.equal(await managed('joined'), instance + ':retained:joined');
    const alone = await change(pair, () => stop(cluster, partner), false, check);
    await check(true);
    assert.equal(await managed('left'), instance + ':retained:left');
    // Neither HTTP nor a managed wake can reinstall the tree here.
    await change(alone, () => start(cluster, partner), true, async () => {
      assert.equal(await active('only'), instance + ':only');
    });
    assert.equal(await active('commit'), 'stored:' + instance);
    await check(false);
    assert.equal(await managed('again'), instance + ':retained:again');
    console.log('partner changes preserved both sockets and the live tree through', writes, 'writes');
  } finally {
    for (const socket of sockets) socket.terminate();
  }
}

export async function soleReturn(cluster) {
  const { open, read, call } = await fixture(cluster);
  const [node, ...others] = cluster.nodes;
  await stop(cluster, ...others);
  await eventually('only the sole holder remains', async () => {
    const { membership } = await cluster.state(node);
    assert.deepEqual(membership.members.map(member => member.nodeId), [node]);
  }, { timeout: 60000 });
  const { owner, listing } = await open(node);
  const before = await listing();
  assert.deepEqual(before.chain.at(-1).partners, []);
  await cluster.compose(['kill', '-s', 'SIGKILL', node]);
  await start(cluster, ...others);
  for (const peer of others) {
    await eventually('sole holder absent at ' + peer, async () => {
      const { membership } = await cluster.state(peer);
      assert.ok(!membership.members.some(member => member.nodeId === node));
    }, { timeout: 60000 });
    const reply = json(await call(peer, 'refused'), 503, 'sole holder absent');
    assert.equal(reply.code, 'DO_SHARD_WAITING');
  }
  assert.deepEqual(await listing(), before);
  await start(cluster, node);
  await waitForDurableMembership(cluster);
  await eventually('sole holder serves its original value', () => read(others[0]));
  const { chain } = await listing();
  const { old, end, next } = transition(chain, owner, 'continued');
  assert.equal(next.nodeId, node);
  assert.ok(BigInt(end.nodeEpoch) > BigInt(old.nodeEpoch));
}

export async function retainedFacets(cluster, action) {
  const [node] = cluster.nodes;
  const { call, view } = await fixture(cluster, request, `
    import { DurableObject } from 'cloudflare:workers';
    export class Page extends DurableObject {
      async fetch(request) {
        if (request.method === 'POST') await this.ctx.storage.put('value', 'page-' + await request.json());
        return Response.json((await this.ctx.storage.get('value')) ?? null);
      }
    }
    export class Ledger extends DurableObject {
      async fetch(request) {
        const value = request.method === 'POST' && await request.clone().json();
        if (value === 'delete') {
          this.ctx.facets.delete('page');
          return Response.json('deleted');
        }
        const page = this.ctx.facets.get('page', () => ({ class: this.ctx.exports.Page }));
        if (value) await this.ctx.storage.put('value', 'root-' + value);
        const response = await page.fetch(request);
        if (!response.ok) return response;
        return Response.json([await this.ctx.storage.get('value'), await response.json()]);
      }
    }
    export default { fetch(request, env) { return env.LEDGER.getByName('one').fetch(request); } };
  `);
  assert.deepEqual(json(await call(node, 'first'), 200, 'open facet'), ['root-first', 'page-first']);
  const { namespaceId, owners: [owner] } = await view();
  const listing = () => ownership(cluster, namespaceId, owner.shard);
  const expected = ['root-last', 'page-last'];
  assert.deepEqual(json(await call(node, 'last'), 200, 'confirm facet write'), expected);
  if (action === 'delete') assert.equal(json(await call(node, 'delete'), 200, 'delete page'), 'deleted');
  await cluster.compose(['kill', '-s', 'SIGKILL', node]);

  // Check the bucket while the writer is dead, without racing its upload timer.
  const files = async () => (await fixtureStore(cluster, 'list', 'do/' + namespaceId + '/objects/')).keys;
  const before = await files();
  const marked = key => key.endsWith('/facets/00000001.deleted');
  if (action === 'delete') assert.ok(before.some(marked), before);
  else assert.ok(before.some(key => key.includes('/00000001/cut-')), before);
  const facetLog = key => key.includes('/00000001/log0-') && key.endsWith('-00000001.ltx');
  if (action !== 'delete') assert.ok(!before.some(facetLog), before);
  const { chain } = await listing();
  assert.equal(chain.length, 1);
  assert.deepEqual(chain[0].partners, []);

  await start(cluster, node);
  await waitForDurableMembership(cluster);
  const depart = action === 'depart';
  if (depart) {
    // No request may reopen the shard before planned departure settles it.
    await stop(cluster, node);
    assert.equal((await listing()).chain.at(-1).kind, 'released');
    assert.ok((await files()).some(facetLog));
    await start(cluster, node);
    await waitForDurableMembership(cluster);
  }
  // Membership can precede ordinary Worker readiness. Keep the first
  // application read after the final restart a single, strict check.
  await eventually(node + ' accepts requests', async () =>
    assert.equal((await request(cluster.urls[node], '/__coworkerd/ready')).status, 200));
  const result = json(await call(node), 200, 'read ledger and page after restart');
  if (action === 'delete') {
    // Reusing the name must open a fresh number with no old value.
    assert.deepEqual(result, ['root-last', null]);
    const after = await files();
    assert.ok(after.some(marked), after);
    assert.ok(after.some(key => key.endsWith('/facets/00000002')), after);
  } else {
    assert.deepEqual(result, expected);
  }
  transition((await listing()).chain, owner, depart ? 'released' : 'continued');
  if (action === 'return') assert.ok((await files()).some(facetLog));
}

export async function oldDirectory(cluster) {
  const { open } = await fixture(cluster);
  const { listing } = await open(cluster.nodes[0]);
  // The only format-1 binding used at startup is the old cluster's 32-byte
  // identifier. Give a disposable process its own directory and config.
  const old = randomBytes(16).toString('hex');
  const output = await cluster.compose(['run', '--rm', '--no-deps', '-T', '--entrypoint', '/bin/sh',
    cluster.nodes[0], '-ec', `
      mkdir /tmp/old
      printf %s ${old} >/tmp/old/cluster-id
      sed 's|"/var/lib/coworkerd"|"/tmp/old"|g' "$COWORKERD_CONFIG" >/tmp/old.json
      if COWORKERD_CONFIG=/tmp/old.json COWORKERD_STACK_DIR=/tmp/old coworkerd-entrypoint node 2>&1; then exit 1; fi
      test "$(cat /tmp/old/cluster-id)" = ${old}
    `]);
  assert.match(output, /node data directory belongs to another cluster/);
  assert.doesNotMatch(output, /\[server\] ready/);
  await listing();
}
