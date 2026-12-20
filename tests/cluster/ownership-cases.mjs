import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { eventually, json, request, waitForDurableMembership } from './cluster.mjs';
import { ownership, transition } from './ownership-chain.mjs';

// Only an explicit pre-start refusal is safe to replay, especially on POST.
async function duringTransition(cluster, name, run) {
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
    await run(cluster, await fixture(cluster, send));
  } finally {
    console.log(name, 'retries', retries);
  }
}

async function fixture(cluster, send) {
  const tenant = await cluster.tenant('ownership');
  const change = await cluster.deploy(tenant, 'worker', `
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
  return { read, call, open, view };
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
  const change = async (from, action, joining) => {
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
    for (const result of await Promise.allSettled([transitionDone, traffic])) {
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
  const solo = await change(first, () => stop(cluster, partner), false);
  await change(solo, () => start(cluster, partner), true);
  console.log('partner changes preserved the object through', writes, 'writes');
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
