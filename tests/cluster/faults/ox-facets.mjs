import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { eventually } from '../cluster.mjs';

export const coldFacetWorker = `
  import { DurableObject } from 'cloudflare:workers';

  export class Page extends DurableObject {
    async fetch(request) {
      const seed = request.headers.get('x-seed');
      if (seed) await this.ctx.storage.put('value', seed);
      const before = await this.ctx.storage.get('value');
      // Exercise registration on the first commit to a reused name.
      if (before === undefined) await this.ctx.storage.put('value', 'fresh');
      return Response.json(before ?? null);
    }
  }

  export class Note extends DurableObject {
    opened = crypto.randomUUID();

    webSocketMessage(socket, data) { socket.send(data); }

    async fetch(request) {
      const action = new URL(request.url).pathname.split('/').at(-1);
      const reply = values => Response.json({ opened: this.opened, values });
      if (request.headers.has('upgrade')) {
        const [client, socket] = Object.values(new WebSocketPair());
        if (action === 'park') this.ctx.acceptWebSocket(socket);
        else {
          socket.accept();
          socket.addEventListener('message', event => socket.send(event.data));
        }
        return new Response(null, { status: 101, webSocket: client });
      }
      if (action === 'commit') {
        await this.ctx.storage.put('value', 'committed');
        return reply('committed');
      }
      if (action === 'root') return reply(await this.ctx.storage.get('value') ?? null);
      if (action === 'catch') {
        const child = this.ctx.facets.get('left', () => ({ class: this.ctx.exports.Page }));
        try {
          await child.fetch(request.url);
        } catch (error) {
          return reply([error.message, await this.ctx.storage.get('value')]);
        }
        throw new Error('cold facet selected before release');
      }
      if (action === 'delete') {
        this.ctx.facets.delete('left');
        return reply('deleted');
      }
      if (action === 'clear') {
        await this.ctx.storage.deleteAll();
        return reply('cleared');
      }
      const seed = action === 'seed';
      if (seed) await this.ctx.storage.put('value', 'root');
      const values = [(await this.ctx.storage.get('value')) ?? null];
      for (const name of ['left', 'right']) {
        const child = this.ctx.facets.get(name, () => ({ class: this.ctx.exports.Page }));
        const response = await child.fetch(request.url, { headers: seed ? { 'x-seed': name } : {} });
        if (!response.ok) throw new Error('facet response ' + response.status);
        values.push(await response.json());
      }
      return reply(values);
    }
  }

  export default {
    fetch(request, env) {
      const name = new URL(request.url).pathname.split('/').at(-2);
      return env.NOTES.getByName(name).fetch(request);
    },
  };
`;

// Run on an isolated single storage node. The driver owns the restart
// and the bucket reader so the Worker has no access to either.
export async function checkColdFacets({ url, namespaceId, admin, restart, getObject }) {
  assert.match(namespaceId, /^[0-9a-f]{64}$/);
  const opened = new Map();
  async function call(name, action, expected) {
    const response = await fetch(`${url()}/${name}/${action}`, {
      method: 'POST', redirect: 'error', signal: AbortSignal.timeout(30_000),
    });
    const text = await response.text();
    assert.equal(response.status, 200, `${name}/${action}: ${text.slice(0, 240)}`);
    const result = JSON.parse(text);
    assert.deepEqual(result.values, expected, `${name}/${action}`);
    assert.ok(result.opened);
    const instances = opened.get(name) ?? new Set();
    assert.ok(!instances.has(result.opened), 'the previous instance is still serving ' + name);
    instances.add(result.opened);
    opened.set(name, instances);
  }

  async function facet(name, number, child, deleted) {
    const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update(name).digest('hex');
    const key = `do/${namespaceId}/objects/${id}/facets/${number.toString(16).padStart(8, '0')}`;
    const registered = await getObject(key);
    assert.equal(registered.status, 200, key);
    const entry = await registered.json();
    assert.equal(entry.name, child);
    assert.equal(entry.parent, 0);
    assert.ok(Number.isSafeInteger(entry.format));
    const mark = await getObject(key + '.deleted');
    assert.equal(mark.status, deleted ? 200 : 404, key + '.deleted');
    if (deleted) assert.deepEqual(await mark.json(), { format: entry.format });
    else assert.match(await mark.text(), /<Code>NoSuchKey<\/Code>/);
  }

  async function ready() {
    const { membership, processes } = await admin('state');
    const slot = processes.entries.find(p => p.processClass === 'durable' && p.state === 'ready');
    assert.ok(slot && BigInt(membership.epoch) > 0n);
    return { ...slot, epoch: BigInt(membership.epoch) };
  }
  const initial = await eventually('the initial storage node is serving', ready);
  for (const name of ['drop', 'wipe']) {
    await call(name, 'seed', ['root', 'left', 'right']);
    await facet(name, 1, 'left', false);
    await facet(name, 2, 'right', false);
  }

  const { requests: [rotation] } = await admin('rotate?process=' + initial.processId, 'POST');
  await eventually('a new durable process serves both cold roots', async () => {
    const { requests: [result] } = await admin('rotation?requests=' + rotation.requestId);
    assert.equal(result.status, 'completed');
    const next = await ready();
    assert.ok(next.generation > initial.generation && next.pid !== initial.pid);
    assert.equal(next.epoch, initial.epoch);
  }, { timeout: 60_000 });

  // Check the marks before a later open can finish an incomplete deletion.
  await call('drop', 'delete', 'deleted');
  await facet('drop', 1, 'left', true);
  await facet('drop', 2, 'right', false);
  await call('wipe', 'clear', 'cleared');
  await facet('wipe', 1, 'left', true);
  await facet('wipe', 2, 'right', true);

  await restart();
  await eventually('the restarted storage node has a new membership epoch', async () => {
    assert.ok((await ready()).epoch > initial.epoch);
  }, { timeout: 60_000 });
  await call('drop', 'reopen', ['root', null, 'right']);
  await call('wipe', 'reopen', [null, null, null]);
  await facet('drop', 3, 'left', false);
  await facet('wipe', 3, 'left', false);
  await facet('wipe', 4, 'right', false);
}
