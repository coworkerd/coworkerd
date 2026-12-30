// For what is loaded or open, routing, reading, writing and forwarding never
// wait for the store (docs/durable-data-format.md, docs/cluster-state.md). The
// store stands still for eight seconds, longer than the time limit of a write,
// and every call in that time must be answered before the store does: to a plain
// Worker, to an object and a D1 database of each owner, with the Worker on the
// owner's node and elsewhere, by hostname and by path, on an open WebSocket and
// as SQL over HTTP. A call that asks the store before it answers hangs. Requests
// that run beside the calls do not disturb the case.
//
// Eight seconds must be safe from every starting point: with the default times a
// heartbeat is at most 5 s old then, and the lease of a node lasts 15 s.
import assert from 'node:assert/strict';
import { on, once } from 'node:events';
import { request } from 'node:http';
import { createRequire } from 'node:module';
import { text } from 'node:stream/consumers';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { createDatabaseHomes } from '../cases.mjs';
import { eventually, waitForDurableMembership } from '../cluster.mjs';
import { place } from './takeover-live.mjs';

const { WebSocket } = createRequire(new URL('../../../cli/package.json', import.meta.url))('ws');

const freezeMs = 8000;
// A call that waits for the store ends after the release, or when a node gives up its request after
// five seconds. A slow disk can hold up a call for two or three seconds. That is printed and no more.
const waitedMs = 4500;
const usualMs = 1000;
const waves = [0, 2000, 4000];  // a wait of the last one is still longer than that of a slow disk
const answerAfterMs = 250;   // while requests are counted: longer than a call that asks nothing
const hostname = 'app.no-store-wait.test';  // claimed by the tenant
const unclaimed = 'any.no-store-wait.test'; // nobody's: the path names the tenant

const source = `
  import { DurableObject } from 'cloudflare:workers';
  class Ledger extends DurableObject {
    async write(value) {
      const { storage } = this.ctx;
      await storage.put(value, 1 + (await storage.get(value) ?? 0));
    }
    async fetch(request) {
      if (request.headers.has('upgrade')) {
        const [client, socket] = Object.values(new WebSocketPair());
        socket.accept();
        socket.addEventListener('message', async ({ data }) => {
          await this.write(data);
          socket.send(data);
        });
        return new Response(null, { status: 101, webSocket: client });
      }
      const value = await request.text();
      if (value) {
        await this.write(value);
        return Response.json({ written: value });
      }
      const rows = await this.ctx.storage.list();
      return Response.json({ rows: rows.size, ...(new URL(request.url).searchParams.has('all') && { all: [...rows] }) });
    }
  }
  export class Ledger1 extends Ledger {}
  export class Ledger2 extends Ledger {}
  export class Ledger3 extends Ledger {}
  export default { async fetch(request, env) {
    const query = new URL(request.url).searchParams;
    const object = query.get('object');
    if (object) return env[object].getByName(query.get('name')).fetch(request);
    try {
      const db = env[query.get('database')];
      const value = await request.text();
      if (value) {
        await db.prepare('INSERT INTO ledger VALUES (?)').bind(value).run();
        return Response.json({ written: value });
      }
      if (query.has('all')) {
        const { results } = await db.prepare('SELECT value, count(*) AS times FROM ledger GROUP BY value').all();
        return Response.json({ all: results.map(row => [row.value, row.times]) });
      }
      return Response.json({ rows: await db.prepare('SELECT count(*) AS rows FROM ledger').first('rows') });
    } catch (error) {
      return Response.json({ database: error.message }, { status: 503 });
    }
  } };`;

// What one node asked of the store, without the names of this run.
function pattern(event, names) {
  let key = event.key;
  for (const [name, value] of names) key = key.replaceAll(value, name);
  key = key.replace(/[0-9a-f]{64}/g, '<hash>').replace(/\b[0-9a-f]{16}\b/g, '<id>').replace(/\b\d{10}\b/g, '<n>')
    .replace(/terms\/[0-9a-f]{8}/, 'terms/<term>').replace(/node-\d/g, '<node>');
  return event.method + ' ' + key;
}

function tally(list) {
  const counts = new Map();
  for (const entry of list) counts.set(entry, 1 + (counts.get(entry) ?? 0));
  return [...counts].sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1));
}

async function run(cluster, barriers) {
  const problems = [];
  const { signal } = barriers;
  const tenant = await cluster.tenant('no-store-wait', { durableObjectNamespaces: 64 });
  const relay = 'http://' + await cluster.compose(['port', 'frozen-store', '8765']);
  const tell = async path => (await fetch(relay + path, { signal })).json();

  // One object and one database for each owner, every one in a namespace of its own: the other
  // nodes hold no shard of it.
  const { databases } = await createDatabaseHomes(cluster, tenant, new Map(cluster.nodes.map(node => [node, 1])));
  await cluster.api(tenant.path, { method: 'PATCH', body: { hostnames: [hostname] } });
  const homes = [...databases.values()].flat();
  const classes = cluster.nodes.map((_, i) => `Ledger${i + 1}`);
  await cluster.deploy(tenant, 'app', source, { wrangler: {
    durable_objects: { bindings: classes.map(name => ({ name, class_name: name })) },
    migrations: [{ tag: 'v1', new_sqlite_classes: classes }],
    d1_databases: homes.map((db, i) => ({ binding: 'DB' + (i + 1), database_name: db.name })),
  } });
  const routed = await cluster.api(`${tenant.path}/workers/app/routes`, { method: 'PUT', token: tenant.token,
    body: { routes: [{ host: hostname, pathPrefix: '/app' }, { host: '*', pathPrefix: `/${tenant.name}/app` }] } });
  await cluster.waitForChange(tenant.path, routed.change);
  await cluster.deploy(tenant, 'plain', 'export default { fetch() { return Response.json({ plain: true }); } };');
  const second = await cluster.api(`${tenant.path}/workers/plain/routes`, { method: 'PUT', token: tenant.token,
    body: { routes: [{ host: hostname, pathPrefix: '/plain' }, { host: '*', pathPrefix: `/${tenant.name}/plain` }] } });
  await cluster.waitForChange(tenant.path, second.change);
  const plain = { kind: 'plain Worker' };
  const targets = [];
  for (const [i, owner] of cluster.nodes.entries()) {
    const root = await cluster.api(`${tenant.path}/workers/app/namespaces/${classes[i]}`, { token: tenant.token });
    // The first name on this owner, and the next one in the same shard.
    let name, shard, other;
    for (let n = 0; !other; ++n) {
      const at = place(root, `ledger-${n}`, cluster.nodes);
      if (!name && at.order[0] === owner) [name, shard] = [`ledger-${n}`, at.shard];
      else if (name && at.shard === shard) other = `ledger-${n}`;
    }
    targets.push({ kind: 'object', owner, namespaceId: root.namespaceId, query: `object=${classes[i]}&name=${name}`,
      other: `object=${classes[i]}&name=${other}` });
    targets.push({ kind: 'database', owner, namespaceId: homes[i].namespaceId, query: `database=DB${i + 1}`, home: homes[i] });
    assert.equal(homes[i].owner, owner);
  }
  await waitForDurableMembership(cluster);
  for (const { home } of targets) if (home) {
    await cluster.api(`${home.path}/query`, { method: 'POST', token: tenant.token,
      body: { sql: 'CREATE TABLE IF NOT EXISTS ledger (value TEXT)' } });
  }

  let written = 0;
  const confirmed = [];
  const sockets = new Map();
  const within = ms => AbortSignal.any([signal, AbortSignal.timeout(ms)]);
  async function http(url, { host, method, body, token }) {
    const response = await new Promise((resolve, reject) => {
      request(url, { method, agent: false, signal: within(30000), headers: { ...(host && { host }),
        ...(token && { authorization: 'Bearer ' + token, 'content-type': 'application/json' }) },
      }, resolve).on('error', reject).end(body);
    });
    return { status: response.statusCode, text: await text(response) };
  }
  async function connect(target, node) {
    const old = sockets.get(target.query + node);
    if (old?.readyState === WebSocket.OPEN) return;
    const socket = new WebSocket(`${cluster.urls[node].replace('http', 'ws')}/${tenant.name}/app?${target.query}`,
      { handshakeTimeout: 10000 });
    socket.on('error', () => {});
    socket.setMaxListeners(0);
    await once(socket, 'open', { signal: within(15000) });
    sockets.set(target.query + node, socket);
  }
  // Each kind of call, never repeated here. The answer to a write names what it wrote.
  const routes = {
    host: ({ target, node, method, value, all }) => http(new URL(target === plain ? '/plain' : '/app?' + target.query + all,
      cluster.urls[node]), { host: hostname, method, body: value }),
    path: ({ target, node, method, value, all }) => http(new URL(`/${tenant.name}/` +
      (target === plain ? 'plain' : 'app?' + target.query + all), cluster.urls[node]), { host: unclaimed, method, body: value }),
    async socket({ target, node, value }) {
      const socket = sockets.get(target.query + node);
      const failed = new AbortController();
      const signal = AbortSignal.any([failed.signal, within(30000)]);
      socket.once('close', code => failed.abort(new Error('socket closed ' + code)));
      const answered = (async () => {
        for await (const [data] of on(socket, 'message', { signal })) if (data.toString() === value) return;
      })();
      socket.send(value);
      await answered.catch(() => signal.throwIfAborted());
      return { status: 200, text: JSON.stringify({ written: value }) };
    },
    async sql({ target, value }) {
      const statement = value ? { sql: 'INSERT INTO ledger VALUES (?)', params: [value] } : { sql: 'SELECT count(*) AS rows FROM ledger' };
      const answer = await http(new URL(target.home.path + '/query', cluster.urls.apiserver),
        { method: 'POST', token: tenant.token, body: JSON.stringify(statement) });
      return value && answer.status === 200 ? { status: 200, text: JSON.stringify({ written: value }) } : answer;
    },
  };
  async function call(target, node, { route = 'host', write = target !== plain, all = false } = {}) {
    const value = write ? `value-${++written}` : undefined;
    const result = { target, node, route, write, value, start: Date.now() };
    result.group = `${write ? 'write' : 'read'}, ${target.kind}, ` + (route === 'sql' ? 'SQL over HTTP' :
      `${target === plain ? '' : node === target.owner ? 'at the owner, ' : 'elsewhere, '}by ${route}`);
    try {
      Object.assign(result, await routes[route]({ target, node, value, method: write ? 'POST' : 'GET', all: all ? '&all' : '' }));
    } catch (error) {
      Object.assign(result, { status: 0, text: error.message });
    }
    result.end = Date.now();
    result.ms = result.end - result.start;
    if (write && result.status === 200) {
      assert.deepEqual(JSON.parse(result.text), { written: value });
      confirmed.push(result);
    }
    return result;
  }
  const describe = c => c.group + (c.target.owner ? ', of ' + c.target.owner : '') + ' through ' + c.node;
  // Every kind of call, each target through every node.
  function everywhere(list, route) {
    const calls = [];
    for (const node of cluster.nodes) {
      calls.push(call(plain, node, { route }));
      for (const target of list) {
        calls.push(call(target, node, { route }), call(target, node, { route, write: false }));
        if (target.kind === 'object') calls.push(call(target, node, { route: 'socket' }));
      }
    }
    // The control plane chooses the node.
    for (const target of list) if (target.kind === 'database') {
      calls.push(call(target, 'any node', { route: 'sql' }), call(target, 'any node', { route: 'sql', write: false }));
    }
    return calls;
  }
  const held = async node => {
    const { durableShards } = await cluster.state(node);
    return Object.keys(durableShards.held.namespaces);
  };

  // What a node does not know it looks up once and keeps. So every node reaches everything first.
  async function open(list = targets) {
    for (const route of ['host', 'path']) {
      await eventually(`every node reaches every database by ${route}`, async () => {
        for (const target of list) if (target.kind === 'object') {
          for (const node of cluster.nodes) await connect(target, node);
        }
        for (const result of await Promise.all(everywhere(list, route))) {
          assert.equal(result.status, 200, `${describe(result)}: ${result.text}`);
        }
      }, { timeout: 60000 });
    }
  }
  await open();
  for (const target of targets) {
    const holders = [];
    for (const node of cluster.nodes) if ((await held(node)).includes(target.namespaceId)) holders.push(node);
    assert.deepEqual(holders, [target.owner], 'the owner of ' + target.query);
  }

  const names = target => [
    ...targets.map(t => [t === target ? `<its ${t.kind}>` : `<other ${t.kind}>`, t.namespaceId]),
    ['<hostname>', hostname], ['<unclaimed hostname>', unclaimed], ['<tenant>', tenant.name]];
  const role = (event, call) => [event.node === call.node && 'entry', event.node === call.target.owner && 'owner',
    event.node === 'apiserver' && 'control plane'].filter(Boolean).join(' and ') || 'other node';
  // The shard and the namespace of the database, the tenant and the hostname. Not the usage of the
  // tenant, which every node adds up for itself.
  const concerns = (event, target) => event.node !== 'apiserver' && !event.key.startsWith('nodes/') &&
    [target.namespaceId, tenant.name, hostname, unclaimed].some(name => name && event.key.includes(name));

  function list(title, calls, requests) {
    const groups = Map.groupBy(calls, c => c.group);
    console.log(title);
    for (const [group, members] of [...groups].sort()) {
      const worst = members.reduce((a, b) => requests(b).length > requests(a).length ? b : a);
      const times = members.map(c => c.ms).sort((a, b) => a - b);
      console.log(`  ${group}: ${requests(worst).length} requests, ${times[0]} to ${times.at(-1)} ms`);
      for (const [entry, count] of tally(requests(worst).map(event => `${role(event, worst)}: ${pattern(event, names(worst.target))}`))) {
        console.log(`    ${count} x ${entry}`);
      }
    }
  }

  // With every answer of the store late, a request that began and ended during a call that asks
  // nothing would have been faster than the store. So what lies inside a call is what it waited for.
  async function count() {
    const calls = [];
    await tell('/delay?ms=' + answerAfterMs);
    const since = Date.now();
    // One entry node is the owner of a third of them and not of the others.
    const [node] = cluster.nodes;
    const alone = async (list, options) => calls.push(...await Promise.all(list.map(t => call(t, node, options))));
    for (const route of ['host', 'path']) {
      await alone([plain], { route });
      for (const write of [true, false]) await alone(targets, { route, write });
    }
    await alone(targets.filter(t => t.kind === 'object'), { route: 'socket' });
    for (const write of [true, false]) await alone(targets.filter(t => t.home), { route: 'sql', write });
    await tell('/delay?ms=0');
    // An object that nobody has used, in a shard whose owner this node knows. The owner opens it, but nobody looks for
    // the owner.
    for (const target of targets) if (target.other && target.owner !== node) {
      const { status, text, start } = await call({ ...target, query: target.other }, node);
      if (status !== 200) problems.push(`another object of ${target.owner}: HTTP ${status} ${text}`);
      const looks = (await tell('/events?since=' + start)).events.filter(e => e.node === node && e.method === 'LIST' &&
        e.key.startsWith(`do/${target.namespaceId}/shards/`));
      if (looks.length) problems.push(`another object of ${target.owner}: ${node} looked for the owner ${looks.length} times`);
    }
    const { events } = await tell('/events?since=' + since);
    const inside = c => events.filter(e => e.start >= c.start && e.end <= c.end && concerns(e, c.target));
    list('Requests that name the database, the tenant or the hostname, within a call:', calls, inside);
    for (const c of calls) {
      if (c.status !== 200) problems.push(`counting: ${describe(c)}: HTTP ${c.status} ${c.text}`);
      if (inside(c).length) problems.push(`counting: ${describe(c)}: waited for ${inside(c).length} requests`);
    }
  }

  const ages = async () => Object.fromEntries(await Promise.all(cluster.nodes.map(async node =>
    [node, (await cluster.state(node)).durableLog.partnerGrants.ageMs])));
  // After a standstill: a heartbeat and one whole round of every kind on every node.
  let released = 0;
  async function settled() {
    await eventually('every node has heard from the store again', async () => {
      const since = Date.now() - released;
      for (const [node, rounds] of Object.entries(await ages())) {
        for (const [kind, age] of Object.entries(rounds)) assert.ok(age >= 0 && age < since, `${kind} on ${node}: ${age} ms`);
        const { events } = await tell('/events?since=' + released);
        assert.ok(events.some(e => e.node === node && e.status === 200 && e.method === 'PUT' &&
          /^members\/node-\d\/\d{10}$/.test(e.key)), 'heartbeat of ' + node);
      }
    }, { timeout: 60000 });
  }

  // Freeze when `begin` says so, with calls right away and twice more.
  async function standstill(label, begin, { list: affected = targets, quiet = false } = {}) {
    if (!quiet) await open(affected);
    let frozenAt;
    const calls = [];
    // The databases stay open until the store stops.
    const awake = (async () => {
      while (!frozenAt && !quiet) {
        calls.push(...affected.map(target => call(target, target.owner)));
        await delay(1500);
      }
    })();
    frozenAt = (await begin()).at;
    for (const [i, startMs] of waves.entries()) {
      await delay(Math.max(0, frozenAt + startMs - Date.now()));
      const route = i % 2 ? 'path' : 'host';
      calls.push(...everywhere(affected, route));
    }
    await delay(Math.max(0, frozenAt + freezeMs - 100 - Date.now()));
    const oldest = await ages();
    await delay(Math.max(0, frozenAt + freezeMs - Date.now()));
    released = (await tell('/release')).at;
    await awake;
    const results = (await Promise.all(calls)).filter(c => c.end >= frozenAt);
    const late = results.filter(c => c.status !== 200 || c.ms > waitedMs || c.end >= released);
    const slow = results.filter(c => c.ms > usualMs && !late.includes(c));
    console.log(`Standstill ${label}: ${results.length} calls, ${late.length} waited for the store or failed, ` +
      `${slow.length} took more than ${usualMs} ms, the longest ${Math.max(...results.map(c => c.ms))} ms; ` +
      `the oldest information: ${JSON.stringify(oldest)}`);
    if (late.length || slow.length) {
      const { events } = await tell('/events?since=' + (frozenAt - 5000));
      const held = events.filter(e => e.start < released && !(e.end < released));
      // The first request about its database, tenant or hostname that a call found without an answer.
      const reason = call => {
        const first = held.filter(e => e.end === undefined || e.end >= call.start)
          .filter(e => concerns(e, call.target) && e.start >= call.start - 50 && e.start <= call.end);
        const found = first.find(e => e.node === call.node) ?? first.find(e => e.node === call.target.owner) ?? first[0];
        return found ? `${role(found, call)}: ${pattern(found, names(call.target))}` : 'no request about it';
      };
      for (const [group, members] of [...Map.groupBy(late, c => c.group)].sort()) {
        const times = members.map(c => c.ms).sort((a, b) => a - b);
        const answers = tally(members.map(c => c.status === 200 ? 'HTTP 200' : `HTTP ${c.status} ${c.text.slice(0, 160)}`));
        console.log(`  ${group}: ${members.length} calls hung, ${times[0]} to ${times.at(-1)} ms`);
        for (const [entry, count] of tally(members.map(reason))) console.log(`    ${count} x waited for ${entry}`);
        for (const [entry, count] of answers) console.log(`    ${count} x ${entry}`);
        problems.push(`${label}: ${group}: ${members.length} calls hung, ${times[0]} to ${times.at(-1)} ms`);
      }
      // Requests about its database that were held during a slow call. They ran beside it.
      for (const [entry, count] of tally(slow.map(c => `${c.group}: ${reason(c)}`))) console.log(`  slow ${count} x ${entry}`);
    }
    await settled();
    return { frozenAt, results };
  }
  const when = (node, method, key) => () => tell(`/freeze?${new URLSearchParams({ node, method, key })}`);

  await count();
  await standstill('at any moment', () => tell('/freeze'));
  await standstill('as node-1 begins a listing of the members', when('node-1', 'LIST', '^members/$'));
  await standstill('as node-2 sends a heartbeat', when('node-2', 'PUT', '^members/node-2/\\d{10}$'));
  // Freeze a change listing, either the root or a writer's stream.
  // A periodic scan of pending intents alone cannot exercise this path.
  let deploying;
  await standstill('as node-3 begins to read a change', () => {
    const frozen = when('node-3', 'LIST', '^cluster/changes/(?:[0-9a-f]{16}/)?$')();
    deploying = cluster.deploy(tenant, 'beside', 'export default { fetch() { return new Response("hi"); } };')
      .catch(error => error);
    return frozen;
  });
  const interrupted = await deploying;
  if (interrupted instanceof Error) console.log('The deployment beside it: ' + interrupted.message.split('\n')[0]);

  // A change of the tenant that leaves these databases open.
  await standstill('right after a deployment', async () => {
    const change = await cluster.deploy(tenant, 'neighbor', 'export default { fetch() { return new Response("hi"); } };');
    await cluster.waitForChange(tenant.path, change);
    return tell('/freeze');
  });

  // Not covered: a database that was closed. An object or a D1 database closes about ten seconds after
  // its last request, and the next one, on the same owner in the same term, still asks the store before
  // it is open again. Here a standard WebSocket keeps the objects open. Nothing can do that for D1.
  const objects = targets.filter(t => t.kind === 'object');
  await open();
  await delay(62000, undefined, { signal });
  await standstill('after a minute without a request', () => tell('/freeze'), { list: objects, quiet: true });

  // Every confirmed write is there, and none ran twice.
  await open();
  for (const target of targets) {
    const reader = cluster.nodes.find(node => node !== target.owner);
    const rows = await eventually('read all of ' + target.query, async () => {
      const result = await call(target, reader, { write: false, all: true });
      assert.equal(result.status, 200, result.text);
      return new Map(JSON.parse(result.text).all);
    });
    for (const { value, target: written } of confirmed) if (written.query === target.query) {
      if (rows.get(value) !== 1) problems.push(`${value} was confirmed and is there ${rows.get(value) ?? 0} times in ${target.query}`);
    }
    for (const [value, times] of rows) if (times !== 1) problems.push(`${value} ran ${times} times in ${target.query}`);
  }
  for (const socket of sockets.values()) socket.terminate();
  console.log(`${confirmed.length} confirmed writes checked`);
  assert.equal(problems.length, 0, `${problems.length} problems\n${problems.join('\n')}`);
}

export default {
  name: 'no-store-wait',
  timeoutMs: 900_000,
  options: {
    composeOverlay: fileURLToPath(new URL('./frozen-store.yml', import.meta.url)),
    configureNode: node => ({
      storage: { endpoint: 'http://frozen-store:' + (8334 + Number(node.at(-1))),
        credentialsFile: '/var/lib/coworkerd-secrets/server.json' },
    }),
  },
  run,
};
