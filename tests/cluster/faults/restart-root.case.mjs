import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { eventually, json, request } from '../cluster.mjs';
import { applyWal, digest, history, position, servingTerm } from './restart-root-files.mjs';

const worker = [
  "import { DurableObject } from 'cloudflare:workers';",
  'export class Root extends DurableObject {',
  '  instance = crypto.randomUUID();',
  '  async fetch(req) {',
  "    if (req.method === 'POST') await this.ctx.storage.put('value', await req.json());",
  "    const value = await this.ctx.storage.get('value');",
  '    return Response.json({ id: this.ctx.id.toString(), instance: this.instance, value });',
  '  }',
  '}',
  "export default { fetch(req, env) { return env.DB.getByName('primary').fetch(req); } };",
].join('\n');

async function deploy(cluster) {
  const tenant = await cluster.tenant('restart');
  await cluster.deploy(tenant, 'probe', worker, { wrangler: {
    migrations: [{ tag: 'v1', new_sqlite_classes: ['Root'] }],
    durable_objects: { bindings: [{ name: 'DB', class_name: 'Root' }] },
  } });
  const { namespaceId, shards } = await cluster.api(tenant.path + '/workers/probe/namespaces/Root',
    { token: tenant.token });
  const id = createHash('sha256').update(Buffer.from(namespaceId, 'hex')).update('name').update('primary').digest();
  const shard = Number(id.readBigUInt64BE() % BigInt(shards));
  const score = n => createHash('sha256').update(namespaceId + '/' + shard + '\0' + n).digest().readBigUInt64BE();
  const [node] = [...cluster.nodes].sort((a, b) => score(a) > score(b) ? -1 : 1);
  const object = id.toString('hex');
  return { node, object, namespaceId, shard, scope: 'do/' + namespaceId + '/objects/' + object + '/00000000/' };
}

export function checkMembership(views, epochs) {
  assert.deepEqual(Object.keys(views).sort(), Object.keys(epochs).sort());
  for (const members of Object.values(views)) {
    assert.deepEqual(members.map(m => m.nodeId).sort(), Object.keys(epochs).sort());
    for (const m of members) {
      assert.equal(m.epoch, epochs[m.nodeId], 'member still sees an earlier epoch');
      assert.ok(m.durableProcesses > 0 && m.state === 'active');
    }
  }
}

async function ready(cluster, node) {
  const { processes, server, membership } = await cluster.state(node);
  const slots = processes.entries.filter(entry => entry.processClass === 'durable');
  assert.equal(slots.length, 1);
  const { state, generation, pid, processId } = slots[0];
  assert.equal(state, 'ready');
  return { generation, pid, processId, epoch: membership.epoch, instance: membership.instance,
    started: server.startedAtUnixMs };
}

async function rotate(cluster, node, before) {
  const token = cluster.management;
  const { requests: [ticket] } = json(await request(cluster.urls[node],
    '/__coworkerd/rotate?process=' + before.processId, { method: 'POST', token }), 200, 'request rotation');
  return eventually('drained durable child', async () => {
    const { requests: [status], records: [completed] } = json(await request(cluster.urls[node],
      '/__coworkerd/rotation?requests=' + ticket.requestId, { token }), 200, 'rotation result');
    assert.equal(status.status, 'completed');
    assert.equal(completed.oldGeneration, before.generation);
    assert.equal(completed.drainOutcome, 'drained');
    const after = await ready(cluster, node);
    assert.equal(after.generation, before.generation + 1);
    assert.notEqual(after.pid, before.pid);
    assert.equal(after.instance, before.instance);
    assert.equal(after.started, before.started);
    return after;
  }, { timeout: 45000 });
}

// The project contains one synthetic root. Never pass file names from
// bucket responses into a shell or expose raw page bytes in diagnostics.
async function capture(cluster, node) {
  const script = [
    'cd /var/lib/coworkerd', 'cat /proc/sys/kernel/random/boot_id', 'stat -c "%d/%i" .',
    'for f in do-*-position do/*/*.sqlite do/*/*.sqlite-wal; do',
    '  [ -f "$f" ] || continue',
    '  test "$(stat -c %s "$f")" -le 262144',
    '  stat -c "%n %d/%i" "$f"', '  base64 -w0 "$f"', '  echo', 'done',
  ].join('\n');
  const raw = await cluster.compose(['exec', '-T', node, 'sh', '-ec', script]);
  const [boot, directory, ...lines] = raw.split('\n');
  assert.match(boot, /^[a-f0-9-]{36}$/);
  assert.match(directory, /^\d+\/\d+$/);
  const result = { boot, directory };
  for (let i = 0; i < lines.length; i += 2) {
    const [path, inode] = lines[i].split(' ');
    const kind = path.endsWith('.sqlite') ? 'main' : path.endsWith('-position') ? 'receipt' : 'wal';
    assert.ok(!result[kind], 'multiple files for ' + kind);
    result[kind] = Buffer.from(lines[i + 1] ?? '', 'base64');
    if (kind === 'main') result.inode = inode;
  }
  return result;
}

async function run(cluster, barriers) {
  const root = await deploy(cluster);
  const { node, object, scope } = root;
  const step = (name, stage) => barriers.step(node, name, stage, 1);
  const epochs = Object.fromEntries(await Promise.all(cluster.nodes.map(async n => [n, (await ready(cluster, n)).epoch])));
  async function agree(stage) {
    // Checking only the returning node permits a request while both
    // partners still address the old process. Never poll the object.
    await eventually('all nodes see the new membership', async () => {
      const views = {};
      for (const n of cluster.nodes) views[n] = (await cluster.state(n)).membership.members;
      checkMembership(views, epochs);
    });
    barriers.observe(step('membership', stage), epochs);
  }
  let instance;
  async function call(stage, value, write = false) {
    const response = await request(cluster.urls[node], '/restart/probe',
      { timeout: 20000, ...(write && { method: 'POST', body: value }) });
    barriers.clientResult(step('client', stage), response);
    const result = json(response, 200, stage);
    assert.equal(result.value, value);
    assert.equal(result.id, object);
    assert.ok(result.instance);
    if (!write) assert.notEqual(result.instance, instance, 'served by the previous object');
    instance = result.instance;
  }

  await agree('initial');
  const initial = await capture(cluster, node);
  assert.equal(initial.main, undefined);
  let identity, offset = 0;
  async function reopen(stage, current, value, through, prepared) {
    const before = await capture(cluster, node);
    assert.equal(before.boot, initial.boot);
    assert.equal(before.directory, initial.directory);
    await call(stage, value);
    assert.deepEqual(await ready(cluster, node), current, 'another process served the request');
    const after = await capture(cluster, node);
    const { events, overflow } = JSON.parse(await cluster.compose(
      ['exec', '-T', 'restart-observer', 'node', '/observer.mjs', 'read']));
    assert.equal(overflow, false);
    const { main, endpoint } = history(events, scope, through);
    const prior = prepared ?? applyWal(before.main, before.wal);
    assert.ok(prior.equals(main), 'local pages before reopen differ from replay');
    assert.ok(after.main.equals(main), 'reopened pages differ from replay');
    assert.equal(after.wal?.length ?? 0, 0, 'unexpected unverified tail');
    const term = servingTerm(events, root, current, rotated);
    const receipt = position(after.receipt, { boot: before.boot, node, epoch: current.epoch,
      term, scope, endpoint });
    identity ??= receipt;
    assert.deepEqual(receipt, identity, 'changed cluster or bucket format');
    const reads = events.slice(offset).filter(e => e.method === 'GET').map(({ bytes, ...entry }) => entry);
    offset = events.length;
    const evidence = { stage, node, current, term, through, digest: digest(main), before: before.inode, after: after.inode, reads };
    barriers.observe(step('reopened', stage), evidence);
    console.log(JSON.stringify(evidence));
    return after.main;
  }

  const first = randomUUID();
  await call('first-write', first, true);
  const rotated = await rotate(cluster, node, await ready(cluster, node));
  const matching = await reopen('first-rotation', rotated, first, 1);
  await cluster.compose(['restart', node], { timeout: 90000 });
  const returned = await eventually('new daemon on the original node', async () => {
    await cluster.refreshUrl(node);
    const current = await ready(cluster, node);
    assert.notEqual(current.instance, rotated.instance);
    assert.notEqual(current.started, rotated.started);
    assert.equal(BigInt(current.epoch), BigInt(rotated.epoch) + 1n);
    return current;
  });
  epochs[node] = returned.epoch;
  await agree('returned');
  // A match may still be rebuilt. Keep the trace for the later reuse check.
  await reopen('node-restart', returned, first, 1, matching);
  const second = randomUUID();
  await call('second-write', second, true);
  await reopen('second-rotation', await rotate(cluster, node, returned), second, 2);
}

export default {
  name: 'restart-root',
  options: {
    composeOverlay: fileURLToPath(new URL('./restart-root.yml', import.meta.url)),
    configureNode: node => ({ storage: {
      endpoint: 'http://restart-observer:' + (8334 + Number(node.at(-1))),
      credentialsFile: '/var/lib/coworkerd-secrets/server.json',
    } }),
    nodeComposeResources: { cpus: 2 },
  },
  run,
};
