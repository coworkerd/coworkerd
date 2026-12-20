import assert from 'node:assert/strict';
import { createHash, createHmac, randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { eventually, json, request } from '../cluster.mjs';
import { applyWal, cursorState, digest, history, position, servingTerm } from './restart-root-files.mjs';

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

// The node uses the winning term as dataEpoch. After an unannounced
// restart the previous term's image can still be beside the active file.
function rootPath({ namespaceId, object }, term) {
  const unique = 'coworkerd-do-root-v1-' + namespaceId;
  const key = createHash('sha256').update(unique).digest();
  const mac = message => createHmac('sha256', key).update(message).digest().subarray(0, 16);
  const base = mac([namespaceId, object, term].join('/'));
  const storageId = Buffer.concat([base, mac(base)]).toString('hex');
  return { storageId, path: 'do/' + unique + '/' + storageId + '.sqlite' };
}

// The project contains one synthetic root. Never pass file names from
// bucket responses into a shell or expose raw page bytes in diagnostics.
async function capture(cluster, root, term) {
  const { node } = root;
  const file = rootPath(root, term);
  const prefix = root.scope.replaceAll('/', '-');
  const script = [
    'cd /var/lib/coworkerd', 'cat /proc/sys/kernel/random/boot_id', 'stat -c "%d/%i" .',
    'for f in do-*-position do-*-wal-cursor do/*/*.sqlite do/*/*.sqlite-wal; do',
    '  [ -f "$f" ] || continue',
    '  test "$(stat -c %s "$f")" -le 262144',
    '  stat -c "%n %d/%i" "$f"', '  base64 -w0 "$f"', '  echo', 'done',
  ].join('\n');
  const raw = await cluster.compose(['exec', '-T', node, 'sh', '-ec', script]);
  const [boot, directory, ...lines] = raw.split('\n');
  assert.match(boot, /^[a-f0-9-]{36}$/);
  assert.match(directory, /^\d+\/\d+$/);
  const result = { boot, directory, storageId: file.storageId };
  const paths = new Map([[file.path, 'main'], [file.path + '-wal', 'wal'],
    [prefix + 'position', 'receipt'], [prefix + 'wal-cursor', 'cursor']]);
  for (let i = 0; i < lines.length; i += 2) {
    const [path, inode] = lines[i].split(' ');
    const kind = paths.get(path);
    if (!kind) {
      const prior = rootPath(root, '1').path;
      assert.ok(term === '2' && (path === prior || path === prior + '-wal'), 'unexpected root file');
      continue;
    }
    assert.ok(!result[kind], 'multiple files for ' + kind);
    result[kind] = Buffer.from(lines[i + 1] ?? '', 'base64');
    if (kind === 'main') result.inode = inode;
  }
  return result;
}

// These are observations after a refusal. An empty waiting list can follow
// a completed handoff. Keep the original 503 even if a diagnostic fails.
export async function afterRefusal(cluster, { node, namespaceId, shard, scope }, trace) {
  const terms = 'do/' + namespaceId + '/shards/' + shard + '/terms/';
  const [owner, bucket] = await Promise.all([
    cluster.state(node).then(({ membership, durableLog }) => ({
      instance: membership.instance, epoch: membership.epoch,
      waiting: durableLog.data.waiting.filter(w => w.namespaceId === namespaceId && w.shard === shard),
    })).catch(() => null),
    trace().then(events => events
      .filter(e => e.key.startsWith(terms) || e.key.startsWith(scope))
      .map(({ bytes, ...entry }) => entry)).catch(() => null),
  ]);
  return { owner, bucket };
}

// A 503 alone is ambiguous. Only DO_SHARD_WAITING before execution
// (node/data/shard-state.h) can precede the first served read here.
export function checkUnopened(response, { owner, bucket }, root, current) {
  const body = json(response, 503, 'waiting for finish');
  assert.equal(body.code, 'DO_SHARD_WAITING');
  assert.equal(body.error, 'execution rejected before start');
  assert.equal(body.reason, 'waiting for the previous term to finish');
  assert.ok(owner && bucket, 'missing refusal evidence');
  assert.equal(owner.instance, current.instance);
  assert.equal(owner.epoch, current.epoch);
  assert.equal(owner.waiting.length, 1);
  const [wait] = owner.waiting;
  assert.equal(wait.namespaceId, root.namespaceId);
  assert.equal(wait.shard, root.shard);
  assert.equal(wait.lastOpenTerm, '1');
  assert.equal(wait.candidateTerm, '2');
  assert.equal(wait.requiredAnswers, 2);
  assert.ok([0, 1].includes(wait.receivedAnswers));
  assert.equal(wait.missingPartners.length, 2 - wait.receivedAnswers);
  assert.equal(new Set(wait.missingPartners).size, wait.missingPartners.length);
  assert.ok(!wait.missingPartners.includes(root.node));
  const prefix = 'do/' + root.namespaceId + '/shards/' + root.shard + '/terms/';
  const created = bucket.filter(e => e.key.startsWith(prefix) && e.method === 'PUT' && e.status === 200);
  assert.deepEqual(created.map(e => [e.node, e.key]), [[root.node, prefix + '00000001.end']]);
  assert.ok(!bucket.some(e => e.method === 'GET' && e.key.startsWith(root.scope)), 'T1: read before term 2');
}

// Discovery can dial before a partner sees the returning epoch. Inbound
// binds that registration for the life of the connection. A failed
// keepalive retires the session, membership agreement alone does not.
export function checkDisconnected({ membership, durableLog }, current, missing) {
  assert.equal(membership.instance, current.instance);
  assert.equal(membership.epoch, current.epoch);
  assert.equal(durableLog.nodeEpoch, current.epoch);
  for (const id of missing) {
    const peer = durableLog.peerSessions[id];
    assert.ok(peer?.disconnects > 0, id + ' has not retired a session');
    assert.equal(peer.connected, false, id + ' still connected');
    assert.equal(peer.connecting, false, id + ' still dialing');
  }
  return durableLog.peerSessions;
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
  async function call(stage, value, { write, returned }) {
    async function send(attempt) {
      const response = await request(cluster.urls[node], '/restart/probe',
        { timeout: 20000, ...(write && { method: 'POST', body: value }) });
      barriers.clientResult(barriers.step(node, 'client', stage, attempt), response);
      return response;
    }
    let response = await send(1);
    if (!write && stage === 'node-restart' && response.status === 503) {
      const observed = await afterRefusal(cluster, root, async () => (await trace()).slice(offset));
      barriers.observe(step('after-refusal', stage), observed);
      console.log('Restart refusal', JSON.stringify({ response, observed }));
      checkUnopened(response, observed, root, returned);
      const missing = observed.owner.waiting[0].missingPartners;
      const sessions = await eventually('missing partners disconnected', async () =>
        checkDisconnected(await cluster.state(node), returned, missing));
      barriers.observe(step('disconnected', stage), sessions);
      console.log('Restart peer sessions', JSON.stringify(sessions));
      response = await send(2);
    }
    const result = json(response, 200, stage);
    assert.equal(result.value, value);
    assert.equal(result.id, object);
    assert.ok(result.instance);
    if (!write) assert.notEqual(result.instance, instance, 'served by the previous object');
    instance = result.instance;
  }

  await agree('initial');
  let activeTerm = '1';
  const initial = await capture(cluster, root, activeTerm);
  assert.equal(initial.main, undefined);
  let identity, offset = 0;
  async function trace() {
    const { events, overflow } = JSON.parse(await cluster.compose(
      ['exec', '-T', 'restart-observer', 'node', '/observer.mjs', 'read']));
    assert.equal(overflow, false);
    return events;
  }
  async function reopen(stage, current, value, through, prepared) {
    const before = await capture(cluster, root, activeTerm);
    assert.equal(before.boot, initial.boot);
    assert.equal(before.directory, initial.directory);
    const atRequest = prepared ? (await trace()).length : offset;
    await call(stage, value, { returned: current });
    assert.deepEqual(await ready(cluster, node), current, 'another process served the request');
    const events = await trace();
    const term = servingTerm(events, root, current, rotated);
    const after = await capture(cluster, root, term);
    assert.ok(after.main, 'active term has no local main');
    activeTerm = term;
    const { main, endpoint } = history(events, scope, through);
    if (!prepared) assert.ok(before.main && before.wal, 'missing main or WAL before rotation');
    const prior = prepared?.main ?? applyWal(before.main, before.wal);
    assert.ok(prior.equals(main), 'local pages before reopen differ from replay');
    assert.ok(after.main.equals(main), 'reopened pages differ from replay');
    assert.equal(after.wal?.length ?? 0, 0, 'unexpected unverified tail');
    const receipt = position(after.receipt, { boot: before.boot, node, epoch: current.epoch,
      term, scope, endpoint });
    identity ??= receipt;
    assert.deepEqual(receipt, identity, 'changed cluster or bucket format');
    const start = offset;
    const reads = events.slice(start).filter(e => e.method === 'GET').map(({ bytes, ...entry }) => entry);
    offset = events.length;
    const evidence = { stage, node, current, term, through, digest: digest(main), before: before.inode, after: after.inode, reads };
    if (prepared) {
      // Compare the ready node with the verified files captured before
      // shutdown. A correct read after replacing those files is recovery.
      const compare = (actual, expected) => !actual ? 'missing' : actual.equals(expected) ? 'match' : 'changed';
      const downloaded = batch => batch
        .filter(e => e.method === 'GET' && e.key === endpoint.key && [200, 206].includes(e.status))
        .reduce((sum, e) => sum + Buffer.byteLength(e.bytes, 'base64'), 0);
      evidence.restart = {
        main: compare(before.main, prepared.main),
        position: compare(before.receipt, prepared.receipt),
        priorCursor: cursorState(prepared.cursor, prepared.receipt, endpoint, prepared.storageId),
        readyCursor: cursorState(before.cursor, prepared.receipt, endpoint, prepared.storageId),
        walBytes: before.wal?.length ?? 0,
        logBytes: endpoint.bytes.length,
        beforeRequestBytes: downloaded(events.slice(start, atRequest)),
        requestBytes: downloaded(events.slice(atRequest)),
      };
    }
    barriers.observe(step('reopened', stage), evidence);
    console.log(JSON.stringify(evidence));
    return after;
  }

  const first = randomUUID();
  await call('first-write', first, { write: true });
  const rotated = await rotate(cluster, node, await ready(cluster, node));
  const matching = await reopen('first-rotation', rotated, first, 1);
  // SIGTERM requests maintenance and releases the shard to a successor.
  // Stop the verified owner's process without notice, then restore the same
  // container. This does not exercise a planned restart mark or a host reboot.
  const boundary = step('verified', 'before-exit');
  const gate = barriers.hold(boundary);
  const reached = barriers.reach(boundary, { digest: digest(matching.main) });
  await gate.reached;
  await gate.stop('kill');
  gate.release();
  await reached;
  await gate.restore();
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
  await call('second-write', second, { write: true });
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
