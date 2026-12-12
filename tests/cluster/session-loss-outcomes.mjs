import assert from 'node:assert/strict';
import { eventually, json, request } from './cluster.mjs';

const tenantName = 'session-loss-outcomes';

export const sessionLossOptions = {
  singleNode: true,
  nodeComposeResources: { cpus: 4, mem_limit: '5g', memswap_limit: '5g' },
  budgetLifetime: {
    tenant: tenantName,
    leaseMs: 30000,
    originSource: `
      const entries = [];
      require('node:http').createServer(async (req, res) => {
        if (req.method === 'POST') {
          let body = '';
          for await (const chunk of req) body += chunk;
          entries.push(JSON.parse(body));
        }
        res.setHeader('content-type', 'application/json');
        res.end(JSON.stringify(entries));
      }).listen(8080, '0.0.0.0');
    `,
  },
  configureNode: () => ({
    quarantineProcesses: 0,
    processPool: { count: 1 },
    durableObjects: { peers: 0, maxHomes: 1 },
  }),
};

export async function sessionLossOutcomes(cluster) {
  const [node] = cluster.nodes;
  const tenant = await cluster.tenant(tenantName);
  await cluster.deploy(tenant, 'worker', `
    import { DurableObject } from 'cloudflare:workers';
    export class Ledger extends DurableObject {
      async fetch(request) {
        if (request.method === 'POST') {
          const marker = await request.text();
          await this.ctx.storage.transaction(async transaction => {
            const rows = await transaction.get('rows') ?? [];
            rows.push(marker);
            await transaction.put('rows', rows);
          });
        }
        return Response.json(await this.ctx.storage.get('rows') ?? []);
      }
    }
    export default {
      async fetch(request, env, ctx) {
        const query = new URL(request.url).searchParams;
        const stage = query.get('stage');
        const ledger = env.LEDGER.getByName('one');
        if (stage === 'read') return ledger.fetch('https://ledger/');
        if (!stage) return new Response('ready');
        const marker = query.get('marker');
        const record = async event => {
          const response = await fetch('http://budget-origin:8080/', {
            method: 'POST', body: JSON.stringify({event, marker, stage, invocationId: request.cf.invocationId}),
          });
          if (response.status !== 200) throw new Error('entry observer failed');
          await response.text();
        };
        await record('entered');
        if (stage === 'committed') {
          const response = await ledger.fetch('https://ledger/', { method: 'POST', body: marker });
          if (response.status !== 200) throw new Error('ledger write failed');
          await response.text();
          await record('committed');
        }
        if (stage === 'partial') {
          const {readable, writable} = new FixedLengthStream(4096);
          const writer = writable.getWriter();
          ctx.waitUntil(writer.write(new TextEncoder().encode('prefix:' + marker))
            .then(() => scheduler.wait(60000)));
          return new Response(readable);
        }
        await scheduler.wait(60000);
        return new Response('unexpected completion');
      },
    };
  `, { wrangler: {
    durable_objects: { bindings: [{name: 'LEDGER', class_name: 'Ledger'}] },
    migrations: [{tag: 'v1', new_sqlite_classes: ['Ledger']}],
  } });

  const url = cluster.urls[node] + '/' + tenant.name + '/worker';
  assert.deepEqual(await request(cluster.urls[node], '/' + tenant.name + '/worker'), {status: 200, text: 'ready'});
  const original = (await cluster.state(node)).processes.entries.find(row => row.processClass === 'ordinary');
  assert.equal(original.state, 'ready');
  const observed = async () => JSON.parse(await cluster.compose(['exec', '-T', 'budget-origin',
    'node', '-e', 'fetch("http://127.0.0.1:8080/").then(r=>r.text()).then(s=>process.stdout.write(s))']));
  const signal = AbortSignal.any([cluster.signal, AbortSignal.timeout(30000)]);
  const calls = ['entered', 'committed', 'partial'].flatMap(stage =>
    [0, 1].map(index => ({stage, marker: stage + '-' + index})));
  const partials = [];
  try {
    for (const call of calls) {
      call.response = fetch(url + '?stage=' + call.stage + '&marker=' + call.marker,
        {signal, headers: {connection: 'close'}});
      call.response.catch(() => {});
    }
    const before = await eventually('all six handlers entered and both ledger writes completed', async () => {
      const rows = await observed();
      assert.equal(rows.filter(row => row.event === 'entered').length, 6);
      assert.equal(rows.filter(row => row.event === 'committed').length, 2);
      return rows;
    });
    for (const call of calls.filter(row => row.stage === 'partial')) {
      const response = await call.response;
      assert.equal(response.status, 200);
      assert.equal(response.headers.get('content-length'), '4096');
      const reader = response.body.getReader();
      partials.push(reader);
      const first = await reader.read();
      assert.equal(first.done, false);
      assert.equal(Buffer.from(first.value).toString(), 'prefix:' + call.marker);
      call.reader = reader;
    }
    const beforeKill = await cluster.state(node);
    const captured = calls.map(call => {
      const entry = before.filter(row => row.event === 'entered' && row.marker === call.marker);
      assert.equal(entry.length, 1);
      const rows = beforeKill.executions.filter(row => row.invocationId === entry[0].invocationId);
      assert.equal(rows.length, 1);
      const row = rows[0];
      assert.equal(row.processGeneration, original.generation);
      assert.equal(row.openAttempts.length, 1);
      assert.equal(row.openAttempts[0].outcome, 'prepared');
      return {marker: call.marker, stage: call.stage, invocationId: row.invocationId, open: row.openAttempts[0]};
    });
    // Receiving loops own separate sessions to this same process. Losing the
    // process must preserve the outcome of every call, on every such session.
    const loops = Number(cluster.nodeEnvironment?.(node)?.COWORKERD_FORWARDING_LOOPS_FOR_TEST ?? 0);
    const sessions = new Map();
    for (const row of captured) {
      const {nodeOwner, owner, session, ownerIncarnation} = row.open;
      assert.ok(Number.isInteger(nodeOwner) && (loops ? nodeOwner >= 1 && nodeOwner <= loops : nodeOwner === 0));
      assert.ok(owner > 0 && session > 0 && ownerIncarnation > 0);
      const identity = {owner, session, ownerIncarnation};
      if (sessions.has(nodeOwner)) assert.deepEqual(identity, sessions.get(nodeOwner));
      else sessions.set(nodeOwner, identity);
      console.log(JSON.stringify({event: 'session-loss-before-kill', ...row}));
    }
    assert.ok(sessions.size >= Math.min(loops || 1, 2), 'exercise multiple receiving owners when enabled');
    await cluster.compose(['exec', '-T', node, 'sh', '-c', 'kill -KILL "$1"', 'sh', String(original.pid)]);
    for (const call of calls) {
      if (call.stage === 'partial') {
        await assert.rejects(async () => {
          for (;;) {
            const next = await call.reader.read();
            assert.equal(next.done, false, 'the incomplete response must fail before EOF');
          }
        }, error => error.name === 'TypeError');
      } else {
        const response = await call.response;
        const body = await response.text();
        assert.equal(response.status, 503, body);
        assert.equal(JSON.parse(body).code, 'RESULT_UNCERTAIN');
      }
    }
    const successor = await eventually('the replacement ordinary process is ready', async () => {
      const current = (await cluster.state(node)).processes.entries.find(row => row.processId === original.processId);
      assert.equal(current.state, 'ready');
      assert.ok(current.generation > original.generation);
      assert.notEqual(current.pid, original.pid);
      return current;
    });
    const stored = json(await request(cluster.urls[node], '/' + tenant.name + '/worker?stage=read'), 200, 'confirmed values');
    assert.deepEqual([...stored].sort(), ['committed-0', 'committed-1']);
    const after = await observed();
    assert.deepEqual(after, before, 'replacement readiness and readback add no handler entries or writes');
    const final = await cluster.state(node);
    for (const record of captured) {
      const rows = final.executions.filter(row => row.invocationId === record.invocationId);
      assert.equal(rows.length, 1);
      assert.deepEqual(rows[0].openAttempts, [record.open]);
      console.log(JSON.stringify({event: 'session-loss-outcome', ...record,
        oldPid: original.pid, generation: original.generation, successorGeneration: successor.generation,
        handlerEntries: after.filter(row => row.event === 'entered' && row.marker === record.marker).length,
        committedOccurrences: stored.filter(marker => marker === record.marker).length,
        result: record.stage === 'partial' ? 'broken-stream' : 'RESULT_UNCERTAIN'}));
    }
  } finally {
    await Promise.allSettled(partials.map(reader => reader.cancel()));
  }
}
