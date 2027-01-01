// Real local Worker and Durable Object. The platform-test binary supplies
// a bounded pause of the CONTROL loop. The two sockets and their callbacks
// must remain independent of that loop and of the completed handshakes.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

const binary = resolve(process.argv[2]);
const threaded = resolve(process.argv[3]);
const strict = process.argv.includes('--require-pins');
const admissionOnly = process.argv.includes('--admission');
const pressureOnly = process.argv.includes('--pressure');
// Opt in only in a disposable Linux container with a 512 MiB memory limit.
// The driver and node share its real counters. No pressure fixture is used.
const realPressure = process.argv.includes('--cgroup');
if (realPressure) assert.ok(!pressureOnly && !admissionOnly, 'real pressure cannot use synthetic samples');
const drainOnly = process.argv.includes('--drain');
const hash = (data) => createHash('sha256').update(data).digest('hex');
assert.equal(process.platform, 'linux');
assert.equal(typeof WebSocket, 'function');

const source = /* js */ `
import {DurableObject} from 'cloudflare:workers';
export class Echo extends DurableObject {
  constructor(ctx,env) {super(ctx,env);this.instance=crypto.randomUUID()}
  ping() {return 'ok'}
  store() {
    const sql=this.ctx.storage.sql;
    sql.exec('CREATE TABLE IF NOT EXISTS entries (payload BLOB)');
    sql.exec('INSERT INTO entries VALUES (zeroblob(262144))');
    return 'stored';
  }
  setup() {
    const db=this.ctx.storage.sql;
    db.exec('CREATE TABLE IF NOT EXISTS t(id INTEGER PRIMARY KEY, s TEXT)');
    db.exec("INSERT OR REPLACE INTO t VALUES(1,'ok')");
    return this.instance;
  }
  get(){return this.ctx.storage.sql.exec('SELECT s FROM t WHERE id=1').one().s}
  fetch(req){return new Response(new URL(req.url).pathname.endsWith('/read')?this.get():this.ping())}
}
let held = 0;
export default {async fetch(req,env) {
  const [,op,name]=new URL(req.url).pathname.split('/').slice(-3);
  if(op==='probe')return new Response('ok');
  if(op==='held')return new Response(String(held));
  if(op==='later'){
    ++held;
    try {
      await req.text();
      const res=await env.OBJ.getByName(name).fetch('https://echo.test/');
      return Response.json({status:res.status,body:await res.text()});
    } finally { --held }
  }
  if(op==='binding'){
    if(req.method==='POST')await req.text();
    return env.SERVICE.fetch('https://echo.test/read');
  }
  if(op==='ws'){
    const [client,ws]=Object.values(new WebSocketPair());
    const original=crypto.randomUUID();
    let sequence=0;
    ws.accept();
    ws.addEventListener('message',async ({data})=>{
      const n=++sequence;
      if(data==='request'){
        ws.send(JSON.stringify([original,n,req.headers.get('sec-websocket-version'),
            new URL(req.url).pathname.includes('/ws/'),
            req.signal.aborted]));
        return;
      }
      if(data==='echo'){ws.send(JSON.stringify([original,n,'echo']));return}
      const invoke=async()=>{
        try {
          const r=await (data==='service'?env.SERVICE:env.OBJ.getByName(name)).fetch('https://echo.test/read');
          return r.ok?await r.text():(await r.json()).code;
        }catch(e){return String(e.message).slice(0,100)}
      };
      if (data==='burst' || data==='service') {
        const attempts=[invoke(),invoke()];
        ws.send(JSON.stringify([original,n,'started']));
        const results=await Promise.all(attempts);
        ws.send(JSON.stringify([original,n,'done',...results]));
        return;
      }
      const first=await invoke(),second=await invoke();
      ws.send(JSON.stringify([original,n,first,second]));
    });
    ws.addEventListener('close',({code,reason})=>ws.close(code,reason));
    ws.send(JSON.stringify([original,sequence,'welcome']));
    return new Response(null,{status:101,webSocket:client});
  }

  const o=env.OBJ.getByName(name);
  if(op==='store')return new Response(await o.store());
  if(op==='init')return new Response(await o.setup());
  if(op==='read')return o.fetch('https://echo.test/read');
  if(op==='sql')return new Response(await o.get());
  return o.fetch('https://echo.test/');
}};
`;

async function portNumber() {
  const listener = createServer();
  return new Promise((resolve, reject) => {
    listener.once('error', reject);
    listener.listen(0, '127.0.0.1', () => {
      const { port } = listener.address();
      listener.close((error) => (error ? reject(error) : resolve(port)));
    });
  });
}

async function run(name, explicitCap = false) {
  const start = performance.now();
  const port = await portNumber();
  const addr = '127.0.0.1:' + port;
  const base = 'http://' + addr;
  const root = await mkdtemp('/tmp/hs-');
  const dir = join(root, 'fixture');
  const workers = [];
  const token = randomBytes(24).toString('hex');
  const config = {
    nodeId: 'fixture',
    processPool: { count: 1, inFlightLimit: 16, threadedExecutable: threaded },
    quarantineProcesses: 0,
    durableObjects: { processes: 1, threadedTestStorage: true },
    hostCheck: { intervalMs: 0 },
    peerListenAddress: '127.0.0.1:0',
    management: { token },
    sandbox: { mode: 'off', syscalls: { mode: 'off' } },
  };
  if (pressureOnly) config.processPool.memoryPressure = {
    stopExpansionPercent: 83.5, stopOrdinaryPercent: 91, stopObjectsPercent: explicitCap ? 99.999 : 97.5,
  };
  if (explicitCap) config.processPool.threadedMemoryBytes = 256 * 1024 ** 2;
  const daemonSample = join(root, 'daemon-sample');
  const compatibilityDate = '2026-10-01';
  const signal = AbortSignal.timeout(140_000);
  let proc,
    stopped,
    tail = '',
    last;
  async function state() {
    const r = await fetch(base + '/__coworkerd/state', {
      headers: { Authorization: 'Bearer ' + token },
      signal: AbortSignal.timeout(2000),
    });
    assert.equal(r.status, 200);
    const v = await r.json();
    assert.equal(v.server.pid, proc.pid);
    last = {
      leases: v.leaseCount,
      admissions: v.processes.entries.map((e) => e.admissionInFlight),
      inFlight: v.placement?.inFlight,
      open: v.webSockets?.inUse,
    };
    return v;
  }
  async function startNode() {
    const routes = [{ host: '*', pathPrefix: '/', workerId: 'caller' }];
    if (pressureOnly || realPressure) routes.unshift({ host: '*', pathPrefix: '/unused/', workerId: 'service' });
    const manifest = { compatibilityDate, routes, workers };
    const configPath = join(dir, 'node.json'),
      manifestPath = join(dir, 'workers', 'manifest.json');
    await writeFile(configPath, JSON.stringify(config));
    await writeFile(manifestPath, JSON.stringify(manifest));
    const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^(COWORKERD_|WORKERD_)/.test(k)));
    proc = spawn(binary, [manifestPath, threaded, addr, '127.0.0.1:0', '127.0.0.1:0', configPath], {
      env: { ...env, TMPDIR: root, COWORKERD_TEST_CONTROL_GATE: root,
        ...(admissionOnly || pressureOnly ? { COWORKERD_TEST_DAEMON_MEMORY_SAMPLE: daemonSample } : {}) },
      cwd: dir,
      stdio: ['ignore', 'pipe', 'pipe'],
      detached: true,
    });
    for (const stream of [proc.stdout, proc.stderr])
      stream.on('data', (bytes) => {
        tail = (tail + bytes.toString()).slice(-7000);
      });
    stopped = new Promise((resolve) => {
      proc.once('error', (e) => {
        tail += String(e);
      });
      proc.once('close', (code, signal) => resolve({ code, signal }));
    });
    let lastError;
    const until = performance.now() + 16000;
    while (proc.pid && proc.exitCode === null && proc.signalCode === null && performance.now() < until) {
      try {
        const v = await state();
        const entries = v.processes.entries;
        assert.deepEqual(entries.map((e) => e.processClass).sort(), ['durable', 'ordinary']);
        assert.ok(entries.every((e) => e.state === 'ready'));
        assert.equal(entries.find((e) => e.processClass === 'durable').sandbox.durableServer, 'threaded-test');
        console.log(name, 'ready', addr, 'pid', proc.pid);
        return;
      } catch (error) {
        lastError = error;
      }
      await delay(70);
    }
    throw new Error('fixture not ready: ' + lastError);
  }
  async function deploy(id, source, { wrangler = {} } = {}) {
    assert.equal(id, workers.length ? 'caller' : 'service');
    const dirV = join(dir, 'workers', id, 'v1');
    await mkdir(dirV, { recursive: true });
    // The file catalog checks the hash of the canonical package, including key order.
    const pkg = JSON.stringify({
      modules: [{ bytes: Buffer.byteLength(source), name: 'index.js', sha256: hash(source), type: 'esm' }],
    });
    await writeFile(join(dirV, 'index.js'), source);
    await writeFile(join(dirV, 'package.json'), pkg);
    const v = {
      format: 'v2',
      versionId: 'v1',
      mainModule: 'index.js',
      compatibilityDate,
      contentHash: hash(pkg),
      bindings: (wrangler.services || []).map((b) => ({ name: b.binding, workerId: b.service })),
    };
    if (id === 'caller') {
      v.limits = { subrequests: 1 };
      v.durableObjects = wrangler.durable_objects.bindings.map((b) => ({
        binding: b.name,
        className: b.class_name,
      }));
      v.classes = { declared: wrangler.migrations.flatMap((m) => m.new_sqlite_classes) };
    }
    workers.push({ workerId: id, activeVersion: 'v1', versions: [v] });
    if (id === 'caller') await startNode();
  }
  const path = '/lab/hot/',
    object = 'same-endpoint',
    sockets = new Set();
  async function snapshot(stage, count) {
    const until = performance.now() + 8000;
    let problem;
    do {
      try {
        const v = await state();
        const p = v.processes.entries.find((e) => e.processClass === 'ordinary');
        const owners = p.lifecycle.copyOwners;
        assert.ok(Array.isArray(owners));
        const views = owners.map((c) => ({
          instance: c.instance,
          inFlight: c.inFlight,
          pins: c.retainedEndpoints ?? null,
        }));
        const observed = owners.every(
          (c) => Number.isSafeInteger(c.retainedEndpoints) && c.retainedEndpoints >= 0
        );
        const pins =
          observed ? owners.reduce((n, c) => n + c.retainedEndpoints, 0) : null;
        assert.equal(v.leaseCount, count);
        assert.equal(v.webSockets.inUse, count);
        assert.equal(v.webSockets.ingress.open, count);
        assert.equal(v.webSockets.execution.open, count);
        assert.equal(v.webSockets.parked, 0);
        assert.ok(count === 0 || owners.length > 0);
        if (strict || observed) {
          assert.ok(observed, 'retainedEndpoints absent on this kernel');
          assert.equal(pins, count, 'pin mismatch ' + JSON.stringify(views));
          assert.ok(
            owners.every((c) => c.inFlight === 0),
            'active owner: ' + JSON.stringify(views)
          );
        }
        if (!count) {
          assert.ok(last.admissions.every((x) => x === 0));
          assert.equal(last.inFlight.total, 0);
          assert.ok(owners.every((c) => c.inFlight === 0));
          if (observed) assert.equal(pins ?? 0, 0);
        }
        console.log(
          stage,
          JSON.stringify({ count, leases: v.leaseCount, pins, owners: views, inFlight: last.inFlight })
        );
        return;
      } catch (e) {
        problem = e;
      }
      await delay(80, undefined, { signal });
    } while (performance.now() < until);
    throw new Error(stage + ': ' + problem.message);
  }
  async function request(op, id = object) {
    const r = await fetch(base + path + op + '/' + id, { signal: AbortSignal.timeout(10000) });
    const text = await r.text();
    assert.equal(r.status, 200, op + ' returned ' + r.status + ' ' + text.slice(0, 180));
    return text;
  }
  async function checkDrain() {
    assert.equal(await request('binding'), 'ok');
    const warm = await state();
    assert.ok(warm.processes.configuration.executionPoolBytes > 0);
    const previous = new Set(warm.executions.map(row => row.invocationId));
    let upload;
    const response = fetch(base + path + 'binding/' + object, {
      method: 'POST', duplex: 'half', signal: AbortSignal.timeout(12000),
      body: new ReadableStream({
        start(controller) {
          upload = controller;
          controller.enqueue(new Uint8Array([1]));
        },
      }),
    });
    void response.catch(() => {}); // The state checks can fail before we await the response.
    try {
      // Only the second caller is still waiting for its request body. Its
      // service call cannot begin until the client finishes the upload.
      const until = performance.now() + 5000;
      while (true) {
        const current = await state();
        if (current.placement.inFlight.roots === 1 &&
            current.executions.some(row => row.dispatched && !previous.has(row.invocationId))) break;
        assert.ok(performance.now() < until, 'the second caller did not start');
        await delay(20);
      }
      assert.ok(proc.kill('SIGTERM'));
      const announceBy = performance.now() + 3000;
      while (!tail.includes('"event":"announce","phase":"draining"')) {
        assert.ok(performance.now() < announceBy, 'the node did not enter drain');
        await delay(20);
      }
      // Even a sample taken just before the transition has expired after 1.5 s.
      await delay(2200);
    } finally {
      upload.close();
    }
    const result = await response;
    assert.deepEqual([result.status, await result.text()], [200, 'ok']);
    assert.deepEqual(await stopped, { code: 0, signal: null });
  }
  async function checkCachedWrites() {
    // Write more than the entire limit to real SQLite files. Verify the
    // kernel actually charged the cache while new calls kept running.
    let peak = 0;
    async function sample() {
      const current = Number(await readFile('/sys/fs/cgroup/memory.current', 'utf8'));
      peak = Math.max(peak, current);
      const { memory } = await state();
      assert.equal(memory.pressureLevel, 0, JSON.stringify({ current, memory }));
    }
    for (let batch = 0; batch < 750; ++batch) {
      await Promise.all(Array.from({ length: 4 }, async (_, offset) => {
        assert.equal(await request('store', (batch * 4 + offset) % 200), 'stored');
      }));
      if (batch % 20 === 0) await sample();
    }
    await sample();
    const { memory } = await state();
    assert.ok(peak >= memory.stopExpansionBytes, 'file cache did not reach the first threshold');
    assert.equal(await request('probe'), 'ok');
    console.log('SQLite writes completed', { peak, serviceBytes: memory.serviceBytes });
  }
  async function checkPressure() {
    const pin = await open('pressure');
    const { memory } = await state();
    if (realPressure) {
      assert.equal(memory.budgetSource, 'memory.max');
      assert.equal(memory.budgetBytes, 512 * 1024 ** 2);
      assert.deepEqual([memory.stopExpansionBytes, memory.stopOrdinaryBytes, memory.stopObjectsBytes],
        [80, 90, 95].map(percent => Math.ceil(memory.budgetBytes * percent / 100)));
    } else {
      assert.equal(memory.stopExpansionBytes, Math.ceil(memory.budgetBytes * 83.5 / 100));
      assert.equal(memory.stopOrdinaryBytes, Math.ceil(memory.budgetBytes * 91 / 100));
      if (!explicitCap) assert.equal(memory.stopObjectsBytes, Math.ceil(memory.budgetBytes * 97.5 / 100));
    }
    const pages = realPressure && new ArrayBuffer(0, { maxByteLength: memory.budgetBytes });
    const samples = [memory.stopExpansionBytes - 1, memory.stopExpansionBytes,
      memory.stopOrdinaryBytes, memory.stopObjectsBytes];
    // First ever object preparation with room for the real work, but less
    // than the explicit process cap's local runtime allowance.
    if (explicitCap) samples[2] = Math.max(samples[2], memory.budgetBytes - 60 * 1024 ** 2);
    async function touchPages(level) {
      if (!level) return pages.resize(0);
      // Wait for a measurement taken after the handler entered. Boot samples
      // omit warm-up allocations and can overshoot the requested band.
      const entered = performance.now();
      for (;;) {
        await delay(40);
        const elapsed = performance.now() - entered;
        const { sampleAgeMs, serviceBytes } = (await state()).memory;
        assert.ok(elapsed < 3500, 'no fresh service sample');
        if (sampleAgeMs == null || sampleAgeMs >= elapsed) continue;
        const target = Math.floor((samples[level] + (samples[level + 1] ?? memory.budgetBytes)) / 2);
        pages.resize(pages.byteLength + target - serviceBytes);
        new Uint8Array(pages).fill(1);
        return;
      }
    }
    async function setLevel(level) {
      if (pages) await touchPages(level);
      else await writeFile(daemonSample, String(samples[level]));
      const until = performance.now() + 4500;
      do {
        const current = await state();
        if ((pages || current.memory.serviceBytes === samples[level]) && current.memory.pressureLevel === level &&
            current.memory.sampleAgeMs <= current.memory.sampleMaxAgeMs) {
          if (pages) console.log('real pressure', level, current.memory.serviceBytes, pages.byteLength);
          assert.ok(current.processes.entries.every((p) => p.state === 'ready'));
          return;
        }
        await delay(30);
      } while (performance.now() < until);
      assert.fail('pressure level ' + level + ' was not published ' + JSON.stringify((await state()).memory));
    }
    async function ordinary(url, accepted) {
      const r = await fetch(base + url, { signal: AbortSignal.timeout(4000) });
      if (accepted) return assert.deepEqual([r.status, await r.text()], [200, 'ok']);
      assert.equal(r.status, 503);
      const failure = await r.json();
      assert.equal(failure.dispatched, false, JSON.stringify(failure));
      assert.equal(failure.retryable, true);
      const reason = failure.attempts?.[0]?.failure ?? failure;
      assert.equal(reason.code, 'OVERLOADED');
      assert.match(reason.reason, /memory/);
    }
    // Enter ordinary code first. Hold the upload until the desired band,
    // then invoke a previously unused object from inside that same call.
    const scenarios = explicitCap ? [2] : [0, 1, 2, 3];
    if (!realPressure && !explicitCap) scenarios.push('stale');
    for (const scenario of scenarios) {
      const level = scenario === 'stale' ? 2 : scenario;
      await setLevel(0);
      let finish;
      const pending = fetch(base + path + 'later/new-' + scenario, {
        method: 'POST', duplex: 'half', signal: AbortSignal.timeout(12000),
        body: new ReadableStream({ start(controller) {
          controller.enqueue(new Uint8Array([1]));
          finish = () => controller.close();
        } }),
      });
      pending.catch(() => {});
      let releasedAt;
      try {
        const until = performance.now() + 4000;
        while (await request('held') !== '1') {
          assert.ok(performance.now() < until, 'handler never started');
          await delay(25);
        }
        if (scenario === 'stale') {
          // Stale measurements pause ordinary admission without blocking the
          // object required by the running call or evicting the active copy.
          await writeFile(daemonSample, '0');
          const expires = performance.now() + 4000;
          for (;;) {
            const { memory: current } = await state();
            if (current.sampleAgeMs > current.sampleMaxAgeMs) {
              assert.equal(current.serviceBytes, samples[0]);
              assert.equal(current.pressureLevel, level);
              break;
            }
            assert.ok(performance.now() < expires, 'service measurement never expired');
            await delay(30);
          }
        } else {
          await setLevel(level);
        }
        await ordinary(path + 'probe/warm', level < 2);
        if (level) await ordinary('/unused/cold', false);
        await pin.check('echo');
      } finally {
        releasedAt = performance.now();
        finish();
      }
      const response = await pending;
      assert.equal(response.status, 200);
      const result = await response.json();
      if (level < 3) assert.deepEqual(result, { status: 200, body: 'ok' });
      else {
        assert.ok(performance.now() - releasedAt < 3000, 'pressure took the owner restart wait');
        assert.equal(result.status, 503);
        const refusal = JSON.parse(result.body);
        assert.equal(refusal.code, 'OVERLOADED');
        assert.equal(refusal.dispatched, false);
        assert.equal(refusal.retryable, true);
      }
      const last = (await state()).memory;
      assert.equal(last.pressureLevel, level);
      console.log('pressure', scenario, result.status);
    }
    if (realPressure) {
      await setLevel(2);
      await ordinary(path + 'probe/warm', false);
      await setLevel(1);
      await ordinary(path + 'probe/warm', true);
    }
    await setLevel(0);
    await ordinary('/unused/cold', true);
    assert.equal(await request('ping'), 'ok');
    await pin.close();
    await snapshot('released after pressure', 0);
  }
  async function checkAdmissionAfterLoad() {
    const before = await state();
    assert.equal(before.ingressPlacement, true);
    assert.equal(before.loadCheck.enabled, true);
    const worker = before.processes.entries.find((entry) => entry.processClass === 'ordinary');
    const waitFor = async (condition, description) => {
      const until = performance.now() + 4000;
      do {
        const current = await state();
        if (condition(current)) return current;
        await delay(25);
      } while (performance.now() < until);
      assert.fail(description);
    };
    // Hold the first load in the real process, after acquiring the slot but
    // before registration. The child must see the published decision
    // on resumption and refuse even the load, before any instance starts.
    let pending;
    process.kill(worker.pid, 'SIGSTOP');
    try {
      pending = fetch(base + path + 'probe/' + object, { signal: AbortSignal.timeout(10000) });
      pending.catch(() => {});
      await waitFor((current) => current.placement.inFlight.roots === 1 &&
          current.processes.entries.some((entry) => entry.pid === worker.pid && entry.inFlight === 1) &&
          current.executions.length === 0, 'cold load never reached the suspended process');
      await writeFile(daemonSample, String(before.memory.stopOrdinaryBytes));
      await waitFor((current) => current.memory.daemonOrdinaryRefusal === 'node memory',
          'daemon sample did not cross the watermark');
    } finally {
      process.kill(worker.pid, 'SIGCONT');
    }
    const rejected = await pending;
    const body = await rejected.text();
    assert.equal(rejected.status, 503, body);
    const failure = JSON.parse(body);
    assert.equal(failure.code, 'PLACEMENT_EXHAUSTED', body);
    assert.equal(failure.dispatched, false);
    assert.ok(failure.attempts.some(({ failure }) =>
        failure.code === 'OVERLOADED' && failure.reason === 'node memory'), body);
    const after = await waitFor((current) => current.placement.inFlight.total === 0 &&
        current.leaseCount === 0, 'rejected preparation kept its slot or lease');
    assert.equal(after.loadCheck.checks, before.loadCheck.checks + 1);
    assert.equal(after.loadCheck.confirmed, before.loadCheck.confirmed, 'a refused probe confirmed a cold load');
    assert.equal(after.executions.length, 0);
    await rm(daemonSample);
    await waitFor((current) => current.memory.daemonOrdinaryRefusal === null,
        'daemon did not resume admission');
    assert.equal(await request('probe'), 'ok');
    assert.equal(await request('probe'), 'ok');
    const warm = await waitFor((current) => current.placement.inFlight.total === 0 &&
        current.leaseCount === 0, 'warm calls kept their slots or leases');
    assert.equal(warm.loadCheck.checks, after.loadCheck.checks + 1, 'recovery must load once, then reuse');
    assert.equal(warm.loadCheck.confirmed, before.loadCheck.confirmed + 1);
    assert.equal(warm.executions.length, 2);
    assert.ok(warm.executions.every((entry) => entry.dispatched));
  }
  async function open(label) {
    const ws = new WebSocket('ws://' + addr + path + 'ws/' + object);
    sockets.add(ws);
    const next = async () =>
      JSON.parse((await once(ws, 'message', { signal: AbortSignal.timeout(11000) }))[0].data);
    const welcome = await next();
    const id = welcome[0];
    assert.match(id, /^[0-9a-f-]{36}$/i);
    assert.deepEqual(welcome, [id, 0, 'welcome']);
    let seq = 0;
    console.log(label, JSON.stringify(welcome));
    return {
      id,
      async burst(op) {
        const events = [];
        const collect = (e) => events.push(JSON.parse(e.data));
        ws.addEventListener('message', collect);
        const until = async (completed, n) => {
          for (let tries = 0; tries < 500; tries++) {
            if (events.filter((x) => x[2] === completed).length === n) return;
            await delay(10);
          }
          throw Error('missing ' + completed + JSON.stringify(events));
        };
        const first = seq + 1;
        for (let i = 1; i <= 2; i++) {
          ws.send(op);
          await until('started', i);
          assert.deepEqual(events[i - 1], [id, ++seq, 'started']);
          await delay(80);
        }
        return async () => {
          await until('done', 2);
          ws.removeEventListener('message', collect);
          console.log('burst', JSON.stringify(events));
          const replies = events.slice(2).sort((a, b) => a[1] - b[1]);
          for (let i = 0; i < 2; i++) {
            assert.deepEqual(replies[i].slice(0, 3), [id, first + i, 'done']);
            assert.deepEqual(replies[i].slice(3).sort(), ['SUBREQUEST_BUDGET_EXHAUSTED', 'ok']);
          }
        };
      },
      async check(op) {
        const result = next();
        ws.send(op);
        const expected =
          op === 'echo'
            ? ['echo']
            : op === 'request'
              ? ['13', true, false]
              : ['ok', 'SUBREQUEST_BUDGET_EXHAUSTED'];
        const event = await result;
        assert.deepEqual(event, [id, ++seq, ...expected]);
        console.log(label, JSON.stringify(event));
      },
      async close() {
        const closed = once(ws, 'close', { signal: AbortSignal.timeout(8000) });
        ws.close(1000, 'finish');
        const [e] = await closed;
        assert.equal(e.code, 1000);
        assert.equal(e.reason, 'finish');
        sockets.delete(ws);
      },
    };
  }
  try {
    await deploy('service', "export default {fetch(){return new Response('ok')}}");
    await deploy('caller', source, {
      wrangler: {
        services: [{ binding: 'SERVICE', service: 'service' }],
        durable_objects: { bindings: [{ name: 'OBJ', class_name: 'Echo' }] },
        migrations: [{ new_sqlite_classes: ['Echo'] }],
      },
    });
    if (realPressure) {
      await checkPressure();
      return await checkCachedWrites();
    }
    if (pressureOnly) return await checkPressure();
    if (drainOnly) {
      await checkDrain();
      console.log('PASS an admitted caller can reach its service during drain');
      return;
    }
    if (admissionOnly) {
      await checkAdmissionAfterLoad();
      console.log('PASS admission rechecked after cold load and reused on warm dispatch');
      return;
    }
    assert.match(await request('init'), /^[0-9a-f-]{36}$/i);
    assert.equal(await request('read'), 'ok');
    const a = await open('a'),
      b = await open('b');
    assert.notEqual(a.id, b.id);
    await snapshot('opened', 2);
    await Promise.all([a.check('charge'), b.check('charge')]);
    // Each message submits two concurrent calls before the next message
    // arrives. Each must get one successful debit while CONTROL is paused.
    // Completion and arrival order of the two calls may differ.
    const paused = fetch(base + '/__coworkerd/test-control-pause', {
      method: 'POST',
      headers: { Authorization: 'Bearer ' + token },
      signal: AbortSignal.timeout(17000),
    });
    paused.catch(() => {});
    let checkObject, checkService;
    try {
      const gate = () => readFile(join(root, 'state'), 'utf8').catch(() => '');
      for (let i = 0; i < 500 && (await gate()).trim() !== 'paused'; i++) await delay(10);
      assert.equal((await gate()).trim(), 'paused');
      checkObject = await a.burst('burst');
      checkService = await b.burst('service');
      await b.check('echo');
      assert.equal((await gate()).trim(), 'paused');
      console.log('independent echo while CONTROL is paused');
    } finally {
      await writeFile(join(root, 'release'), 'go');
    }
    assert.equal((await paused).status, 200);
    await Promise.all([checkObject(), checkService()]);
    await Promise.all([a.check('charge'), b.check('charge')]);
    await a.close();
    await snapshot('one closed', 1);
    const c = await open('c');
    assert.notEqual(c.id, a.id);
    assert.notEqual(c.id, b.id);
    await c.check('charge');
    await snapshot('replacement', 2);
    // Cross the post-response drain deadline. The original request remains
    // valid when the application explicitly saved it in a message listener.
    await delay(40_500, undefined, { signal });
    await b.check('request');
    await Promise.all([b.check('charge'), c.check('charge')]);
    await snapshot('resumed', 2);
    await Promise.all([b.close(), c.close()]);
    await snapshot('drained', 0);
    assert.equal(await request('sql'), 'ok');
    await snapshot('post-SQL', 0);
  } catch (error) {
    console.error('FAIL', name, last, tail.replaceAll(token, '[redacted]').slice(-1500));
    throw error;
  } finally {
    for (const ws of sockets)
      try {
        ws.close();
      } catch {}
    if (proc) {
      if (proc.pid && proc.exitCode === null && proc.signalCode === null) proc.kill('SIGTERM');
      const timer = setTimeout(() => {
        if (proc.pid)
          try {
            process.kill(-proc.pid, 'SIGKILL');
          } catch {}
      }, 7000);
      const status = await stopped;
      clearTimeout(timer);
      if (status.code !== 0) console.error('child exit', status);
    }
    await rm(root, { recursive: true, force: true });
  }
  console.log(
    'PASS',
    name,
    strict ? 'pin verification required' : 'verified all available counters',
    Math.floor(performance.now() - start)
  );
}
await run('ordinary endpoint');
if (pressureOnly) await run('explicit process cap', true);
