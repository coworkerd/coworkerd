// Linux component test. A script supplies deterministic failed starts in the second run.
// All ready children run the pinned kernel and use the real HTTP and lifecycle protocols.
import assert from 'node:assert/strict';
import { spawn, spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { copyFile, mkdir, mkdtemp, open, readFile, readdir, rename, rm, writeFile } from 'node:fs/promises';
import { get } from 'node:http';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

const [daemon, kernel, api] = process.argv.slice(2, 5).map(path => resolve(path));
const retired = spawnSync(api, ['tool', 'rotate', '--all'], { encoding: 'utf8' });
assert.equal(retired.status, 2);
assert.match(retired.stderr, /removed.*one node at a time/i);

function lifetimes(log, mode) {
  const failed = mode === 'failed';
  const slots = new Map();
  for (const line of log.split('\n').filter(line => line.startsWith('[process] '))) {
    const e = JSON.parse(line.slice(10));
    const list = slots.get(e.processId) ?? [];
    slots.set(e.processId, list);
    const last = list.at(-1);
    const time = e.observedAtMonotonicMs;
    if (e.event === 'spawn') {
      assert.equal(e.generation, list.length + 1);
      if (last) {
        assert.ok(last.reap, 'spawn before waitpid');
        assert.ok(time - last.reap >= Math.min(80 * 2 ** (last.generation - 1), 320) - 1,
          'restarted before the backoff expired');
      }
      list.push({ generation: e.generation, pid: e.pid, spawn: time });
    } else if (['ready', 'exit', 'reap'].includes(e.event)) {
      assert.equal(last.generation, e.generation);
      assert.equal(last.pid, e.pid);
      assert.ok(!last[e.event] && !last.reap);
      if (e.event === 'ready') assert.ok(!last.exit);
      if (e.event === 'reap') assert.ok(last.exit);
      last[e.event] = time;
    }
  }
  assert.deepEqual([...slots.keys()].sort(), ['d0', 'p0', 'q0']);
  for (const [id, runs] of slots) {
    const expected = failed ? 3 : mode !== 'crash' && id !== 'p0' ? 1 : 2;
    assert.equal(runs.length, expected, id);
    for (const run of runs) {
      assert.ok(run.reap >= run.exit && run.exit >= run.spawn);
      assert.equal(!!run.ready, !failed || (run.generation === 3 && id !== 'q0'));
    }
    console.log(JSON.stringify({ id, mode, runs }));
  }
}

// Freeze the lifecycle writer for one observation. Change only the warning
// in its last published JSON and keep the kernel's separate drain counters.
async function publishThreadWarning(lifecycle, pid) {
  process.kill(pid, 'SIGSTOP');
  const stopped = async () => /^State:\s+T/m.test(await readFile('/proc/' + pid + '/status', 'utf8'));
  for (let n = 0; n < 200 && !await stopped(); ++n) await delay(5);
  assert.ok(await stopped());
  const header = Buffer.alloc(16);
  await lifecycle.read(header, 0, header.length, 0);
  const published = header.readBigUInt64LE();
  const offset = 64 + Number(published % 2n) * (16 + header.readUInt32LE(12));
  assert.ok(published > 0n);
  const slot = Buffer.alloc(16);
  await lifecycle.read(slot, 0, slot.length, offset);
  const json = Buffer.alloc(slot.readUInt32LE(8));
  await lifecycle.read(json, 0, json.length, offset + 16);
  const key = '"rotateForThreadStarts":';
  assert.ok(json.includes(key + 'false'));
  await lifecycle.write('true ', offset + 16 + json.indexOf(key) + key.length);
  // Wake a reader that already sampled this buffer. Keep the buffer index.
  header.writeBigUInt64LE(published + 2n);
  await lifecycle.write(header, 0, 8, 0);
}

async function run(mode) {
  const failed = mode === 'failed';
  const warning = mode.startsWith('thread-starts');
  const stuck = mode === 'thread-starts-stuck';
  const dir = await mkdtemp(join(tmpdir(), 'cow-supervise-'));
  const bin = join(dir, 'child');
  const config = join(dir, 'node.json');
  const manifest = join(dir, 'workers/manifest.json');
  const listen = createServer().listen(0, '127.0.0.1');
  await once(listen, 'listening');
  const address = '127.0.0.1:' + listen.address().port;
  listen.close();
  await once(listen, 'close');
  let child, closed, lifecycle, paused, log = '';
  try {
    if (failed) {
      await writeFile(bin, `#!/bin/sh
case "$3" in
  *:1|*:2) exit 1 ;;
  q0:3) exit 78 ;;
esac
exec "$COWORKERD_TRACE_PROGRAM" "$@"
`, { mode: 0o755 });
    } else if (warning) {
      // Retain a handle before the kernel maps and closes its descriptor.
      await writeFile(bin, `#!/bin/sh
set -e
if [ "$3" = p0:1 ]; then
  dir=$(dirname "$(readlink -f "$0")")
  ln -s "/proc/$$/fd/$COWORKERD_LIFECYCLE_FD" "$dir/lifecycle"
  n=0
  while [ ! -e "$dir/opened" ]; do
    n=$((n + 1))
    [ "$n" -le 600 ] || exit 1
    sleep 0.01
  done
fi
exec "$COWORKERD_TRACE_PROGRAM" "$@"
`, { mode: 0o755 });
    } else if (mode === 'cpu') {
      // Forward the real event stream and keep a copy of one dispatched
      // invocation. Only the watchdog's report of failed termination is synthetic.
      await writeFile(bin, `#!/bin/sh
set -e
if [ "$3" = p0:1 ]; then
  dir=$(dirname "$(readlink -f "$0")")
  mkfifo "$dir/events"
  tee "$dir/rows" <"$dir/events" >&3 &
  exec 3>"$dir/events"
fi
exec "$COWORKERD_TRACE_PROGRAM" "$@"
`, { mode: 0o755 });
    } else {
      await copyFile(kernel, bin);
    }
    const workerId = 'test';
    const source = warning ? `
      let calls = 0;
      export default { async fetch(r) {
        if (new URL(r.url).pathname !== '/long') return new Response("alive");
        console.log("admitted-long", ++calls);
        await scheduler.wait(33000);
        return new Response("done:" + calls);
      } };` : 'export default { async fetch(r) { await r.text(); return new Response("alive") } };';
    const version = {versionId: 'v1', mainModule: 'index.js', bindings: [],
      contentHash: createHash('sha256').update(source).digest('hex')};
    await mkdir(join(dir, 'workers/test/v1'), { recursive: true });
    await writeFile(join(dir, 'workers/test/v1/index.js'), source);
    await writeFile(manifest, JSON.stringify({ compatibilityDate: '2026-08-27',
      routes: [{ host: '*', pathPrefix: '/', workerId }],
      workers: [{ workerId, activeVersion: 'v1', versions: [version] }] }));
    await writeFile(config, JSON.stringify({ nodeId: 'test', quarantineProcesses: 1,
      processPool: { count: 1, restartBackoffMs: 80, restartMaxMs: 320 },
      durableObjects: { threadedTestStorage: true, processes: 1 },
      sandbox: { mode: 'off', syscalls: { mode: 'off' } }, management: { allowWithoutToken: true },
      peerListenAddress: '127.0.0.1:0', hostCheck: { intervalMs: 0 } }));
    const env = Object.fromEntries(Object.entries(process.env).filter(([k]) => !/^(COWORKERD_|WORKERD_)/.test(k)));
    if (warning && process.env.COWORKERD_LEASE_TTL_MS) env.COWORKERD_LEASE_TTL_MS = process.env.COWORKERD_LEASE_TTL_MS;
    child = spawn(daemon, [manifest, bin, address, '127.0.0.1:0', '127.0.0.1:0', config],
      { env: { ...env, TMPDIR: dir, COWORKERD_TRACE_PROGRAM: kernel }, stdio: ['ignore', 'pipe', 'pipe'] });
    closed = once(child, 'close');
    for (const stream of [child.stdout, child.stderr]) stream.on('data', chunk => { log += chunk; });
    const request = (path, method = 'GET') => fetch('http://' + address + path, { method, signal: AbortSignal.timeout(2000) });
    const state = async () => (await (await request('/__coworkerd/state')).json()).processes;
    const wait = async check => {
      let last;
      for (const until = performance.now() + 8000; performance.now() < until && child.exitCode === null;) {
        try {
          const { entries } = await state();
          if (entries.length === 3 && entries.every(check)) return entries;
          last = entries.map(({ processId, pid, generation, state, lastReason }) => ({ processId, pid, generation, state, lastReason }));
        } catch (e) { last = e.message; }
        await delay(25);
      }
      assert.fail(JSON.stringify(last) + log.slice(-3500));
    };
    if (warning) {
      for (let n = 0; n < 500 && !lifecycle; ++n) {
        try { lifecycle = await open(join(dir, 'lifecycle'), 'r+'); }
        catch (e) { if (e.code !== 'ENOENT') throw e; }
        if (!lifecycle) await delay(10);
      }
      assert.ok(lifecycle, log.slice(-1500));
      await writeFile(join(dir, 'opened'), '');
    }
    const before = await wait(p => failed ? p.generation === 3 &&
      (p.processId === 'q0' ? p.pid === 0 && p.lastExitCategory === 'configuration' : p.state === 'ready') :
      p.state === 'ready' && p.generation === 1);
    if (warning) {
      const start = performance.now();
      // Use node:http so the optional stuck case can wait over five minutes.
      const pending = new Promise(resolve => {
        const signal = AbortSignal.timeout(stuck ? 320000 : 45000);
        get('http://' + address + '/long', { signal }, response => {
          let text = '';
          response.on('data', chunk => { text += chunk; });
          response.on('end', () => resolve({ status: response.statusCode, text }));
        }).on('error', e => resolve({ error: e.message }));
      });
      const stack = (await readdir(dir)).find(name => name.startsWith('coworkerd-durable-test-'));
      const workerLog = () => readFile(join(dir, stack, 'logs/workerd.log'), 'utf8');
      for (let n = 0; n < 400 && !(await workerLog()).includes('admitted-long'); ++n) await delay(20);
      assert.match(await workerLog(), /admitted-long/);
      const slots = await wait(p => p.processId !== 'p0' ||
        (p.inFlight === 1 && p.lifecycle?.rotateForThreadStarts === false));
      const active = slots.find(p => p.processId === 'p0');
      paused = active.pid;
      await publishThreadWarning(lifecycle, paused);
      await wait(p => p.processId !== 'p0' || (p.state === 'draining' && p.lastReason === 'thread-starts'));
      if (!stuck) {
        process.kill(paused, 'SIGCONT');
        paused = undefined;
      }
      assert.equal((await request('/__coworkerd/ready')).status, 503);
      const refused = await request('/');
      assert.equal(refused.status, 503);
      const draining = (await state()).entries.find(p => p.processId === 'p0');
      assert.equal(draining.pid, active.pid);
      const extraDispatches = draining.dispatchedCount - active.dispatchedCount;
      assert.equal(extraDispatches, 0);
      const result = await pending;
      const elapsedMs = Math.round(performance.now() - start);
      console.log(JSON.stringify({ mode, result, elapsedMs, refused: refused.status, extraDispatches }));
      if (stuck) {
        assert.equal(result.status, 503);
        assert.equal(JSON.parse(result.text).code, 'RESULT_UNCERTAIN');
        paused = undefined;
        const kill = (await state()).recentKills[0];
        assert.equal(kill.reason, 'thread-starts: drain timeout');
        assert.ok(kill.stuckDurationMs >= 305000 && kill.stuckDurationMs < 310000);
        console.log(JSON.stringify({ reason: kill.reason, drainMs: kill.stuckDurationMs }));
      } else {
        assert.deepEqual(result, { status: 200, text: 'done:1' });
        assert.ok(elapsedMs >= 33000);
      }
      const after = await wait(p => p.state === 'ready' && (p.processId === 'p0'
        ? p.generation === 2 && p.lastReason === (stuck ? 'thread-starts: drain timeout' : 'thread-starts')
        : p.pid === before.find(row => row.processId === p.processId).pid));
      assert.equal(after.find(p => p.processId === 'p0').dispatchedCount, 0);
      assert.equal((await workerLog()).match(/admitted-long/g).length, 1);
      assert.equal((await request('/__coworkerd/ready')).status, 200);
      assert.equal(await (await request('/')).text(), 'alive');
    } else if (mode === 'cpu') {
      assert.equal(await (await request('/')).text(), 'alive');
      let call;
      for (let i = 0; i < 100 && !call; ++i) {
        const lines = (await readFile(join(dir, 'rows'), 'utf8')).split('\n').slice(0, -1);
        call = lines.map(line => JSON.parse(line)).find(row => row.event === 'completed');
        if (!call) await delay(20);
      }
      assert.ok(call && call.cpuLimitMs > 0);
      const evidence = { ...call, event: 'culprit', cpuUsedNs: call.cpuLimitMs * 1e6 };
      // Readiness may deliver only a prefix. Until the newline arrives there
      // must be no rejected row, premature recovery or lost evidence.
      const record = Buffer.from(JSON.stringify(evidence) + '\n');
      const split = Math.floor(record.length / 2);
      await writeFile(join(dir, 'events'), record.subarray(0, split));
      await wait(p => p.processId !== 'p0' || (p.generation === 1 && p.state === 'ready' &&
        p.limitEvents.pendingBytes === split && p.limitEvents.rejectedRows === 0));
      await writeFile(join(dir, 'events'), record.subarray(split));
      await wait(p => p.state === 'ready' && (p.processId === 'p0'
        ? p.generation === 2 && p.lastReason === 'cpu-culprit'
        : p.pid === before.find(row => row.processId === p.processId).pid));
      const after = await state();
      assert.equal(after.recentKills[0].culprit.invocationId, call.invocationId);
      assert.equal(after.workerCpuStats.find(w => w.workerId === call.workerId).culpritCount, 1);
      assert.equal(await (await request('/')).text(), 'alive');
      assert.ok((await state()).quarantineDispatches > after.quarantineDispatches);
    } else if (failed) {
      await delay(600);
      assert.equal(await (await request('/')).text(), 'alive');
      assert.ok((await state()).entries.every(p => p.restartCount === 2));
      // An in-place change to the retained script cannot be recovered by
      // reopening the pathname. Leave that slot unavailable and explain why.
      await writeFile(bin, '#!/bin/sh\nexit 77\n');
      process.kill(before.find(p => p.processId === 'd0').pid, 'SIGKILL');
      await wait(p => p.processId !== 'd0' || (p.pid === 0 && p.lastExitCategory === 'configuration' &&
        p.lastReason.includes('restart the node')));
      await delay(400);
      assert.equal(await (await request('/')).text(), 'alive');
    } else {
      for (const [path, method] of [['rotate?all=1', 'POST'], ['rotation?requests=1', 'GET']]) {
        const response = await request('/__coworkerd/' + path, method);
        assert.equal(response.status, 410);
        assert.equal((await response.json()).code, 'ROTATION_REMOVED');
      }
      assert.equal((await state()).rotation, undefined);
      await copyFile('/bin/false', bin + '.new');
      await rename(bin + '.new', bin);
      await delay(1200);
      const unchanged = await state();
      assert.deepEqual(unchanged.entries.map(p => p.pid), before.map(p => p.pid));
      for (const victim of before) {
        process.kill(victim.pid, 'SIGKILL');
        if (victim.processId !== 'p0') assert.equal(await (await request('/')).text(), 'alive');
        const after = await wait(p => p.state === 'ready' && (p.processId !== victim.processId || p.generation === 2));
        const current = after.find(p => p.processId === victim.processId);
        assert.equal(current.restartCount, 1);
        assert.equal(current.exitCount, 1);
        assert.equal(current.lastExitedGeneration, 1);
        assert.equal(current.binarySha256, victim.binarySha256);
        assert.equal(await (await request('/')).text(), 'alive');
        assert.equal(await readFile('/proc/' + victim.pid + '/status').catch(e => e.code), 'ENOENT');
      }
    }
    if (mode !== 'crash') {
      child.kill('SIGTERM');
    } else {
      // Keep the node draining for longer than the maximum backoff. A
      // quarantine crash at this point must not start another generation.
      const stream = new TransformStream();
      const writer = stream.writable.getWriter();
      const pending = fetch('http://' + address, { method: 'POST', body: stream.readable,
        duplex: 'half', signal: AbortSignal.timeout(10000) }).then(r => r.text()).catch(e => String(e));
      await writer.write(Buffer.from('start'));
      const slots = await wait(p => p.processId !== 'p0' || p.inFlight > 0);
      child.kill('SIGTERM');
      await wait(() => log.includes('[server-drain]'));
      process.kill(slots.find(p => p.processId === 'q0').pid, 'SIGKILL');
      await delay(500);
      await writer.close();
      assert.equal(await pending, 'alive');
    }
    assert.deepEqual(await closed, [0, null]);
    lifetimes(log, mode);
  } finally {
    if (paused) {
      try { process.kill(paused, 'SIGCONT'); } catch (e) { if (e.code !== 'ESRCH') throw e; }
    }
    if (child && child.exitCode === null && child.signalCode === null) {
      child.kill('SIGKILL');
      await closed;
    }
    await lifecycle?.close();
    await rm(dir, { recursive: true, force: true });
  }
}

if (process.argv[5]) {
  assert.ok(['thread-starts', 'thread-starts-stuck'].includes(process.argv[5]));
  await run(process.argv[5]);
} else {
  await run('crash');
  await run('failed');
  await run('cpu');
}
