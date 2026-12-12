import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { existsSync } from 'node:fs';
import { mkdir, mkdtemp, readdir, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { adapt, RECORDED_RESULT_GRACE_MS } from '../adapter.mjs';

const worker = 'export default { fetch: () => new Response("ready") };\n';
const config = 'name = "test-worker"\nmain = "index.js"\ncompatibility_date = "2026-01-01"\n';

// Runs body(directory) with these environment entries (or those entries(directory) gives), and TMPDIR set to a fresh
// directory: Wrangler's update check keeps its last answer for an hour in the temporary directory, which would hide a
// request.
async function isolated(entries, body) {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-wrangler-env-'));
  const saved = new Map();
  try {
    await mkdir(join(directory, 'tmp'));
    const given = typeof entries === 'function' ? entries(directory) : entries;
    for (const [name, value] of Object.entries({ ...given, TMPDIR: join(directory, 'tmp') })) {
      saved.set(name, process.env[name]);
      process.env[name] = value;
    }
    return await body(directory);
  } finally {
    for (const [name, value] of saved) if (value === undefined) delete process.env[name]; else process.env[name] = value;
    await rm(directory, { recursive: true, force: true });
  }
}

// A registry that accepts connections and never answers. Wrangler's update check finds its registry through the
// npm_registry variable (the npm configuration it reads, which the environment overrides). It reads what it is sent,
// so it sees a connection close.
async function silentRegistry() {
  const sockets = new Set();
  const server = createServer(socket => {
    sockets.add(socket);
    socket.on('error', () => {});
    socket.on('close', () => sockets.delete(socket));
    socket.resume();
    server.connections += 1;
  });
  server.connections = 0;
  server.open = sockets;
  await new Promise(done => server.listen(0, '127.0.0.1', done));
  server.url = `http://127.0.0.1:${server.address().port}/`;
  return server;
}

// The address of a port nothing listens on: a registry that refuses connections.
async function refusingRegistry() {
  const server = createServer();
  await new Promise(done => server.listen(0, '127.0.0.1', done));
  const { port } = server.address();
  await new Promise(done => server.close(done));
  return `http://127.0.0.1:${port}/`;
}

async function project(directory, name, { source = worker, extra = '' } = {}) {
  const root = join(directory, name);
  await mkdir(root, { recursive: true });
  await writeFile(join(root, 'wrangler.toml'), config + extra);
  await writeFile(join(root, 'index.js'), source);
  return root;
}

// A stand-in for a project's own Wrangler: it writes the build output, then runs body, which can append entries to
// the output file it is given with record(type).
async function standIn(root, body) {
  const wrangler = join(root, 'node_modules', 'wrangler');
  await mkdir(join(wrangler, 'bin'), { recursive: true });
  await writeFile(join(wrangler, 'package.json'), JSON.stringify({ name: 'wrangler', version: '0.0.0', bin: { wrangler: 'bin/wrangler.mjs' } }));
  await writeFile(join(wrangler, 'bin', 'wrangler.mjs'), `import { spawn } from "node:child_process";
import { appendFileSync, existsSync, mkdirSync, writeFileSync } from "node:fs";
const outdir = process.argv[process.argv.indexOf("--outdir") + 1];
mkdirSync(outdir, { recursive: true });
writeFileSync(outdir + "/index.js", ${JSON.stringify(worker)});
const record = type => appendFileSync(process.env.WRANGLER_OUTPUT_FILE_PATH,
  JSON.stringify({ version: 1, type, timestamp: new Date().toISOString() }) + "\\n");
${body}
`);
}

// Until the file exists, for at most 30 s.
async function exists(file) {
  for (let i = 0; !existsSync(file); i++) {
    if (i === 600) throw new Error(`no ${file} after 30 s`);
    await delay(50);
  }
}

// Whether the promise has settled, as a value that can be read at any time.
function watched(promise) {
  const state = { now: 'pending' };
  promise.then(() => { state.now = 'returned'; }, () => { state.now = 'failed'; });
  return state;
}

async function tree(directory, prefix = '') {
  const result = {};
  for (const entry of await readdir(join(directory, prefix), { withFileTypes: true })) {
    const name = prefix ? `${prefix}/${entry.name}` : entry.name;
    if (entry.isDirectory()) Object.assign(result, await tree(directory, name));
    else result[name] = await readFile(join(directory, name), 'utf8');
  }
  return result;
}

// What two builds of one project may differ in: their times, their temporary directories, and whether the adapter
// ended Wrangler.
const timing = new Set(['startedAtUnixMs', 'elapsedMs', 'endedAfterRecord']);
const comparable = value => JSON.parse(JSON.stringify(value, (key, item) => timing.has(key) ? undefined : item)
  .replace(/coworkerd-wrangler-[A-Za-z0-9]{6}/g, 'coworkerd-wrangler-XXXXXX')
  .replace(/\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z/g, 'TIME'));

test('a build makes no request to the npm registry: a registry that never answers sees no connection', async () => {
  const registry = await silentRegistry();
  try {
    await isolated({ npm_registry: registry.url }, async directory => {
      const root = await project(directory, 'project');
      const build = adapt({ config: join(root, 'wrangler.toml'), output: join(directory, 'out') });
      try {
        const outcome = await Promise.race([build.then(() => 'returned'), delay(60_000, 'still running after 60 s', { ref: false })]);
        assert.deepEqual({ outcome, connections: registry.connections }, { outcome: 'returned', connections: 0 });
      } finally {
        // A connection held open would keep Wrangler, and so the build, running.
        for (const socket of registry.open) socket.destroy();
        await build.catch(() => {});
      }
    });
  } finally {
    registry.close();
  }
});

test('a field Wrangler does not know: a registry that never answers holds the build no longer than one that refuses connections, and the result is the same', async () => {
  const registry = await silentRegistry();
  try {
    // A caller's own output-file settings receive nothing of the build.
    const refusing = await refusingRegistry();
    await isolated(directory => ({ npm_registry: refusing, WRANGLER_OUTPUT_FILE_PATH: join(directory, 'caller-output.jsonl'),
      WRANGLER_OUTPUT_FILE_DIRECTORY: join(directory, 'caller-output') }), async directory => {
      const callerFile = join(directory, 'caller-output.jsonl'), callerDirectory = join(directory, 'caller-output');
      await mkdir(callerDirectory);
      const root = await project(directory, 'project', { extra: 'unknown_key = {}\n' });
      // This process reads the configuration too, and Wrangler makes its update check once per process: with the
      // refusing registry first, the request of this process is not one the silent registry sees.
      const refused = await adapt({ config: join(root, 'wrangler.toml'), output: join(directory, 'refused') });
      process.env.npm_registry = registry.url;
      const build = adapt({ config: join(root, 'wrangler.toml'), output: join(directory, 'silent') });
      try {
        const outcome = await Promise.race([build.then(() => 'returned'), delay(60_000, 'still running after 60 s', { ref: false })]);
        assert.equal(outcome, 'returned');
        const silent = await build;
        // Wrangler asked the registry, the adapter ended Wrangler after its record, and the connection ended with it.
        assert.ok(registry.connections >= 1, 'Wrangler asks the registry');
        assert.deepEqual([refused.record.build.endedAfterRecord, silent.record.build.endedAfterRecord], [undefined, true]);
        for (let i = 0; registry.open.size && i < 100; i++) await delay(50);
        assert.equal(registry.open.size, 0, 'the connection ends with Wrangler');
        assert.deepEqual(comparable(silent), comparable(refused));
        // The output files, with the adapter's record (adapter.json) read as the record it is.
        const output = async name => {
          const files = await tree(join(directory, name));
          return { ...files, 'adapter.json': JSON.parse(files['adapter.json']) };
        };
        const [silentFiles, refusedFiles] = [await output('silent'), await output('refused')];
        assert.deepEqual(Object.keys(silentFiles).sort(), Object.keys(refusedFiles).sort());
        assert.deepEqual(comparable(silentFiles), comparable(refusedFiles));
        assert.deepEqual([existsSync(callerFile), await readdir(callerDirectory)], [false, []]);
      } finally {
        for (const socket of registry.open) socket.destroy();
        await build.catch(() => {});
      }
    });
  } finally {
    registry.close();
  }
});

test('a Wrangler that does not exit after it records its result is ended after the grace, and the build succeeds', async () => {
  await isolated({}, async directory => {
    const root = await project(directory, 'project');
    await standIn(root, `writeFileSync(${JSON.stringify(join(directory, 'pid'))}, String(process.pid));
record("wrangler-session");
record("deploy");
setInterval(() => {}, 60_000);`);
    const build = adapt({ config: join(root, 'wrangler.toml'), output: join(directory, 'out') });
    let pid;
    try {
      await exists(join(directory, 'pid'));
      pid = Number(await readFile(join(directory, 'pid'), 'utf8'));
      const outcome = await Promise.race([build.then(() => 'returned'), delay(30_000, 'still running after 30 s', { ref: false })]);
      assert.equal(outcome, 'returned');
      const { record } = await build;
      assert.equal(record.build.endedAfterRecord, true);
      assert.ok(record.build.elapsedMs >= RECORDED_RESULT_GRACE_MS, `elapsed ${record.build.elapsedMs} ms`);
      assert.throws(() => process.kill(pid, 0), { code: 'ESRCH' });
      assert.ok(existsSync(join(directory, 'out', 'test-worker', 'v1', 'index.js')));
    } finally {
      // A stand-in left running would keep the build, and this test, running.
      try { if (pid) process.kill(pid, 'SIGKILL'); } catch {}
      await build.catch(() => {});
    }
  });
});

test('a Wrangler that has not recorded its result is never ended: the build waits until it exits', async () => {
  // No entry; a session alone; two sessions, as when a custom build command runs Wrangler too, with a result.
  const variants = { none: '', session: 'record("wrangler-session");',
    nested: 'record("wrangler-session"); record("wrangler-session"); record("deploy");' };
  await isolated({}, async directory => {
    const builds = await Promise.all(Object.entries(variants).map(async ([name, records]) => {
      const root = await project(directory, name), started = join(directory, `${name}.started`), release = join(directory, `${name}.release`);
      await standIn(root, `${records}
writeFileSync(${JSON.stringify(started)}, "");
setInterval(() => { if (existsSync(${JSON.stringify(release)})) process.exit(0); }, 50);`);
      const build = adapt({ config: join(root, 'wrangler.toml'), output: join(directory, `${name}-out`) });
      return { name, build, state: watched(build), started, release };
    }));
    try {
      await Promise.all(builds.map(({ started }) => exists(started)));
      await delay(RECORDED_RESULT_GRACE_MS + 2_000);
      assert.deepEqual(Object.fromEntries(builds.map(({ name, state }) => [name, state.now])),
        Object.fromEntries(builds.map(({ name }) => [name, 'pending'])));
    } finally {
      await Promise.all(builds.map(({ release }) => writeFile(release, '')));
      await Promise.all(builds.map(({ build }) => build.catch(() => {})));
    }
    for (const { build } of builds) assert.equal((await build).record.build.endedAfterRecord, undefined);
  });
});

test('a Wrangler that exits on its own after its record gives the build its exit code, also when its output closes after the grace', async () => {
  await isolated({}, async directory => {
    const root = await project(directory, 'project');
    // It records its result and exits with 1 at once, while a process it started holds its output open past the grace:
    // the build's output closes only after the grace has run out.
    await standIn(root, `record("wrangler-session");
record("deploy");
spawn(process.execPath, ["-e", "setTimeout(() => {}, ${RECORDED_RESULT_GRACE_MS + 4_000})"], { stdio: ["ignore", "inherit", "inherit"] });
process.exit(1);`);
    await assert.rejects(adapt({ config: join(root, 'wrangler.toml'), output: join(directory, 'out') }), /Wrangler build failed/);
  });
});

test('the adapter\'s command line exits when it has printed its result, with a field Wrangler does not know and a registry that never answers', async () => {
  const registry = await silentRegistry();
  try {
    await isolated({ npm_registry: registry.url }, async directory => {
      const root = await project(directory, 'project', { extra: 'unknown_key = {}\n' });
      const child = spawn(process.execPath, [fileURLToPath(new URL('../adapter.mjs', import.meta.url)), join(root, 'wrangler.toml'),
        join(directory, 'out')], { stdio: ['ignore', 'pipe', 'pipe'] });
      let stdout = '', stderr = '';
      child.stdout.on('data', chunk => { stdout += chunk; }); child.stderr.on('data', chunk => { stderr += chunk; });
      const exited = new Promise(done => child.on('close', code => done(code)));
      try {
        const outcome = await Promise.race([exited.then(code => ({ code })), delay(60_000, 'still running after 60 s', { ref: false })]);
        assert.deepEqual(outcome, { code: 0 }, stderr);
        assert.ok(registry.connections >= 1, 'the registry was asked');
        assert.match(stdout, /\n$/);
        const result = JSON.parse(stdout.trim().split('\n').at(-1));
        assert.deepEqual([result.output, result.ignored, result.wranglerSource, typeof result.contentHash],
          [join(directory, 'out'), ['unknown_key'], 'adapter', 'string']);
      } finally {
        child.kill('SIGKILL');
        for (const socket of registry.open) socket.destroy();
        await exited;
      }
    });
  } finally {
    registry.close();
  }
});

test('a build that fails is reported as failing, with and without a recorded failure', async () => {
  await isolated({ npm_registry: await refusingRegistry() }, async directory => {
    // Wrangler itself: it records the failure ("command-failed") and exits with 1.
    const broken = await project(directory, 'broken', { source: 'export default {\n' });
    await assert.rejects(adapt({ config: join(broken, 'wrangler.toml'), output: join(directory, 'broken-out') }), /Wrangler build failed/);
    // A recorded failure is not a result to end Wrangler on: this one exits after the grace.
    const late = await project(directory, 'late');
    await standIn(late, `record("wrangler-session");
record("command-failed");
setTimeout(() => process.exit(1), ${RECORDED_RESULT_GRACE_MS + 1_500});`);
    await assert.rejects(adapt({ config: join(late, 'wrangler.toml'), output: join(directory, 'late-out') }), /Wrangler build failed/);
    const silent = await project(directory, 'silent');
    await standIn(silent, 'process.exit(1);');
    await assert.rejects(adapt({ config: join(silent, 'wrangler.toml'), output: join(directory, 'silent-out') }), /Wrangler build failed/);
  });
});

test('Wrangler, a project\'s own included, runs with metrics and the update check off and its own output file, whatever the caller has set', async () => {
  await isolated(directory => ({ WRANGLER_SEND_METRICS: 'true', WRANGLER_HIDE_BANNER: 'false',
    WRANGLER_OUTPUT_FILE_PATH: join(directory, 'caller-output.jsonl') }), async directory => {
    const callerFile = join(directory, 'caller-output.jsonl');
    const root = await project(directory, 'project');
    // It records the settings it sees and writes a session entry to the output file it is given.
    await standIn(root, `const { WRANGLER_SEND_METRICS, WRANGLER_HIDE_BANNER, WRANGLER_OUTPUT_FILE_PATH } = process.env;
writeFileSync(${JSON.stringify(join(directory, 'environment.json'))}, JSON.stringify({ WRANGLER_SEND_METRICS, WRANGLER_HIDE_BANNER, WRANGLER_OUTPUT_FILE_PATH }));
record("wrangler-session");`);
    await adapt({ config: join(root, 'wrangler.toml'), output: join(directory, 'out') });
    const seen = JSON.parse(await readFile(join(directory, 'environment.json'), 'utf8'));
    assert.deepEqual({ ...seen, WRANGLER_OUTPUT_FILE_PATH: seen.WRANGLER_OUTPUT_FILE_PATH.replace(/coworkerd-wrangler-[A-Za-z0-9]{6}/, 'TEMPORARY') },
      { WRANGLER_SEND_METRICS: 'false', WRANGLER_HIDE_BANNER: 'true', WRANGLER_OUTPUT_FILE_PATH: join(tmpdir(), 'TEMPORARY', 'wrangler-output.jsonl') });
    assert.equal(existsSync(callerFile), false);
  });
});

test('a staged build with Node.js polyfills keeps adapter paths relative without leaking the install path', async () => {
  const adapterRoot = fileURLToPath(new URL('..', import.meta.url));
  await isolated({}, async directory => {
    const root = await project(directory, 'project', {
      source: 'import os from "node:os";\nexport default { fetch: () => new Response(os.platform()) };\n',
    });
    await writeFile(join(root, 'wrangler.toml'),
      'name = "test-worker"\nmain = "index.js"\ncompatibility_date = "2024-09-23"\ncompatibility_flags = ["nodejs_compat"]\n');
    const out = join(directory, 'out');
    const { record } = await adapt({ config: join(root, 'wrangler.toml'), output: out });
    assert.equal(record.wranglerSource, 'adapter');
    const bundled = await readFile(join(out, 'test-worker', 'v1', 'index.js'), 'utf8');
    assert.match(bundled, /\.\.\/adapter\/node_modules\/unenv\//);
    assert.equal(bundled.includes(adapterRoot), false);
  });
});

test('terminating the adapter with SIGTERM stops its Wrangler process and preserves SIGTERM exit status', async () => {
  await isolated({}, async directory => {
    const root = await project(directory, 'project');
    const pidFile = join(directory, 'wrangler.pid');
    await standIn(root, `writeFileSync(${JSON.stringify(pidFile)}, String(process.pid));
setInterval(() => {}, 60_000);`);
    const child = spawn(process.execPath, [fileURLToPath(new URL('../adapter.mjs', import.meta.url)), join(root, 'wrangler.toml'),
      join(directory, 'out')], { stdio: ['ignore', 'pipe', 'pipe'] });
    const closed = new Promise(done => child.on('close', (code, signal) => done({ code, signal })));
    let wranglerPid;
    try {
      await exists(pidFile);
      wranglerPid = Number(await readFile(pidFile, 'utf8'));
      child.kill('SIGTERM');
      const result = await Promise.race([closed, delay(10_000, 'timed out', { ref: false })]);
      assert.deepEqual(result, { code: null, signal: 'SIGTERM' });
      let alive = true;
      for (let i = 0; i < 40; i++) {
        try { process.kill(wranglerPid, 0); } catch (error) { if (error.code === 'ESRCH') { alive = false; break; } }
        await delay(50);
      }
      assert.equal(alive, false, `Wrangler process ${wranglerPid} remained alive after adapter received SIGTERM`);
    } finally {
      child.kill('SIGKILL');
      try { if (wranglerPid) process.kill(wranglerPid, 'SIGKILL'); } catch {}
      await closed;
    }
  });
});
