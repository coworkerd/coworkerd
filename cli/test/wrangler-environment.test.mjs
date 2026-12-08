import assert from 'node:assert/strict';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { adapt } from '../adapter.mjs';

const worker = 'export default { fetch: () => new Response("ready") };\n';
const config = 'name = "test-worker"\nmain = "index.js"\ncompatibility_date = "2026-01-01"\n';

// Runs body(directory) with these environment entries, and TMPDIR set to a fresh directory: Wrangler's update check
// keeps its last answer for an hour in the temporary directory, which would hide a request.
async function isolated(entries, body) {
  const directory = await mkdtemp(join(tmpdir(), 'coworkerd-wrangler-env-'));
  const saved = new Map();
  try {
    await mkdir(join(directory, 'tmp'));
    for (const [name, value] of Object.entries({ ...entries, TMPDIR: join(directory, 'tmp') })) {
      saved.set(name, process.env[name]);
      process.env[name] = value;
    }
    return await body(directory);
  } finally {
    for (const [name, value] of saved) if (value === undefined) delete process.env[name]; else process.env[name] = value;
    await rm(directory, { recursive: true, force: true });
  }
}

test('a build makes no request to the npm registry: a registry that never answers sees no connection', async () => {
  // Accepts connections and never answers. Wrangler's update check finds its registry through the npm_registry
  // variable (the npm configuration it reads, which the environment overrides).
  const sockets = new Set();
  let connections = 0;
  const registry = createServer(socket => { connections += 1; sockets.add(socket); });
  await new Promise(done => registry.listen(0, '127.0.0.1', done));
  try {
    await isolated({ npm_registry: `http://127.0.0.1:${registry.address().port}/` }, async directory => {
      const project = join(directory, 'project');
      await mkdir(project);
      await writeFile(join(project, 'wrangler.toml'), config);
      await writeFile(join(project, 'index.js'), worker);
      const build = adapt({ config: join(project, 'wrangler.toml'), output: join(directory, 'out') });
      try {
        const outcome = await Promise.race([build.then(() => 'returned'), delay(60_000, 'still running after 60 s', { ref: false })]);
        assert.deepEqual({ outcome, connections }, { outcome: 'returned', connections: 0 });
      } finally {
        // A connection held open would keep Wrangler, and so the build, running.
        for (const socket of sockets) socket.destroy();
        await build.catch(() => {});
      }
    });
  } finally {
    registry.close();
  }
});

test('Wrangler, a project\'s own included, runs with metrics and the update check off whatever the caller has set', async () => {
  await isolated({ WRANGLER_SEND_METRICS: 'true', WRANGLER_HIDE_BANNER: 'false' }, async directory => {
    const project = join(directory, 'project'), wrangler = join(project, 'node_modules', 'wrangler');
    await mkdir(join(wrangler, 'bin'), { recursive: true });
    await writeFile(join(project, 'wrangler.toml'), config);
    await writeFile(join(project, 'index.js'), worker);
    // A stand-in for the project's own Wrangler: it records the two settings and writes the build output.
    await writeFile(join(wrangler, 'package.json'), JSON.stringify({ name: 'wrangler', version: '0.0.0', bin: { wrangler: 'bin/wrangler.mjs' } }));
    await writeFile(join(wrangler, 'bin', 'wrangler.mjs'), `import { mkdirSync, writeFileSync } from "node:fs";
const outdir = process.argv[process.argv.indexOf("--outdir") + 1];
mkdirSync(outdir, { recursive: true });
writeFileSync(outdir + "/index.js", ${JSON.stringify(worker)});
const { WRANGLER_SEND_METRICS, WRANGLER_HIDE_BANNER } = process.env;
writeFileSync(${JSON.stringify(join(directory, 'environment.json'))}, JSON.stringify({ WRANGLER_SEND_METRICS, WRANGLER_HIDE_BANNER }));
`);
    await adapt({ config: join(project, 'wrangler.toml'), output: join(directory, 'out') });
    assert.deepEqual(JSON.parse(await readFile(join(directory, 'environment.json'), 'utf8')),
      { WRANGLER_SEND_METRICS: 'false', WRANGLER_HIDE_BANNER: 'true' });
  });
});
