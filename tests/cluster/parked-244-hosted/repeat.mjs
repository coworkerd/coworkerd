import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { createHash } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, open, readFile, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath, pathToFileURL } from 'node:url';

const [source, input, output, shardArg] = process.argv.slice(2);
const shard = Number(shardArg);
assert.ok(Number.isInteger(shard) && shard >= 1 && shard <= 4);
assert.equal(process.env.GITHUB_RUN_ATTEMPT, '1', 'first workflow attempt only');
const product = resolve(source);
const kernel = resolve(input);
const evidence = resolve(output);
const reference = JSON.parse(await readFile(new URL('./inputs.json', import.meta.url), 'utf8'));
const git = (...args) => execFileSync('git', ['-C', product, ...args], { encoding: 'utf8' }).trim();
assert.equal(git('rev-parse', 'HEAD'), reference.product);
assert.equal(git('rev-parse', 'HEAD^{tree}'), reference.tree);
assert.equal(JSON.parse(await readFile(join(product, 'kernel/artifacts.json'), 'utf8')).workerdCommit, reference.workerd);
execFileSync('sha256sum', ['--check', fileURLToPath(new URL('./components.sha256', import.meta.url))],
  { cwd: kernel, stdio: 'inherit' });

const testCase = 'websocket-parked-lifecycle';
const perShard = 64;
const lanes = 2;
const report = row => console.log('#244-REPEAT ' + JSON.stringify({ shard, ...row }));
await mkdir(evidence, { recursive: true });
report({ type: 'inputs', ...reference, run: Number(process.env.GITHUB_RUN_ID), attempt: 1, perShard, lanes });

const controller = new AbortController();
for (const signal of ['SIGINT', 'SIGTERM']) {
  process.once(signal, () => controller.abort(new Error(signal)));
}
const { Cluster } = await import(pathToFileURL(join(product, 'tests/cluster/cluster.mjs')));
const image = new Cluster(await mkdtemp(join(tmpdir(), 'coworkerd-244-image-')), kernel, controller.signal,
  { binariesDirectory: kernel, productRoot: product });
const runner = join(product, 'tests/cluster/run.mjs');
const outcomes = [];

async function runTrial(number) {
  const file = join(evidence, `trial-${number}.log`);
  const receipt = await open(file, 'wx');
  const started = performance.now();
  let code = null, signal = null, timedOut = false, bound, kill;
  try {
    const child = spawn(process.execPath, [runner, kernel, testCase], {
      cwd: product,
      env: { ...process.env, COWORKERD_CLUSTER_RELEASE_IMAGE: image.image },
      stdio: ['ignore', receipt.fd, receipt.fd],
    });
    const terminate = () => {
      child.kill('SIGTERM');
      kill = setTimeout(() => child.kill('SIGKILL'), 20000);
    };
    controller.signal.addEventListener('abort', terminate, { once: true });
    bound = setTimeout(() => { timedOut = true; terminate(); }, 180000);
    try {
      [code, signal] = await once(child, 'close');
    } finally {
      controller.signal.removeEventListener('abort', terminate);
    }
  } catch (error) {
    await receipt.writeFile(String(error.stack ?? error));
  } finally {
    clearTimeout(bound);
    clearTimeout(kill);
    await receipt.close();
  }
  const body = await readFile(file, 'utf8');
  const lines = body.split('\n');
  const project = /^Preparing coworkerd:(coworkerd-test-[0-9a-f]+)$/m.exec(body)?.[1] ?? null;
  const ran = lines.includes(`RUN ${testCase}`);
  const passed = lines.filter(line => line.startsWith(`PASS ${testCase} (`)).length === 1;
  const failed = lines.includes(`FAIL ${testCase}`);
  const result = !timedOut && code === 0 && project && ran && passed && lines.includes('1 executed, 0 failed')
    ? 'pass' : !timedOut && ran && failed ? 'fail' : 'environment-fail';
  const outcome = { type: 'trial', attempt: 1, testCase, number, project, result, ran, exit: code,
    signal, timedOut, elapsedMs: Math.round(performance.now() - started),
    logSha256: createHash('sha256').update(body).digest('hex') };
  outcomes.push(outcome);
  report(outcome);
  if (result !== 'pass') console.error(body);
}

try {
  await image.prepareImage();
  image.built = true;
  // Reuse only the immutable image. The normal runner creates and removes a fresh Compose project for each trial.
  let next = (shard - 1) * perShard + 1;
  const last = shard * perShard;
  const jobs = await Promise.allSettled(Array.from({ length: lanes }, async (_, lane) => {
    await delay(lane * 4000);
    while (next <= last && !controller.signal.aborted) await runTrial(next++);
  }));
  for (const job of jobs) if (job.status === 'rejected') console.error(job.reason);
} finally {
  const summary = { type: 'summary', run: Number(process.env.GITHUB_RUN_ID), attempt: 1,
    passed: outcomes.filter(row => row.result === 'pass').length,
    failed: outcomes.filter(row => row.result === 'fail').length,
    environmentFailed: outcomes.filter(row => row.result === 'environment-fail').length,
    missing: perShard - outcomes.length };
  report(summary);
  await writeFile(join(evidence, 'result.json'), JSON.stringify({ shard, reference, summary, outcomes }, null, 2) + '\n');
  await image.close();
  if (summary.passed !== perShard) process.exitCode = 1;
}
