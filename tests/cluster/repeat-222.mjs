import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdir, mkdtemp, open, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { Cluster } from './cluster.mjs';

const cases = ['websocket-local-close', 'tenant-log-delivery'];
const perCase = 64;
const lanes = 5;

export async function repeatPinnedCases(kernelDirectory, shardArgument) {
  const shard = Number(/^([1-4])\/4$/.exec(shardArgument)?.[1]);
  assert.ok(shard >= 1 && shard <= 4, 'expected one of the four CI shards');
  assert.equal(process.env.GITHUB_RUN_ATTEMPT, '1', 'the campaign counts the original workflow attempt');
  const kernel = resolve(kernelDirectory);
  const expected = fileURLToPath(new URL('./repeat-222-inputs.sha256', import.meta.url));
  const runner = fileURLToPath(new URL('./run.mjs', import.meta.url));
  const directory = resolve('build/cluster-diagnostics', '222-repeat-' + shard);
  await mkdir(directory, { recursive: true });
  const provenance = execFileSync('sha256sum', ['--check', expected], { cwd: kernel, encoding: 'utf8' });
  process.stdout.write(provenance);
  const report = result => console.log('#222-REPEAT ' + JSON.stringify({ shard, ...result }));
  const checkout = execFileSync('git', ['rev-parse', 'HEAD'], { encoding: 'utf8' }).trim();
  report({ type: 'inputs', checkout, referenceArtifact: 15345386608, runId: process.env.GITHUB_RUN_ID,
    runAttempt: Number(process.env.GITHUB_RUN_ATTEMPT), perCase, lanes });

  const controller = new AbortController();
  for (const signal of ['SIGINT', 'SIGTERM']) {
    process.once(signal, () => controller.abort(new Error(signal)));
  }
  const image = new Cluster(await mkdtemp(join(tmpdir(), 'coworkerd-222-image-')), kernel, controller.signal, {
    binariesDirectory: kernel,
  });
  const trials = Array.from({ length: perCase }, (_, index) =>
    cases.map(testCase => ({ testCase, number: (shard - 1) * perCase + index + 1 }))).flat();
  const outcomes = [];
  let cursor = 0;

  async function runTrial(trial) {
    const logPath = join(directory, `${trial.testCase}-${trial.number}.log`);
    const file = await open(logPath, 'wx');
    const started = performance.now();
    let code;
    let signal;
    try {
      const child = spawn(process.execPath, [runner, kernel, trial.testCase], {
        env: { ...process.env, COWORKERD_CLUSTER_RELEASE_IMAGE: image.image },
        stdio: ['ignore', file.fd, file.fd],
        signal: controller.signal,
      });
      [code, signal] = await once(child, 'close');
    } catch (error) {
      await file.writeFile(String(error.stack ?? error));
    } finally {
      await file.close();
    }
    const output = await readFile(logPath, 'utf8');
    const ran = output.split('\n').includes(`RUN ${trial.testCase}`);
    const passed = code === 0 && ran && output.split('\n').some(line => line.startsWith(`PASS ${trial.testCase} (`));
    const result = passed ? 'pass' : ran ? 'fail' : 'setup-fail';
    const outcome = { ...trial, result, exit: code ?? null, signal: signal ?? null, elapsedMs: Math.round(performance.now() - started) };
    outcomes.push(outcome);
    report({ type: 'trial', ...outcome });
    if (!passed) console.error(output);
  }

  try {
    await image.prepareImage();
    image.built = true;
    const workers = Array.from({ length: lanes }, async (_, lane) => {
      await delay(lane * 1500);
      while (cursor < trials.length && !controller.signal.aborted) {
        await runTrial(trials[cursor++]);
      }
    });
    await Promise.allSettled(workers).then(settled => {
      for (const work of settled) {
        if (work.status === 'rejected') console.error(work.reason);
      }
    });
    for (const testCase of cases) {
      const results = outcomes.filter(outcome => outcome.testCase === testCase);
      report({ type: 'summary', testCase, scheduled: perCase, passed: results.filter(row => row.result === 'pass').length,
        failed: results.filter(row => row.result === 'fail').length,
        setupFailed: results.filter(row => row.result === 'setup-fail').length });
    }
    return outcomes.length === trials.length && outcomes.every(trial => trial.result === 'pass') ? 0 : 1;
  } finally {
    await image.close();
  }
}
