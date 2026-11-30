import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { appendFileSync } from 'node:fs';
import { mkdir, mkdtemp, open, readFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { pathToFileURL } from 'node:url';

const shard = Number(process.env.SHARD);
const attempt = Number(process.env.GITHUB_RUN_ATTEMPT);
assert.ok([1, 2, 3, 4].includes(shard));
assert.equal(attempt, 1);
const perShard = 64;
const lanes = 5;
const caseName = 'forwarding-loop-http-drain';
const root = process.cwd();
const kernel = resolve('build');
const reports = resolve('reports');
const driver = join(root, 'tests/cluster/run.mjs');
const { Cluster } = await import(pathToFileURL(join(root, 'tests/cluster/cluster.mjs')));
await mkdir(join(reports, 'trials'), { recursive: true });

function report(event) {
  const line = JSON.stringify({ shard, attempt, ...event });
  appendFileSync(join(reports, 'trials.ndjson'), line + '\n');
  console.log('#233-REPEAT ' + line);
}

const controller = new AbortController();
for (const signal of ['SIGTERM', 'SIGINT']) {
  process.once(signal, () => controller.abort(new Error(signal)));
}
const image = new Cluster(await mkdtemp(join(tmpdir(), 'coworkerd-233-image-')), kernel, controller.signal, {
  binariesDirectory: kernel,
});
// Allocate each number to exactly one first-try invocation and its private log.
const numbers = Array.from({ length: perShard }, (_, index) => (shard - 1) * perShard + index + 1);
let next = 0;
const outcomes = [];

async function trial(number) {
  const path = join(reports, 'trials', `${number}.log`);
  const file = await open(path, 'wx');
  let code;
  let signal;
  try {
    const child = spawn(process.execPath, [driver, kernel, caseName], {
      env: { ...process.env, COWORKERD_CLUSTER_RELEASE_IMAGE: image.image },
      stdio: ['ignore', file.fd, file.fd], signal: controller.signal,
    });
    [code, signal] = await once(child, 'close');
  } catch (error) {
    await file.writeFile(String(error.stack ?? error) + '\n');
  } finally {
    await file.close();
  }
  const output = await readFile(path, 'utf8');
  const starts = [...output.matchAll(/^Starting Compose project (coworkerd-test-[0-9a-f]{12})$/gm)];
  const project = starts.at(0)?.[1] ?? null;
  const lines = output.split('\n');
  const ran = lines.filter(line => line === `RUN ${caseName}`).length;
  const passes = lines.filter(line => line.startsWith(`PASS ${caseName} (`)).length;
  const drains = lines.filter(line => line.startsWith('  forward-drain '));
  let drain;
  if (drains.length === 1) {
    try {
      drain = JSON.parse(drains[0].slice('  forward-drain '.length));
    } catch (error) {
      console.error(`Trial ${number} drain record is invalid`, error.message);
    }
  }
  const clean = drain && drain.loop === '0' && drain.start?.ingress === 1 && drain.exitCode === 0
    && ['drained', 'waited'].includes(drain.outcome) && drain.deadline === null
    && drain.cutIngress === 0 && drain.killedCalls === 0 && drain.killedProcesses === 0;
  const passed = code === 0 && ran === 1 && passes === 1 && starts.length === 1 && clean;
  const result = passed ? 'pass' : ran ? 'fail' : 'setup-fail';
  outcomes.push(result);
  report({ type: 'trial', number, result, project, exit: code ?? null, signal: signal ?? null,
    log: `trials/${number}.log` });
}

try {
  report({ type: 'plan', case: caseName, count: perShard, lanes, first: numbers[0], last: numbers.at(-1) });
  await image.prepareImage();
  image.built = true;
  const workers = Array.from({ length: lanes }, async (_, lane) => {
    await delay(lane * 1500, undefined, { signal: controller.signal });
    while (next < numbers.length && !controller.signal.aborted) {
      const number = numbers[next++];
      await trial(number);
    }
  });
  for (const worker of await Promise.allSettled(workers)) {
    if (worker.status === 'rejected') console.error(worker.reason);
  }
  const passed = outcomes.filter(result => result === 'pass').length;
  report({ type: 'summary', scheduled: perShard, passed,
    failed: outcomes.filter(result => result === 'fail').length,
    setupFailed: outcomes.filter(result => result === 'setup-fail').length,
    missing: perShard - outcomes.length });
  if (passed !== perShard) process.exitCode = 1;
} finally {
  await image.close();
}
