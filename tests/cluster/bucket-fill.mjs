// Fills an object store with the names of the 0.7 bucket format and reports where it stops being usable, for
// the two layouts of a database's files, on the bundled SeaweedFS and on RustFS. See the README's "Bucket fill".
import { spawn } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { mkdir, rename, writeFile } from 'node:fs/promises';
import { cpus, platform, release, totalmem } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { clientImage, rustfsImage, seaweedImage } from './storage/topology.mjs';

export const seriesSettings = {
  databases: { sizes: [100_000, 1_000_000, 3_000_000], unit: 'database', objects: n => 6 * n,
    steps: { create: 'Create one database', list: 'List one database', delete: 'Delete one database',
      objectsPage: 'First page of objects/' } },
  tenants: { sizes: [1_000_000, 3_000_000], unit: 'tenant', objects: n => 3 * n + Math.floor(n / 10),
    steps: { get: 'GET by name', page: 'Page of 1,000 flat entries', delete: 'Delete one tenant' } },
};

// Point 3 of the issue: a step that takes more than ten times its time at the first size stops the series.
export function slowSteps(first, current, factor = 10) {
  return Object.keys(first ?? {}).filter(name => first[name] && current?.[name] &&
    current[name].median > factor * first[name].median);
}

const units = { b: 1, kb: 1e3, kib: 1024, mb: 1e6, mib: 1024 ** 2, gb: 1e9, gib: 1024 ** 3, tb: 1e12, tib: 1024 ** 4 };

// The first figure of `stats --format {{.MemUsage}}`: "1.2GiB / 15.6GiB" (Docker) or "1.2GB / 10.4GB" (Podman).
export function parseMemory(text) {
  const match = text.trim().match(/^([\d.]+)\s*([kmgt]?i?b)\b/i);
  if (!match) throw new Error(`unrecognised memory figure: ${text.trim()}`);
  return Math.round(Number(match[1]) * units[match[2].toLowerCase()]);
}

// The helper prints the POSIX lines of `df -k` and `df -i` for the store's directory, then its file system type.
export function parseDisk(text) {
  const [blocks, inodes, type] = text.trim().split('\n').map(line => line.trim());
  const fields = line => line.split(/\s+/);
  const [, totalKiB, usedKiB, freeKiB] = fields(blocks).map(Number);
  const [, totalInodes, usedInodes, freeInodes] = fields(inodes).map(Number);
  const disk = { type, totalBytes: totalKiB * 1024, usedBytes: usedKiB * 1024, freeBytes: freeKiB * 1024,
    totalInodes, usedInodes, freeInodes };
  if (Object.values(disk).some(value => Number.isNaN(value))) throw new Error(`unrecognised df output: ${text}`);
  return disk;
}

export const diskReserve = { bytes: 2 * 1024 ** 3, inodes: 200_000 };

// How many more units fit on the store's file system, judged from what the units written so far took. A run
// keeps a reserve, so that a full disk stops the series as the runner's limit rather than as a store failure;
// below the reserve nothing fits, also before the first unit.
export function unitsThatFit(disk, baseline, filled, reserve = diskReserve) {
  const room = name => {
    const [free, used, start] = name === 'bytes' ? [disk.freeBytes, disk.usedBytes, baseline.usedBytes]
      : [disk.freeInodes, disk.usedInodes, baseline.usedInodes];
    if (name === 'inodes' && !disk.totalInodes) return Infinity;
    if (free < reserve[name]) return 0;
    const perUnit = filled ? (used - start) / filled : 0;
    return perUnit > 0 ? Math.floor((free - reserve[name]) / (perUnit * 1.25)) : Infinity;
  };
  return Math.min(room('bytes'), room('inodes'));
}

// The next chunk: at most `chunk` units, and no more than fit on the disk or, at the last chunk's pace with a
// fifth to spare, in the time left. Before any chunk has shown the pace and the bytes per unit, at most
// `firstChunk`. `stop` names the limit that cut it short.
export function planChunk({ filled, target, chunk, room = Infinity, secondsLeft = Infinity, lastChunk,
  firstChunk = 1000 }) {
  const paced = lastChunk && lastChunk.to > lastChunk.from;
  let count = Math.min(chunk, target - filled, paced ? Infinity : firstChunk), stop;
  if (room < count) [count, stop] = [room, 'disk'];
  if (secondsLeft <= 0) [count, stop] = [0, 'time'];
  else if (paced && Number.isFinite(secondsLeft)) {
    const secondsPerUnit = lastChunk.seconds / (lastChunk.to - lastChunk.from);
    const left = Math.floor(secondsLeft / (secondsPerUnit * 1.2));
    if (left < count) [count, stop] = [left, 'time'];
  }
  return { count, stop };
}

const listed = (items, most = 5) => items.slice(0, most).join('; ') +
  (items.length > most ? `; and ${items.length - most} more` : '');

// Fills to each size in chunks, measures it, and stops at the first size where the store refused a request,
// answered wrongly or took ten times as long as at the first size, or where the disk or the time ran out. Every
// reason found is kept. `client(action, options)` runs a command of the client, `usage()` measures the store and
// `save()` writes the report, which happens after every chunk before anything else is measured.
export async function runSeries({ report, settings, sizes, chunk, concurrency, samples, pages, deadline, deadlineText,
  client, usage, save, clock = Date.now, log = () => {} }) {
  const { series, layout } = report;
  const unit = settings.unit;
  const timeUp = `the time budget of ${deadlineText} minutes ran out`;
  let filled = 0, first;
  for (const target of sizes) {
    const step = { size: target, written: 0, fillSeconds: 0, retries: 0, chunks: 0 };
    const reasons = [];
    while (filled < target && !reasons.length) {
      const plan = planChunk({ filled, target, chunk, lastChunk: report.lastChunk,
        room: unitsThatFit((await usage()).disk, report.baseline.disk, filled),
        secondsLeft: deadline ? (deadline - clock()) / 1000 : Infinity });
      if (plan.stop === 'disk') {
        reasons.push('the store\'s file system is nearly full (the runner\'s disk, not a store failure)');
      }
      if (plan.stop === 'time') reasons.push(timeUp);
      if (!plan.count) break;
      const result = await client('fill', { series, layout, from: filled, to: filled + plan.count, concurrency,
        stopAt: deadline || undefined });
      report.lastChunk = { from: result.from, to: result.to, seconds: result.seconds };
      step.written += result.objects;
      step.fillSeconds += result.seconds;
      step.retries += result.retries;
      step.firstRetry ??= result.firstRetry;
      step.chunks++;
      log(`${unit}s ${result.from}..${result.to}: ${result.objects} objects in ${result.seconds.toFixed(1)} s, ` +
        `${result.retries} retried${result.failure ? `, refused: ${result.failure.error}` : ''}`);
      if (result.failure) {
        const { error, attempts } = result.failure;
        report.stop = { size: filled + result.completed, incomplete: result.incomplete,
          partialObjects: result.partialObjects,
          reasons: [`the store refused a write (${error}) at attempt ${attempts}${attempts > 1 ? ' of 6' : ''}`] };
        await save();
        // A refusal on a full file system is the runner's limit; the usage at the stop says which it was.
        report.stop.usage = await usage().catch(failure => ({ error: failure.message }));
        if (report.stop.usage.disk && !unitsThatFit(report.stop.usage.disk, report.baseline.disk, 0)) {
          report.stop.reasons.unshift('the store\'s file system filled (the runner\'s disk, not a store failure)');
        }
        await save();
        return;
      }
      filled = result.to;
      if (result.timeUp) reasons.push(timeUp);
      await save();
    }
    if (!step.written) {
      if (reasons.length) report.stop = { size: filled, reasons };
      await save();
      return;
    }
    step.size = filled;
    step.objects = settings.objects(filled);
    step.usage = await usage();
    const measured = await client('probe', { series, layout, size: filled, samples, pages });
    Object.assign(step, { times: measured.times, wrong: measured.wrong, refused: measured.refused });
    report.steps.push(step);
    first ??= step.times;
    if (measured.refused) reasons.push(`the store refused a timed request (${measured.refused})`);
    if (measured.wrong.length) reasons.push(`the store answered wrongly: ${listed(measured.wrong)}`);
    const slow = slowSteps(first, step.times);
    if (slow.length) {
      reasons.push(`${slow.map(name => settings.steps[name]).join(', ')} took more than ten times as long as at ` +
        'the first size');
    }
    if (reasons.length) report.stop = { size: filled, reasons };
    await save();
    if (reasons.length) return;
  }
}

const number = value => Math.round(value).toLocaleString('en-US');
const ms = value => value === undefined ? '' : value < 10 ? value.toFixed(2) : value < 100 ? value.toFixed(1)
  : number(value);
const size = bytes => bytes >= 1024 ** 3 ? `${(bytes / 1024 ** 3).toFixed(2)} GiB`
  : bytes >= 1024 ** 2 ? `${(bytes / 1024 ** 2).toFixed(1)} MiB` : `${(bytes / 1024).toFixed(1)} KiB`;

export function renderReport(report) {
  const settings = seriesSettings[report.series];
  const names = Object.keys(settings.steps);
  const lines = [
    `# Bucket fill: ${report.store}, ${report.series}${report.series === 'databases' ? `, ${report.layout}` : ''}`,
    '',
    `- Store image: \`${report.image}\``,
    `- Command: \`${report.command}\``,
    `- Started ${report.started}${report.finished ? `, finished ${report.finished}` : ''}`,
    `- Machine: ${report.machine.cpus} CPUs (${report.machine.cpuModel}), ${size(report.machine.memoryBytes)} memory, ` +
      `${report.machine.platform}; ${report.machine.engine}`,
    `- Store file system: ${report.baseline ? `${report.baseline.disk.type}, ${size(report.baseline.disk.totalBytes)}, ` +
      `${size(report.baseline.disk.freeBytes)} and ${number(report.baseline.disk.freeInodes)} inodes free at the start`
      : 'not measured'}`,
    `- Fill: ${report.concurrency} requests in flight. Timed steps: one request at a time, up to ${report.samples} ` +
      `samples each and up to ${report.pages} pages of the flat prefix; cells give median / max in milliseconds ` +
      'and the sample count',
    '',
    `| ${settings.unit[0].toUpperCase() + settings.unit.slice(1)}s | Objects | Fill rate (objects/s) | Retried PUTs | ` +
      names.map(name => `${settings.steps[name]} (ms)`).join(' | ') +
      ` | Store memory | Disk used (per ${settings.unit}) | Inodes used (per ${settings.unit}) |`,
    `| ---: | ---: | ---: | ---: | ${names.map(() => '---:').join(' | ')} | ---: | ---: | ---: |`,
  ];
  for (const step of report.steps) {
    const disk = step.usage?.disk && report.baseline?.disk;
    const bytes = disk && step.usage.disk.usedBytes - report.baseline.disk.usedBytes;
    const inodes = disk && step.usage.disk.usedInodes - report.baseline.disk.usedInodes;
    lines.push(`| ${number(step.size)} | ${number(step.objects)} | ${number(step.written / step.fillSeconds)} | ` +
      `${number(step.retries)} | ${names.map(name => step.times?.[name]
        ? `${ms(step.times[name].median)} / ${ms(step.times[name].max)} (${step.times[name].n})` : '').join(' | ')} | ` +
      `${step.usage?.memoryBytes === undefined ? '' : size(step.usage.memoryBytes)} | ` +
      `${disk ? `${size(bytes)} (${size(bytes / step.size)})` : ''} | ` +
      `${disk ? `${number(inodes)} (${(inodes / step.size).toFixed(1)})` : ''} |`);
  }
  const stop = report.stop;
  lines.push('', stop ? `Stopped at ${number(stop.size)} complete ${settings.unit}s` + (stop.incomplete
    ? ` (${number(stop.incomplete)} more incomplete, with ${number(stop.partialObjects)} objects written)` : '') +
    `: ${stop.reasons.join('; ')}.` : report.finished ? 'Completed every size.' : 'Running.');
  return lines.join('\n') + '\n';
}

function engineCommand(engine, args, { env, passStderr = false } = {}) {
  return new Promise((resolvePromise, reject) => {
    const child = spawn(engine, args, { env: { ...process.env, ...env },
      stdio: ['ignore', 'pipe', passStderr ? 'inherit' : 'pipe'] });
    let stdout = '', stderr = '';
    child.stdout.on('data', chunk => { stdout += chunk; });
    child.stderr?.on('data', chunk => { stderr += chunk; });
    child.on('error', reject);
    child.on('close', status => status === 0 ? resolvePromise(stdout)
      : reject(new Error(`${engine} ${args[0]} exited with ${status}: ${stderr.trim().slice(-2000)}`)));
  });
}

async function main() {
  const { values } = parseArgs({ options: {
    store: { type: 'string' }, layout: { type: 'string', default: 'subdirs' }, series: { type: 'string' },
    out: { type: 'string' }, sizes: { type: 'string' }, data: { type: 'string' },
    engine: { type: 'string', default: 'docker' }, concurrency: { type: 'string', default: '64' },
    samples: { type: 'string', default: '20' }, pages: { type: 'string', default: '100' },
    chunk: { type: 'string', default: '50000' }, 'deadline-minutes': { type: 'string' },
    label: { type: 'string', multiple: true, default: [] }, keep: { type: 'boolean', default: false },
  } });
  const settings = seriesSettings[values.series];
  if (!['seaweedfs', 'rustfs'].includes(values.store) || !settings || !values.out ||
      !['subdirs', 'prefixed'].includes(values.layout)) {
    throw new Error('usage: node tests/cluster/bucket-fill.mjs --store seaweedfs|rustfs --series databases|tenants ' +
      '--layout subdirs|prefixed --out DIR [--sizes N,N] [--data DIR|VOLUME] [--engine docker|podman] [--concurrency N] ' +
      '[--samples N] [--pages N] [--chunk N] [--deadline-minutes N] [--label KEY=VALUE] [--keep]');
  }
  const sizes = values.sizes ? values.sizes.split(',').map(Number) : settings.sizes;
  if (!sizes.every((value, index) => Number.isSafeInteger(value) && value > 0 && (!index || value > sizes[index - 1]))) {
    throw new Error('--sizes takes increasing positive integers');
  }
  const [concurrency, samples, pages, chunk] = ['concurrency', 'samples', 'pages', 'chunk'].map(name => {
    const value = Number(values[name]);
    if (!Number.isSafeInteger(value) || value < 1) throw new Error(`--${name} takes a positive integer`);
    return value;
  });
  const started = Date.now();
  const deadline = values['deadline-minutes'] && started + Number(values['deadline-minutes']) * 60_000;
  const out = resolve(values.out);
  await mkdir(out, { recursive: true });
  const engine = values.engine;
  const run = randomBytes(4).toString('hex');
  const name = `bucket-fill-${run}`;
  const labels = ['coworkerd.bucket-fill=' + run, ...values.label].flatMap(label => ['--label', label]);
  const env = { FILL_ACCESS_KEY: randomBytes(10).toString('hex'), FILL_SECRET_KEY: randomBytes(20).toString('hex') };
  const repository = fileURLToPath(new URL('../..', import.meta.url));
  // A name with a slash is a host directory; any other name is an existing volume.
  const data = !values.data ? `${name}-data` : values.data.includes('/') ? resolve(values.data) : values.data;
  const image = values.store === 'rustfs' ? rustfsImage : seaweedImage;
  const command = (args, options) => engineCommand(engine, args, { env, ...options });

  const report = {
    store: values.store, image, layout: values.layout, series: values.series, sizes, concurrency, samples, pages,
    command: ['node', 'tests/cluster/bucket-fill.mjs', ...process.argv.slice(2)].join(' '),
    started: new Date(started).toISOString(), machine: await machine(engine), steps: [],
  };
  const save = async () => {
    // Written beside and renamed, so an interrupted run leaves the last complete report.
    for (const [file, text] of [['report.json', JSON.stringify(report, null, 2) + '\n'], ['report.md', renderReport(report)]]) {
      await writeFile(join(out, file + '.part'), text);
      await rename(join(out, file + '.part'), join(out, file));
    }
  };
  const client = async (action, options) => {
    const output = await command(['run', '--rm', ...labels, '--network', name, '--user', '10001:10001',
      '-e', 'FILL_ACCESS_KEY', '-e', 'FILL_SECRET_KEY',
      '-v', `${join(repository, 'tests/cluster/storage')}:/fill:ro`, clientImage,
      'node', '/fill/bucket-fill-client.mjs', action, JSON.stringify(options)], { passStderr: true });
    return JSON.parse(output.trim().split('\n').at(-1));
  };
  const usage = async () => ({
    memoryBytes: parseMemory(await command(['stats', '--no-stream', '--format', '{{.MemUsage}}', `${name}-store`])),
    disk: parseDisk(await command(['run', '--rm', ...labels, '--network', 'none', '--user', '10001:10001',
      '-v', `${data}:/data:ro`, '--entrypoint', '/bin/sh', seaweedImage, '-c',
      'sync; df -P -k /data | tail -n 1; df -P -i /data | tail -n 1; stat -f -c %T /data'])),
  });

  const created = { containers: [], volumes: [], network: false };
  try {
    await command(['network', 'create', ...labels, name]);
    created.network = true;
    if (!values.data) {
      await command(['volume', 'create', ...labels, data]);
      created.volumes.push(data);
    }
    const store = ['run', '-d', ...labels, '--name', `${name}-store`, '--network', name, '--network-alias', 'storage',
      '--user', '10001:10001', '--init', '-v', `${data}:/data`];
    // The series counts every name it finds, so the store starts on an empty, dedicated data directory: a new
    // volume holds only the empty filerldb2 directory that the SeaweedFS image puts in at the first mount. The
    // store runs as user 10001, as in docker/docker-compose.yml, and owns it.
    let prepare = 'used=$(find /data -mindepth 1 ! -path /data/filerldb2 | head -n 1); if [ -n "$used" ]; then ' +
      'echo "the data directory is not empty: $used" >&2; exit 3; fi; chown -R 10001:10001 /data && chmod 0700 /data';
    const mounts = ['-v', `${data}:/data`];
    const config = `${name}-config`;
    if (values.store === 'seaweedfs') {
      await command(['volume', 'create', ...labels, config]);
      created.volumes.push(config);
      mounts.push('-v', `${config}:/config`);
      prepare += ' && umask 077 && printf \'{"identities":[{"name":"fill","credentials":[{"accessKey":"%s",' +
        '"secretKey":"%s"}],"actions":["Admin","Read","Write","List"]}]}\\n\' "$FILL_ACCESS_KEY" "$FILL_SECRET_KEY" ' +
        '>/config/s3.json && printf \'# no gRPC certificates\\n\' >/config/security.toml && chown -R 10001:10001 /config';
    }
    await command(['run', '--rm', ...labels, '--network', 'none', '-e', 'FILL_ACCESS_KEY', '-e', 'FILL_SECRET_KEY',
      ...mounts, '--entrypoint', '/bin/sh', seaweedImage, '-c', prepare]);
    created.containers.push(`${name}-store`);
    if (values.store === 'seaweedfs') {
      // The bundled store: its own entrypoint and server flags (docker/docker-compose.yml). Only the gRPC
      // certificates of the compose setup are left out; they guard the store's loopback, not the names.
      await command([...store, '-v', `${config}:/config:ro`,
        '-v', `${join(repository, 'docker/storage-entrypoint.sh')}:/usr/local/bin/coworkerd-storage:ro`,
        '--entrypoint', '/bin/sh', seaweedImage, '/usr/local/bin/coworkerd-storage']);
    } else {
      // One RustFS server with one drive, with the image and settings of the storage acceptance run.
      await command([...store, '-e', 'RUSTFS_ACCESS_KEY', '-e', 'RUSTFS_SECRET_KEY', '-e', 'RUSTFS_ADDRESS=:8333',
        '-e', 'RUSTFS_VOLUMES=/data/store', '-e', 'RUSTFS_CONSOLE_ENABLE=false', '-e', 'RUSTFS_OBS_LOGGER_LEVEL=error',
        image], { env: { RUSTFS_ACCESS_KEY: env.FILL_ACCESS_KEY, RUSTFS_SECRET_KEY: env.FILL_SECRET_KEY } });
    }
    await client('prepare', {});
    report.baseline = await usage();
    await save();

    await runSeries({ report, settings, sizes, chunk, concurrency, samples, pages, deadline,
      deadlineText: values['deadline-minutes'], client, usage, save,
      log: line => process.stderr.write(`[bucket-fill] ${line}\n`) });
    report.finished = new Date().toISOString();
    await save();
    process.stdout.write(renderReport(report));
  } finally {
    if (!values.keep) {
      for (const container of created.containers) await command(['rm', '-f', '-v', container]).catch(console.error);
      for (const volume of created.volumes) await command(['volume', 'rm', '-f', volume]).catch(console.error);
      if (created.network) await command(['network', 'rm', name]).catch(console.error);
    }
  }
}

async function machine(engine) {
  const info = { platform: `${platform()} ${release()}`, cpus: cpus().length, cpuModel: cpus()[0]?.model,
    memoryBytes: totalmem(), engine };
  try {
    const engineInfo = JSON.parse(await engineCommand(engine, ['info', '--format', 'json']));
    const host = engineInfo.host ?? {};
    info.engine = `${engine} ${engineInfo.ServerVersion ?? engineInfo.version?.Version ?? ''}: ` +
      `${engineInfo.NCPU ?? host.cpus} CPUs, ${size(engineInfo.MemTotal ?? host.memTotal)} memory`;
  } catch (error) {
    info.engine += ` (no engine details: ${error.message.split('\n')[0]})`;
  }
  return info;
}

if (import.meta.url === pathToFileURL(process.argv[1]).href) await main();
