import assert from 'node:assert/strict';
import { appendFile } from 'node:fs/promises';
import { openSync, closeSync, fstatSync, readSync, readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';

const events = new Set(['task-failed', 'delivery-failed', 'object-operation-failed',
  'usage-failed', 'usage-publish-failed', 'disk-usage-failed', 'database-preview-failed']);

export function failureKind(line) {
  const kj = /^\S+:\d+: (error|fatal):/.exec(line);
  if (kj) return kj[1];
  if (line.startsWith('[log-dropped] ')) return 'lines-dropped';
  if (!line.startsWith('[do-log] ')) return;
  let record;
  try {
    record = JSON.parse(line.slice(9));
  } catch (error) {
    if (!(error instanceof SyntaxError)) throw error;
    return 'malformed-do-log';
  }
  if (record === null || typeof record !== 'object' || Array.isArray(record)) return 'malformed-do-log';
  const { event, step } = record;
  // node/main.c++ also records foreground 5xx responses here. The case
  // checks those responses, including deliberate output gate refusals.
  if (event === 'object-operation-failed' && step === 'request') return 'request';
  if (event === 'lines-dropped' || events.has(event)) return event;
}

function inspect(line, source, result) {
  const kind = failureKind(line);
  if (kind === 'request') ++result.requestFailures;
  else if (kind === 'lines-dropped') result.gaps.push(`${source}: ${line}`);
  else if (kind) result.findings.push({ source, kind, line });
}

// The drainer appends whole lines and rotates workerd.log to workerd.log.1, etc.
// Follow the file through renames. Never count an older rotation or Worker history.
export function nodeLogs(directory, node, before) {
  const files = {};
  const result = { files, findings: [], gaps: [], requestFailures: 0 };
  for (const name of readdirSync(directory)) {
    if (!/\.log(?:\.\d+)?$/.test(name)) continue;
    const fd = openSync(join(directory, name), 'r');
    try {
      const { ino, birthtimeNs, size } = fstatSync(fd, { bigint: true });
      const id = `${ino}/${birthtimeNs}`;
      const start = before?.[id]?.end ?? 0;
      const end = Number(size);
      if (end < start) throw new Error(`${node}/${name} truncated during case`);
      const bytes = Buffer.alloc(end - start);
      for (let i = 0; i < bytes.length;) {
        const n = readSync(fd, bytes, i, bytes.length - i, start + i);
        if (!n) throw new Error(`${node}/${name} short read`);
        i += n;
      }
      // A write can straddle this read. Leave its unfinished bytes in the
      // file and read them again with the rest of the line next time.
      const whole = bytes.lastIndexOf(10) + 1;
      files[id] = { name, start, end: start + whole };
      if (before) {
        for (const line of bytes.toString('utf8', 0, whole).split(/\r?\n/)) inspect(line, `${node}/${name}`, result);
      }
    } finally {
      closeSync(fd);
    }
  }
  for (const [id, { name }] of Object.entries(before ?? {})) {
    if (!files[id] && name.endsWith('.log')) throw new Error(`${node}/${name} rotated out during case`);
  }
  return result;
}

// Read the volumes even when a fault left the node stopped. The suite already
// has this image. Mount only the log directories, read-only and without network.
async function directories(cluster, before) {
  const mounts = cluster.nodes.flatMap(node => ['--mount',
    `type=volume,source=${cluster.project}_${node}-data,volume-subpath=logs,target=/${node},readonly`]);
  return JSON.parse(await cluster.command('docker', [
    'run', '--rm', '--network', 'none', '--user', '10001:10001', ...mounts,
    '--mount', `type=bind,source=${import.meta.filename},target=/case-logs.mjs,readonly`,
    'node:22-trixie', 'node', '/case-logs.mjs', JSON.stringify(cluster.nodes), JSON.stringify(before ?? null),
  ], { maxBuffer: 64 * 1024 * 1024 }));
}

if (process.argv[1] === '/case-logs.mjs') {
  const nodes = JSON.parse(process.argv[2]), before = JSON.parse(process.argv[3]);
  console.log(JSON.stringify(Object.fromEntries(nodes.map(node =>
    [node, nodeLogs('/' + node, node, before?.[node])]))));
}

async function serviceLogs(cluster, service, since, until) {
  const result = { lines: 0, findings: [], gaps: [], requestFailures: 0 };
  const start = Date.parse(since), end = Date.parse(until);
  await cluster.composeLines([
    'logs', '--no-color', '--no-log-prefix', '--timestamps', '--since', since, '--until', until, service,
  ], row => {
    if (!row) return;
    const split = row.indexOf(' ');
    const at = Date.parse(row.slice(0, split));
    if (split < 1 || !Number.isFinite(at)) throw new Error(`missing Compose timestamp for ${service}`);
    if (at < start || at >= end) return;
    ++result.lines;
    inspect(row.slice(split + 1), service, result);
  });
  return result;
}

// Compare the entire message including its source and severity. Only node
// identity, epoch, build paths, product line numbers and stack PCs vary.
function signature({ source, line }) {
  const origin = source.replace(/^node-\d+(?=\/|$)/, 'node').replace(/\.log\.\d+$/, '.log');
  if (line.startsWith('[do-log] ')) {
    line = line.replace(`"nodeId":"${source}"`, '"nodeId":"<node>"')
      .replace(/"nodeEpoch":"[1-9]\d*"/, '"nodeEpoch":"<epoch>"');
  } else {
    line = line.replace(/ stack:(?: coworkerd@[0-9a-f]+)+$/, '')
      .replace(/ = (?:\/[^ ;]+\/)?(node\/[\w-]+\.c\+\+):\d+:/, ' = $1:<line>:');
  }
  return origin + ' ' + line;
}

export class CaseLogs {
  matches = new Map();
  windows = new WeakMap();

  constructor(file, shard, entries = JSON.parse(readFileSync(new URL('log-allow.json', import.meta.url), 'utf8'))) {
    assert.ok(Array.isArray(entries), 'expected an array in log-allow.json');
    for (const { issue, case: name, max, pattern } of entries) {
      assert.ok(Number.isSafeInteger(issue) && issue > 0, 'log exception needs an issue number');
      assert.ok(typeof name === 'string' && /^[a-z0-9-]+$/.test(name), `invalid case for #${issue}`);
      assert.ok(Number.isSafeInteger(max) && max > 0, `invalid log maximum for ${name} #${issue}`);
      assert.ok(typeof pattern === 'string' && pattern.trim(), `invalid log pattern for #${issue}`);
    }
    this.entries = entries;
    this.file = file;
    this.shard = shard;
  }

  check({ name, nodes, services, files, gaps }) {
    const errors = [...gaps];
    for (const service of [...nodes, 'apiserver']) {
      if (!services[service]) errors.push(`missing Compose logs for ${service}`);
    }
    for (const node of nodes) {
      if (!Object.keys(files?.[node]?.files ?? {}).length) errors.push(`missing log files for ${node}`);
    }
    const sources = [...Object.values(files ?? {}), ...Object.values(services)];
    for (const finding of sources.flatMap(result => result.findings)) {
      const key = signature(finding);
      const rule = this.entries.find(entry => entry.case === name && entry.pattern === key);
      if (!rule) {
        errors.push(`${finding.source}: ${finding.line}`);
        continue;
      }
      const count = (this.matches.get(rule) ?? 0) + 1;
      this.matches.set(rule, count);
      if (count > rule.max) errors.push(`#${rule.issue} exceeds max ${rule.max}: ${key}`);
    }
    if (errors.length) throw new Error(`Case logs failed for ${name}\n` + errors.join('\n'));
  }

  finish() {
    const stale = this.entries.filter(entry => !this.matches.has(entry));
    if (stale.length) throw new Error('Unmatched log exceptions\n' + stale.map(entry => JSON.stringify(entry)).join('\n'));
  }

  async run(cluster, name, test) {
    const gaps = [];
    const collect = async (source, read) => {
      try {
        return await read();
      } catch (error) {
        gaps.push(`${source}: ${error.message.split('\n')[0]}`);
        console.error(`Incomplete case logs for ${name}: ${gaps.at(-1)}`);
      }
    };
    // Include late output, diagnostics and the census switch in the next
    // window, without carrying offsets to a replacement Compose project.
    const previous = this.windows.get(cluster);
    const offsets = results => results && Object.fromEntries(cluster.nodes.map(node => [node, results[node].files]));
    const before = previous?.offsets ?? offsets(await collect('initial directories', () => directories(cluster)));
    const since = previous?.until ?? new Date().toISOString();
    let passed = false;
    try {
      await test(cluster);
      passed = true;
    } finally {
      // Include the final, possibly partial millisecond. Finish reading before
      // diagnostics, the next case on this project, or the census stop.
      const until = new Date(Date.now() + 1).toISOString();
      const services = {};
      const [files] = await Promise.all([
        collect('directories', () => directories(cluster, before)),
        collect('Compose containers', async () => {
          const present = (await cluster.compose(['ps', '--all', '--services'])).split(/\s+/);
          for (const service of [...cluster.nodes, 'apiserver']) {
            if (!present.includes(service)) throw new Error(`missing ${service}`);
          }
        }),
        ...[...cluster.nodes, 'apiserver'].map(async service => {
          const result = await collect(service, () => serviceLogs(cluster, service, since, until));
          if (result) services[service] = result;
        }),
      ]);
      this.windows.set(cluster, { until, offsets: offsets(files) });
      const sources = [...Object.values(files ?? {}), ...Object.values(services)];
      for (const result of sources) gaps.push(...result.gaps);
      const findings = sources.flatMap(r => r.findings);
      const requestFailures = sources.reduce((count, r) => count + r.requestFailures, 0);
      const report = { shard: this.shard, name, nodes: cluster.nodes, since, until, services, files, requestFailures, gaps };
      // Only the default CI shards have had a complete report-only round.
      const gate = this.file && this.shard;
      console.log(`Case logs${gate ? '' : ' (report only)'} ${name}: ${findings.length} findings, ` +
        `${requestFailures} request failures, ${gaps.length} collection errors`);
      try {
        if (this.file) await appendFile(this.file, JSON.stringify(report) + '\n');
        if (gate) this.check(report);
        else {
          for (const finding of findings) console.log('  ' + JSON.stringify(finding));
          for (const gap of gaps) console.log('  ' + gap);
        }
      } catch (error) {
        if (passed) throw error;
        console.error(error.stack); // Keep the original test failure for diagnostics.
      }
    }
  }
}
