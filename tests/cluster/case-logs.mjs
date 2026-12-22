import assert from 'node:assert/strict';
import { appendFile } from 'node:fs/promises';
import { openSync, closeSync, fstatSync, readSync, readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';

const events = new Set(['task-failed', 'delivery-failed', 'object-operation-failed',
  'usage-failed', 'usage-publish-failed', 'disk-usage-failed']);

export function failureKind(line) {
  const kj = /^\S+:\d+: (error|fatal):/.exec(line);
  if (kj) return kj[1];
  if (!line.startsWith('[do-log] ')) return;
  const { event, step } = JSON.parse(line.slice(9));
  // node/main.c++ also records foreground 5xx responses here. The case
  // checks those responses, including deliberate output gate refusals.
  if (event === 'object-operation-failed' && step === 'request') return 'request';
  if (events.has(event)) return event;
}

function inspect(line, source, result) {
  const kind = failureKind(line);
  if (kind === 'request') ++result.requestFailures;
  else if (kind) result.findings.push({ source, kind, line });
}

// The drainer appends whole lines and rotates workerd.log to workerd.log.1, etc.
// Follow the file through renames. Never count an older rotation or Worker history.
export function nodeLogs(directory, node, before) {
  const files = {};
  const result = { files, findings: [], requestFailures: 0 };
  for (const name of readdirSync(directory)) {
    if (!/\.log(?:\.\d+)?$/.test(name)) continue;
    const fd = openSync(join(directory, name), 'r');
    try {
      const { ino, birthtimeNs, size } = fstatSync(fd, { bigint: true });
      const id = `${ino}/${birthtimeNs}`;
      const end = Number(size);
      files[id] = { name, start: before?.[id]?.end ?? 0, end };
      if (!before) continue;
      const { start } = files[id];
      if (end < start) throw new Error(`${node}/${name} truncated during case`);
      const bytes = Buffer.alloc(end - start);
      for (let i = 0; i < bytes.length;) {
        const n = readSync(fd, bytes, i, bytes.length - i, start + i);
        if (!n) throw new Error(`${node}/${name} short read`);
        i += n;
      }
      for (const line of bytes.toString().split(/\r?\n/)) inspect(line, `${node}/${name}`, result);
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
    [node, nodeLogs('/' + node, node, before?.[node].files)]))));
}

async function serviceLogs(cluster, service, since, until) {
  const { stdout, stderr } = await cluster.composeWithOutput([
    'logs', '--no-color', '--no-log-prefix', '--timestamps', '--since', since, '--until', until, service,
  ], { maxBuffer: 64 * 1024 * 1024 });
  const result = { lines: 0, findings: [], requestFailures: 0 };
  const start = Date.parse(since), end = Date.parse(until);
  for (const row of [stdout, stderr].join('\n').split(/\r?\n/)) {
    if (!row) continue;
    const split = row.indexOf(' ');
    const at = Date.parse(row.slice(0, split));
    if (!Number.isFinite(at)) throw new Error(`missing Compose timestamp for ${service}`);
    if (at < start || at >= end) continue;
    ++result.lines;
    inspect(row.slice(split + 1), service, result);
  }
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
  matched = new Set();

  constructor(file, shard, entries = JSON.parse(readFileSync(new URL('log-allow.json', import.meta.url), 'utf8'))) {
    assert.ok(Array.isArray(entries), 'expected an array in log-allow.json');
    for (const { issue, cases, pattern } of entries) {
      assert.ok(Number.isSafeInteger(issue) && issue > 0, 'log exception needs an issue number');
      assert.ok(Array.isArray(cases) && cases.length && cases.every(name => /^[a-z0-9-]+$/.test(name)),
        `invalid cases for #${issue}`);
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
      const rule = this.entries.find(entry => entry.cases.includes(name) && entry.pattern === key);
      if (rule) this.matched.add(rule);
      else errors.push(`${finding.source}: ${finding.line}`);
    }
    if (errors.length) throw new Error(`Case logs failed for ${name}\n` + errors.join('\n'));
  }

  finish() {
    const stale = this.entries.filter(entry => !this.matched.has(entry));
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
    const before = await collect('initial directories', () => directories(cluster));
    const since = new Date().toISOString();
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
        before && collect('directories', () => directories(cluster, before)),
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
      const sources = [...Object.values(files ?? {}), ...Object.values(services)];
      const findings = sources.flatMap(r => r.findings);
      const requestFailures = sources.reduce((count, r) => count + r.requestFailures, 0);
      const report = { shard: this.shard, name, nodes: cluster.nodes, since, until, services, files, requestFailures, gaps };
      console.log(`Case logs ${name}: ${findings.length} findings, ` +
        `${requestFailures} request failures, ${gaps.length} collection errors`);
      try {
        if (this.file) await appendFile(this.file, JSON.stringify(report) + '\n');
        this.check(report);
      } catch (error) {
        if (passed) throw error;
        console.error(error.stack); // Keep the original test failure for diagnostics.
      }
    }
  }
}
