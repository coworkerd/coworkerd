import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { join } from 'node:path';

const iso = t => new Date(t).toISOString();

export function releaseSummary(text, node) {
  const events = [];
  for (const line of text.split('\n')) {
    const marker = '[server-drain] ';
    const index = line.indexOf(marker);
    if (index < 0 || !line.includes('"shards-released"')) continue;
    try {
      const event = JSON.parse(line.slice(index + marker.length));
      if (event.nodeId === node && event.event === 'shards-released') events.push(event);
    } catch { /* Keep partial lines in the original log. */ }
  }
  if (events.length !== 1) return { missing: true, lines: events.length };
  const { shards, release } = events[0].durableObjects ?? {};
  if (![release?.written, release?.failed].every(Number.isInteger)) return { missing: true, shards };
  return { shards, written: release.written, failed: release.failed, elapsedMs: release.elapsedMs };
}

export class Logs {
  constructor(out, tool, emit) {
    this.out = out;
    this.tool = tool;
    this.emit = emit;
    this.files = new Map();
    this.windows = [];
    this.seen = new Set();
    this.reports = 0;
  }

  async save(cluster, node, id, stopAt) {
    assert.match(id, /^[a-f0-9]{12,64}$/);
    if (this.seen.has(id)) return;
    const file = join(this.out, node + '-' + this.files.size + '.log');
    const name = await cluster.command('docker', ['inspect', '--format', '{{.Name}}', id], { cleanup: true });
    assert.ok(name.includes(cluster.project) && name.includes(node));
    // Keep the two streams interleaved. On Podman use its native timestamps.
    let result;
    for (const engine of ['podman','docker']) {
      result = spawnSync('sh', ['-c', 'exec "$1" logs --timestamps "$2" 2>&1', 'logs', engine, id],
        { timeout: 90000, maxBuffer: 128 << 20, encoding: 'utf8' });
      if (result.status === 0 && /^\d{4}-\d\d-\d\dT/m.test(result.stdout)) break;
    }
    assert.equal(result.status, 0, 'node logs missing for ' + node);
    assert.match(result.stdout, /^\d{4}-\d\d-\d\dT/m);
    writeFileSync(file, result.stdout, { flag: 'wx', mode: 0o600 });
    const window = { node, start: stopAt, end: Date.now() };
    this.windows.push(window);
    this.files.set(file, node);
    this.seen.add(id);
    this.emit('logs-saved', { node, window, lines: result.stdout.split('\n').length-1 });
    this.emit('release', { node, ...releaseSummary(result.stdout, node) });
    const lines=result.stdout.split('\n');
    const version=cluster.versions[node];
    const boundary=lines.filter(line=>line.includes('missing verified publication boundary'));
    const resumed=lines.filter(line=>line.includes('publication-compaction-resumed'));
    const deferred=lines.filter(line=>line.includes('publication-snapshot-deferred'));
    this.emit('publication-log',{node,version,boundary:boundary.length,
      firstBoundary:boundary[0]?.split(' ')[0], lastBoundary:boundary.at(-1)?.split(' ')[0],
      resume:resumed.map(line=>line.split(' ')[0]),deferred:deferred.map(line=>line.split(' ')[0])});
    const hits=lines.filter(s=>s.includes('unverified overlapping partner original')).length;
    this.emit('overlap',{node,stream:this.files.size,hits});
    if (hits) this.retain = true;
    this.count(false);
    if (hits) throw Error(node+' unverified overlapping partner original x '+hits);
    if (version!=='0.7.2' && boundary.length) throw Error(node+' publication boundary failure on candidate');
    return window;
  }

  count(final) {
    assert.ok(this.files.size > 0);
    const args = ['-I', this.tool];
    for (const { start, end } of this.windows) {
      args.push('--window', 'node-stopped=' + iso(start) + '..' + iso(end));
    }
    const files = [...this.files].map(([file,node]) => node + '=' + file);
    const report = final ? 'all' : 'through-' + (++this.reports);
    const run = (extension, ...extra) => {
      const p = spawnSync('python3', [...args, ...extra, ...files],
        { timeout: 120000, maxBuffer: 32 << 20, encoding: 'utf8' });
      assert.ok([0,1].includes(p.status), p.error?.message || p.stderr);
      writeFileSync(join(this.out, report + '.' + extension), p.stdout, { mode: 0o600, flag: 'wx' });
      return p.stdout;
    };
    const result = JSON.parse(run('json', '--json'));
    this.emit('log-count', { report, summary: result.summary, streams: this.files.size,
      fresh: result.kinds.filter(k => k.new).map(k => [k.kind, k.total, k.repeat]) });
    assert.deepEqual(result.filesWithoutCoworkerdLines, []);
    if (final) {
      assert.deepEqual(Object.keys(result.nodes).sort(), ['node-1', 'node-2', 'node-3']);
      run('table', '--summary');
      run('learn', '--learn');
      writeFileSync(join(this.out,'windows.json'),JSON.stringify(this.windows), { flag: 'wx' });
    }
    return result;
  }
}
