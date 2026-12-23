import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { closeSync, openSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

function saveOutput(program, args, file, combine = false) {
  const fd = openSync(file, 'wx', 0o600);
  try {
    const result = spawnSync(program, args, {
      stdio: ['ignore', fd, combine ? fd : 'pipe'], timeout: 120000,
    });
    if (result.error) throw result.error;
    return result.status;
  } finally {
    closeSync(fd);
  }
}

// Count physical lines in each complete generation, before log normalization.
export function overlapLines(log) {
  let count = 0;
  for (const line of log.split('\n')) {
    if (line.includes('unverified overlapping partner original')) ++count;
  }
  return count;
}

export class NodeLogs {
  files = [];
  windows = [];

  constructor(directory) {
    this.directory = directory;
  }

  capture(node, id) {
    assert.match(node, /^node-[123]$/);
    assert.match(id, /^cowc1051u1[a-f0-9]{12}_node-[123]$/);
    assert.ok(id.endsWith('_' + node));
    const file = join(this.directory, node + '.' + this.files.length + '.log');
    // Keep the two streams in arrival order, out of the public report.
    assert.equal(saveOutput('podman', ['logs', '--timestamps', id], file, true), 0, 'capture ' + node);
    this.files.push(node + '=' + file);
    return file;
  }

  stopped(node, from, to) {
    this.windows.push({ node, from: new Date(from).toISOString(), to: new Date(to).toISOString() });
  }

  audit(script) {
    const path = name => join(this.directory, name);
    writeFileSync(path('windows.json'), JSON.stringify(this.windows, null, 2), { mode: 0o600 });
    if (!script || !this.files.length) return;
    const args = ['-I', script];
    for (const { from, to } of this.windows) args.push('--window', 'node-stopped=' + from + '..' + to);
    for (const [name, flags] of [['counts.json', ['--json']], ['table.txt', []], ['learn.json', ['--learn']]]) {
      const code = saveOutput('python3', [...args, ...flags, ...this.files], path(name));
      // 1 means NEW kinds need human assessment. Do not suppress those rows.
      assert.ok(code === 0 || code === 1, 'log-kinds could not classify ' + name);
    }
    const report = JSON.parse(readFileSync(path('counts.json'), 'utf8'));
    assert.deepEqual(report.filesWithoutCoworkerdLines, []);
    for (const node of ['node-1', 'node-2', 'node-3']) {
      const expected = this.files.filter(f => f.startsWith(node + '=')).length;
      assert.equal(report.nodes[node]?.starts, expected, 'all starts captured on ' + node);
    }
    return { files: this.files.length, kinds: report.kinds.length, newKinds: report.kinds.filter(k => k.new).length };
  }
}

// The exit summary also contains a copy. Count only the direct drain event.
export function shardRelease(log, node) {
  const rows = [];
  for (const line of log.split('\n')) {
    const match = /^\S+ \[server-drain\] (.*)$/.exec(line);
    if (!match || !match[1].includes('"shards-released"')) continue;
    const event = JSON.parse(match[1]);
    if (event.event !== 'shards-released') continue;
    assert.equal(event.nodeId, node);
    const { written, failed } = event.durableObjects?.release ?? {};
    assert.ok([written, failed].every(n => Number.isSafeInteger(n) && n >= 0), node + ' invalid release counts');
    rows.push({ written, failed });
  }
  assert.equal(rows.length, 1, node + ' expected one shards-released event');
  return rows[0];
}
