import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { createReadStream, createWriteStream } from 'node:fs';
import { mkdir, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { pipeline } from 'node:stream/promises';
import { promisify } from 'node:util';
import { createGzip } from 'node:zlib';
import { recordPerf } from '../main-thread-profile/perf.mjs';

const exec = promisify(execFile);

export async function identifyHomeThreads(cluster, container, pid) {
  const top = await cluster.command('docker', ['top', container, '-eo', 'pid']);
  const candidates = top.split(/\s+/).filter(word => /^[0-9]+$/.test(word));
  assert.ok(candidates.length > 1, 'Docker returned the host process IDs');
  // Docker top reports host PIDs. Get the corresponding TID visible to the client
  // and preserve both IDs and the task birth time. Thread names come from workerd.
  const result = await exec('sudo', ['-n', 'python3', '-c', `
import json
from pathlib import Path
import sys

def pids(task):
    return next(line.split()[1:] for line in (task / 'status').read_text().splitlines()
                if line.startswith('NSpid:'))

namespace_pid, *processes = sys.argv[1:]
matching = []
for value in processes:
    proc = Path('/proc') / value
    try:
        ids = pids(proc)
        if len(ids) < 2 or ids[1] != namespace_pid:
            continue
        homes = []
        for task in (proc / 'task').iterdir():
            try:
                if (task / 'comm').read_text().strip() != 'cwkd-home':
                    continue
                stat = (task / 'stat').read_text().rsplit(')', 1)[1].split()
                home_ids = pids(task)
                homes.append({'hostPid': int(value), 'hostTid': int(task.name),
                              'tid': int(home_ids[1]), 'start': stat[19]})
            except (FileNotFoundError, ProcessLookupError):
                continue
        matching.append(sorted(homes, key=lambda item: item['tid']))
    except (FileNotFoundError, ProcessLookupError):
        continue
assert len(matching) == 1, (namespace_pid, processes, matching)
print(json.dumps(matching[0]))
`, String(pid), ...candidates], { timeout: 15000 });
  return JSON.parse(result.stdout);
}

export async function runHomeProfile({ home, runCell, platform }) {
  const operations = platform ? ['read', 'insert'] : ['read', 'insert', 'fixed-read', 'constant'];
  const artifact = resolve(process.env.COWORKERD_HOME_PROFILE_STACKS);
  const scratch = await mkdtemp(join(tmpdir(), 'home-thread-perf-'));
  await mkdir(artifact, { recursive: true });
  try {
    for (let round = 1; round <= 3; ++round) {
      const offset = (round - 1) % operations.length;
      const ordered = [...operations.slice(offset), ...operations.slice(0, offset)];
      const method = round === 2 ? 'dwarf,8192' : 'fp';
      for (const operation of ordered) {
        const modes = round % 2 ? ['direct', 'profiled'] : ['profiled', 'direct'];
        for (const profileMode of modes) {
          const prefix = operation + '-' + round;
          const script = join(scratch, prefix + '.txt');
          const result = await runCell({ operation, clients: 16, profileMode, round,
            ...(profileMode === 'profiled' && { observe: async drive => {
              const row = await recordPerf({ pid: home.hostTid, data: join(scratch, prefix + '.data'),
                script, drive, seconds: 13, callGraph: method });
              const stackFile = prefix + '.perf.txt.gz';
              await pipeline(createReadStream(script), createGzip(), createWriteStream(join(artifact, stackFile)));
              await rm(script);
              return { ...row, perfCapture: { ...row.perfCapture, callGraph: method, stackFile } };
            } }),
          });
          assert.equal(result.homeCpu.hostTid, home.hostTid);
          assert.ok(result.homeCpu.after.cpuNs > result.homeCpu.before.cpuNs);
        }
      }
    }
  } finally {
    await rm(scratch, { force: true, recursive: true });
  }
}
