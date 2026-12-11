import assert from 'node:assert/strict';
import { createReadStream } from 'node:fs';
import { access, mkdir, readFile, rm } from 'node:fs/promises';
import { basename, join } from 'node:path';
import { createInterface } from 'node:readline';
import { eventually } from '../cluster.mjs';

// Keep TIDs and whole stacks: the old CONTROL-only classifier cannot assign
// the new accepting-loop work. CPU-clock periods are sampled estimates, not
// exact function timings. Normalize DSO paths before publishing stack records.
export async function summarizeNodeStacks(lines, [begin, end]) {
  const start = BigInt(begin), stop = BigInt(end);
  const threads = {};
  let current;
  function finish() {
    if (!current) return;
    const thread = threads[current.tid] ??= { samples: 0, periodNs: 0, stacks: {} };
    const signature = JSON.stringify(current.frames);
    const stack = thread.stacks[signature] ??= { samples: 0, periodNs: 0 };
    ++thread.samples; thread.periodNs += current.period;
    ++stack.samples; stack.periodNs += current.period;
  }
  for await (const line of lines) {
    const sample = line.match(/^\s*.*?\s+(\d+)\s+(\d+)\.(\d{3,9}):\s+(\d+)\s+cpu-clock(?:[:\w-]*):/);
    if (sample) {
      finish();
      const time = BigInt(sample[2]) * 1_000_000_000n + BigInt(sample[3].padEnd(9, '0'));
      current = time >= start && time < stop
        ? { tid: sample[1], period: Number(sample[4]), frames: [] } : undefined;
    } else if (current) {
      const frame = line.match(/^\s*[0-9a-f]+\s+(.+?)(?:\+0x[0-9a-f]+)?\s+\(([^()]*)\)(?:\s+\(inlined\))?\s*$/i);
      if (frame) current.frames.push({ symbol: frame[1], dso: basename(frame[2]) });
    }
  }
  finish();
  assert.ok(Object.values(threads).some(thread => thread.samples > 0), 'no in-window node CPU samples');
  return threads;
}

// The sidecar shares only the measured node's PID namespace. It needs perf
// and ptrace capabilities to sample that node and resolve its mapped DSOs.
// Keep the target alive through perf script; no host-wide sampling is used.
export async function recordNodePerf({ cluster, container, pid, image, directory, seconds, drive }) {
  await mkdir(directory); // Refuse to mix a new capture with an existing one.
  const name = cluster.project + '-perf';
  const script = `set -eu
# Give symbol lookup a stable tree containing only this target's mapped files.
cp /proc/"$1"/maps /capture/maps.txt
awk '$2 ~ /x/ && $6 ~ /^\\// {print $6}' /capture/maps.txt | sort -u | while IFS= read -r file; do
  # Anonymous mappings and devices are not ELF files (reading /dev/zero never ends).
  test -f "/proc/$1/root$file" || continue
  mkdir -p "/symbols$(dirname "$file")"
  cp -L "/proc/$1/root$file" "/symbols$file"
done
perf --version > /capture/version.txt
perf record --clockid mono -e cpu-clock -F 499 --call-graph fp --buildid-all --no-inherit \\
  -p "$1" -o /capture/perf.data -- sh -c 'touch /capture/ready; exec sleep "$1"' sh "$2" \\
  2>/capture/record.log
perf script -i /capture/perf.data --ns --symfs /symbols --kallsyms /proc/kallsyms \\
  -F comm,tid,time,event,period,ip,sym,dso > /capture/stacks.txt 2>/capture/script.log
`;
  try {
    await cluster.command('docker', ['run', '-d', '--name', name,
      '--network', 'none', '--pid', 'container:' + container,
      '--cap-add', 'PERFMON', '--cap-add', 'SYS_PTRACE', '--cap-add', 'SYSLOG',
      '--security-opt', 'seccomp=unconfined', '--security-opt', 'label=disable',
      '--mount', 'type=bind,src=' + directory + ',dst=/capture',
      '--entrypoint', '/bin/sh', image, '-c', script, 'node-perf', String(pid), String(seconds)]);
    await eventually('node perf events opened', async () => {
      await access(join(directory, 'ready'));
    }, { timeout: 15000 });
    const result = await drive();
    const exit = await cluster.command('docker', ['wait', name], { timeout: (seconds + 20) * 1000 });
    const recordLog = await readFile(join(directory, 'record.log'), 'utf8');
    const scriptLog = await readFile(join(directory, 'script.log'), 'utf8').catch(() => '');
    assert.equal(exit, '0', 'node perf failed: ' + recordLog + scriptLog);
    const threads = await summarizeNodeStacks(createInterface({
      input: createReadStream(join(directory, 'stacks.txt')), crlfDelay: Infinity,
    }), result.windowNs);
    const expected = new Set(result.cpu.processes.node.threads.map(thread => String(thread.tid)));
    assert.ok(Object.keys(threads).every(tid => expected.has(tid)), 'profile includes an unaccounted node thread');
    const version = (await readFile(join(directory, 'version.txt'), 'utf8')).trim();
    return { ...result, perf: { version, frequencyHz: 499, event: 'cpu-clock', threads, recordLog, scriptLog } };
  } finally {
    await cluster.command('docker', ['rm', '-f', name], { cleanup: true }).catch(() => {});
    // Preserve text stacks and diagnostics, discard the larger binary capture.
    await rm(join(directory, 'perf.data'), { force: true });
  }
}
