// Adapted from C10's U1 store-rate.mjs at cdb4d851 for Compose container IDs.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { appendFileSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { setTimeout as delay } from 'node:timers/promises';

export function measuredEntrypoint(script) {
  const command = '/usr/bin/weed server ';
  assert.equal(script.split(command).length, 2);
  return script.replace(command, command + '-metricsIp=127.0.0.1 -metricsPort=9327 ');
}

// Run inside the isolated store. Only the process start, monotonic VM time
// and aggregate S3 counter leave it. Never export labels or bucket names.
const scrape = String.raw`
  read before rest < /proc/uptime
  wget -T 3 -qO - http://127.0.0.1:9327/metrics | awk -v before="$before" '
    $1 == "process_start_time_seconds" { started = $2 }
    /^SeaweedFS_s3_request_total\{/ {
      if ($NF !~ /^[0-9]+([.][0-9]+)?([eE][+][0-9]+)?$/) bad = 1
      total += $NF; found = 1
    }
    END {
      if (bad || !started || !found || (getline after < "/proc/uptime") <= 0) exit 1
      printf "%s %.3f %.0f\n", started, (before + after) / 2, total
    }'
`;

export function rate(a, b) {
  const seconds = b.time - a.time;
  const requests = b.total - a.total;
  assert.ok(b.started === a.started && seconds > 0 && requests >= 0, 'store counter reset or invalid interval');
  return { from: a.at, to: b.at, seconds, requests, reqPerSec: requests / seconds };
}

export class StoreRates {
  samples = [];
  peak;
  error;

  constructor(file, emit) {
    this.file = file;
    this.emit = emit;
  }

  add(line, at = Date.now()) {
    assert.match(line, /^[\d.e+]+ [\d.]+ \d+$/);
    const [started, time, total] = line.split(' ').map(Number);
    assert.ok(Number.isFinite(started) && started > 0 && time > 0 && Number.isSafeInteger(total));
    const sample = { at, started, time, total };
    const last = this.samples.at(-1);
    if (last) {
      const interval = rate(last, sample);
      if (!this.peak || interval.reqPerSec > this.peak.reqPerSec) this.peak = interval;
    }
    this.samples.push(sample);
    appendFileSync(this.file, JSON.stringify(sample) + '\n', { mode: 0o600 });
  }

  start(id) {
    assert.match(id, /^[a-f0-9]{12,64}$/);
    // A single observer for the store's lifetime. Removing this project's
    // store also ends the sampler. No port is published to the host.
    const proc = spawn('podman', ['exec', id, 'sh', '-ec', 'while :; do\n' + scrape + '\nsleep 1; done'],
      { stdio: ['ignore', 'pipe', 'ignore'] });
    const fail = () => {
      if (this.finished || this.error) return;
      this.error = new Error('U5 store observation interrupted');
      this.emit('store-observation-failed', { samples: this.samples.length });
    };
    this.observer = proc;
    proc.once('error', fail);
    proc.once('exit', fail);
    createInterface({ input: proc.stdout }).on('line', line => {
      if (this.finished || this.error) return;
      try { this.add(line); } catch { fail(); }
    });
  }

  recent(since) {
    if (this.error) throw this.error;
    const last = this.samples.at(-1);
    assert.ok(last && Date.now() - last.at < 4000, 'missing fresh store sample');
    const first = this.samples.find(s => s.at >= since);
    assert.ok(first && last.time - first.time >= 25, 'short store observation');
    return rate(first, last);
  }

  async quiet(cluster, phase, sleep = delay) {
    const since = Date.now();
    await sleep(30000);
    const baseline = this.recent(since);
    const held = await Promise.all(cluster.nodes.map(async node => {
      const n = (await cluster.state(node)).durableShards.held.count;
      assert.ok(Number.isSafeInteger(n) && n >= 0, node + ' invalid durableShards.held.count');
      return n;
    }));
    this.emit('store-quiet', { phase, held, baseline, peak: this.peak });
  }

  finish() {
    this.finished = true;
    this.observer?.stdout.destroy();
    this.observer?.unref();
    this.emit('store-peak', { samples: this.samples.length, peak: this.peak, interrupted: !!this.error });
    if (this.error) throw this.error;
    assert.ok(this.peak && Date.now() - this.samples.at(-1).at < 4000, 'missing last store rate');
  }
}
