import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { setTimeout as delay } from 'node:timers/promises';
import { inspect } from 'node:util';
import { withBarriers } from './barriers.mjs';

// Resolve once in the case's Compose project. A successful Compose command
// alone does not prove that a service was actually unpaused.
function fixtureProcess(cluster, node, settleMs) {
  let id;
  let uncertain = false;
  const docker = (args, cleanup = false, timeout) => cluster.command('docker', args, { cleanup, timeout });
  async function state(container, cleanup = false, timeout) {
    const format = '{{index .Config.Labels "com.docker.compose.project"}} ' +
      '{{index .Config.Labels "com.docker.compose.service"}} {{.State.Status}} {{.State.Running}} {{.State.Paused}}';
    const [project, service, ...status] = (await docker(['inspect', '--format', format, container], cleanup, timeout)).split(' ');
    assert.equal(project, cluster.project, 'wrong fixture project');
    assert.equal(service, node, 'wrong fixture service');
    return status.join(' ');
  }
  const stopped = mode => mode === 'pause' ? 'paused true true' : 'exited false false';
  return {
    async stop(mode, signal = cluster.signal) {
      const selected = await cluster.compose(['ps', '-a', '-q', node]);
      signal.throwIfAborted();
      assert.match(selected, /^[0-9a-f]{64}$/, 'expected one fixture container');
      assert.equal(await state(selected), 'running true false', 'fixture must start running');
      signal.throwIfAborted();
      id = selected;
      uncertain = true;
      await docker(mode === 'pause' ? ['pause', id] : ['kill', '-s', 'SIGKILL', id]);
      uncertain = false;
      assert.equal(await state(id), stopped(mode), 'fixture did not stop');
    },
    async restore(mode) {
      if (!id) return;
      // A lost reply can precede the effect. A running container at that
      // point is not evidence of recovery. Never issue another stop.
      const deadline = performance.now() + settleMs;
      let current;
      for (;;) {
        const remaining = Math.ceil(deadline - performance.now());
        if (uncertain) assert.ok(remaining > 0, `unresolved ${mode} for ${node}`);
        current = await state(id, true, uncertain ? remaining : undefined);
        if (!uncertain || current === stopped(mode)) break;
        await delay(Math.min(50, Math.max(0, deadline - performance.now())));
      }
      uncertain = false;
      if (current !== 'running true false') {
        await docker([mode === 'pause' ? 'unpause' : 'start', id], true);
        assert.equal(await state(id, true), 'running true false', 'fixture did not resume');
      }
      // Later cleanup callbacks can still issue requests after cancellation.
      if (mode === 'kill' && node !== 'storage') await cluster.refreshUrl(node, { cleanup: true });
      id = undefined;
    },
  };
}

export function fixtureProcesses(cluster, settleMs = 5000) {
  return new Map([...cluster.nodes, 'apiserver', 'storage'].map(node => [node, fixtureProcess(cluster, node, settleMs)]));
}

// One isolated project per fault case. Append after the existing projects so
// adding the fixture itself changes neither the default cases nor their shards.
export async function addFaultCases(suites, directory = new URL('./', import.meta.url), reserved = []) {
  const names = new Set([...reserved, ...suites.flatMap(suite => suite.selected.map(([name]) => name))]);
  const projects = [];
  for (const file of (await readdir(directory)).sort()) {
    if (!file.endsWith('.case.mjs')) continue;
    const { name, options, run, timeoutMs, cleanupTimeoutMs, maxEvents, weight = 1 } =
      (await import(new URL(file, directory))).default;
    assert.equal(file, `${name}.case.mjs`, 'case name must match its file');
    assert.ok(Number.isSafeInteger(weight) && weight > 0, 'invalid shard weight for ' + name);
    assert.equal(typeof run, 'function', `missing run for ${name}`);
    assert.ok(!names.has(name), `duplicate cluster case: ${name}`);
    names.add(name);
    async function test(cluster) {
      let trace;
      try {
        await withBarriers(name, barriers => {
          trace = barriers;
          return run(cluster, barriers);
        }, { signal: cluster.signal, processes: fixtureProcesses(cluster), timeoutMs, cleanupTimeoutMs, maxEvents });
      } catch (error) {
        console.error('Fault case events', inspect(trace?.events,
          { depth: null, maxArrayLength: null, maxStringLength: null }));
        throw error;
      }
    }
    projects.push({ selected: [[name, test]], options, weight });
  }
  // Append longer projects after the existing one-unit cases to preserve
  // their shard assignments. Keep filename order within each weight.
  suites.push(...projects.sort((a, b) => a.weight - b.weight));
}
