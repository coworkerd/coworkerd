import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { withBarriers } from './barriers.mjs';

// Resolve once in the case's Compose project. A successful Compose command
// alone does not prove that a service was actually unpaused.
function fixtureProcess(cluster, node) {
  let id;
  const docker = args => cluster.command('docker', args, { cleanup: true });
  async function state(container) {
    const format = '{{index .Config.Labels "com.docker.compose.project"}} ' +
      '{{index .Config.Labels "com.docker.compose.service"}} {{.State.Status}} {{.State.Running}} {{.State.Paused}}';
    const [project, service, ...status] = (await docker(['inspect', '--format', format, container])).split(' ');
    assert.equal(project, cluster.project, 'wrong fixture project');
    assert.equal(service, node, 'wrong fixture service');
    return status.join(' ');
  }
  return {
    async stop(mode) {
      const selected = await cluster.compose(['ps', '-a', '-q', node], { cleanup: true });
      assert.match(selected, /^[0-9a-f]{64}$/, 'expected one fixture container');
      assert.equal(await state(selected), 'running true false', 'fixture must start running');
      id = selected; // Keep this identity even if the command loses its response.
      await docker(mode === 'pause' ? ['pause', id] : ['kill', '-s', 'SIGKILL', id]);
      assert.equal(await state(id), mode === 'pause' ? 'paused true true' : 'exited false false',
        'fixture did not stop');
    },
    async restore(mode) {
      if (!id) return;
      if (await state(id) !== 'running true false') {
        await docker([mode === 'pause' ? 'unpause' : 'start', id]);
        assert.equal(await state(id), 'running true false', 'fixture did not resume');
      }
      id = undefined;
    },
  };
}

export function fixtureProcesses(cluster) {
  return new Map([...cluster.nodes, 'apiserver', 'storage'].map(node => [node, fixtureProcess(cluster, node)]));
}

// One isolated project per fault case. Append after the existing projects so
// adding the fixture itself changes neither the default cases nor their shards.
export async function addFaultCases(suites, directory = new URL('./', import.meta.url)) {
  const names = new Set(suites.flatMap(suite => suite.selected.map(([name]) => name)));
  for (const file of (await readdir(directory)).sort()) {
    if (!file.endsWith('.case.mjs')) continue;
    const { name, options, run } = (await import(new URL(file, directory))).default;
    assert.equal(file, `${name}.case.mjs`, 'case name must match its file');
    assert.equal(typeof run, 'function', `missing run for ${name}`);
    assert.ok(!names.has(name), `duplicate cluster case: ${name}`);
    names.add(name);
    async function test(cluster) {
      let trace;
      try {
        await withBarriers(name, barriers => {
          trace = barriers;
          return run(cluster, barriers);
        }, { signal: cluster.signal, processes: fixtureProcesses(cluster) });
      } catch (error) {
        console.error('Fault case events', trace?.events);
        throw error;
      }
    }
    suites.push({ selected: [[name, test]], options });
  }
}
