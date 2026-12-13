import assert from 'node:assert/strict';
import { readdir } from 'node:fs/promises';
import { withBarriers } from './barriers.mjs';

function fixtureProcesses(cluster) {
  return new Map([...cluster.nodes, 'apiserver', 'storage'].map(node => [node, {
    // Complete even during cancellation, so restoration runs after the stop.
    stop: mode => cluster.compose(mode === 'pause' ? ['pause', node] : ['kill', '-s', 'SIGKILL', node],
      { cleanup: true }),
    restore(mode) {
      if (mode === 'kill' && node === 'storage') return cluster.startStorage();
      return cluster.compose([mode === 'pause' ? 'unpause' : 'start', node], { cleanup: true });
    },
  }]));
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
