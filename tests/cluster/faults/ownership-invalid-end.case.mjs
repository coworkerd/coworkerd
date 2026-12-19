import assert from 'node:assert/strict';
import { coldShards } from './ownership-damage.case.mjs';
import { readChains, termName, termsPrefix } from './ownership-chain.mjs';
import lookup from './owner-lookup.case.mjs';

// Use independent cold inputs so a broken takeover cannot hide E4.
async function run(cluster, barriers) {
  const { empty, command, fresh, term, mark, seed, refuse, snapshot } = await coldShards(cluster, barriers);
  for (const kind of ['unknown', 'continued', 'taken']) {
    const bad = fresh(kind);
    const [writer, stranger] = bad.order;
    const record = term(bad, 1, writer);
    const one = termName(bad, 1);
    await seed(one, record);
    const end = one + '.end';
    await seed(end, mark(record, kind === 'unknown' ? writer : stranger, kind));
    await refuse(bad, 'E4 ' + kind);
    const snap = await snapshot();
    // Independent reader only. The POSTs and damage state above exercise E4.
    assert.throws(() => readChains(snap.entries.filter(e => e.key.startsWith(termsPrefix(bad)))), /E4/);

    // Simulate a repaired read for this exact key. Never overwrite the mark.
    const repaired = JSON.stringify(mark(record, writer, 'released'));
    await command('arm', end, 'repair', repaired);
    try {
      await empty(bad, 'E4 after repair ' + kind);
      const after = await snapshot();
      assert.ok(after.traffic.events.some(e => e.key === end && e.repaired === repaired));
    } finally {
      await command('arm', end, 'restore');
    }
  }
}

export default { name: 'ownership-invalid-end', options: lookup.options, run, timeoutMs: 180000 };
