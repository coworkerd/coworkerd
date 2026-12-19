import assert from 'node:assert/strict';
import { coldShards } from './ownership-damage.case.mjs';
import { readChains, termName, termsPrefix } from './ownership-chain.mjs';
import lookup from './owner-lookup.case.mjs';

// Use independent cold inputs so a broken takeover cannot hide E4.
async function run(cluster, barriers) {
  const { fresh, term, mark, seed, refuse, snapshot } = await coldShards(cluster, barriers);
  for (const kind of ['unknown', 'continued', 'taken']) {
    const bad = fresh(kind);
    const [writer, stranger] = bad.order;
    const record = term(bad, 1, writer);
    const one = termName(bad, 1);
    await seed(one, record);
    await seed(one + '.end', mark(record, kind === 'unknown' ? writer : stranger, kind));
    await refuse(bad, 'E4 ' + kind);
    const snap = await snapshot();
    assert.throws(() => readChains(snap.entries.filter(e => e.key.startsWith(termsPrefix(bad)))), /E4/);
  }
}

export default { name: 'ownership-invalid-end', options: lookup.options, run, timeoutMs: 180000 };
