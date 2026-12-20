import assert from 'node:assert/strict';

// Independent of the product key parser. The input is a complete bucket
// listing in storage order, with the bytes read back for each ownership key.
export function termsPrefix({ namespaceId, shard }) {
  return 'do/' + namespaceId + '/shards/' + shard + '/terms/';
}

export function termName(root, n) {
  assert.ok(Number.isInteger(n) && n >= 1 && n <= 0xffffffff, 'I1: term out of range');
  return termsPrefix(root) + n.toString(16).padStart(8, '0');
}

function decode(entry, rule) {
  try {
    return JSON.parse(entry.body, (field, value, context) => {
      if (['format', 'shard', 'term', 'confirmations'].includes(field)) {
        assert.ok(Number.isSafeInteger(value) && String(value) === context.source, 'expected an integer');
      }
      return value;
    });
  } catch (cause) {
    throw new Error(rule + ': invalid record at ' + entry.key, { cause });
  }
}

function checkEnd(term, mark, retired) {
  const same = mark.nodeId === term.nodeId;
  const later = BigInt(mark.nodeEpoch) > BigInt(term.nodeEpoch);
  if (mark.kind === 'released' || mark.kind === 'continued') {
    assert.ok(same && (mark.nodeEpoch === term.nodeEpoch || (!term.partners.length && later)),
      'E4: owner end without authority');
  } else {
    assert.equal(mark.kind, 'taken', 'E4: unknown end kind');
    if (term.partners.length) assert.ok(!same || later, 'E4: owner took its own live term');
    else assert.ok(!same && retired.has(term.nodeId), 'E4: sole holder not retired');
  }
}

export function readChains(entries, retired = new Set()) {
  const chains = new Map();
  for (const entry of entries) {
    const match = /^do\/([^/]+)\/shards\/(\d+)\/(.*)$/.exec(entry.key);
    if (!match) continue;
    const [, namespaceId, shardText, leaf] = match;
    assert.ok(leaf !== 'owner' && !leaf.startsWith('epochs/'), 'I1: legacy ownership key ' + entry.key);
    const name = /^terms\/([0-9a-f]{8})(\.end)?$/.exec(leaf);
    if (!name) continue; // I1 counts only names in the grammar.
    const shard = Number(shardText);
    const prefix = termsPrefix({ namespaceId, shard });
    const history = chains.get(prefix) ?? [];
    const prior = history.at(-1);
    const ending = prior && !prior.end;
    const number = ending ? history.length : history.length + 1;
    const expected = termName({ namespaceId, shard }, number) + (ending ? '.end' : '');
    assert.equal(entry.key, expected, 'I1/I3: missing or out-of-order key ' + expected);
    const rule = ending ? 'E4' : 'I1';
    const row = decode(entry, rule);
    assert.deepEqual([row?.format, row?.namespaceId, row?.shard, row?.term],
      [2, namespaceId, shard, number], rule + ': record does not match ' + entry.key);
    assert.ok(typeof row.nodeId === 'string' && row.nodeId.length, rule + ': missing node id');
    assert.match(row.nodeEpoch, /^[1-9]\d*$/, rule + ': invalid node epoch');
    if (ending) {
      checkEnd(prior.record, row, retired);
      prior.end = row;
    } else {
      assert.ok(Array.isArray(row.partners) && new Set([row.nodeId, ...row.partners]).size === row.partners.length + 1,
        'T2: invalid partners');
      assert.ok(row.partners.length ? row.confirmations >= 1 && row.confirmations <= row.partners.length :
        row.confirmations === 0, 'T2: invalid confirmation count');
      assert.ok(row.instance && row.nonce, 'T2: missing proposal identity');
      for (const field of ['previous', 'reason', 'acquiredAtUnixMs']) {
        assert.ok(!Object.hasOwn(row, field), 'I1: legacy field ' + field);
      }
      history.push({ record: row });
      chains.set(prefix, history);
    }
  }
  return chains;
}

export function historyOf(chains, root) {
  const chain = chains.get(termsPrefix(root));
  assert.ok(chain?.length, 'I1: no term for ' + termsPrefix(root));
  return chain;
}
