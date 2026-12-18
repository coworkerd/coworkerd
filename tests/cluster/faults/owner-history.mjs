import assert from 'node:assert/strict';
import { checksum, readLtx } from './restart-replay.mjs';

// One complete, stable listing of one database. Keep the original keys for
// comparisons with the next probe, including names the native parser skipped.
function epoch({ generation, term }) {
  return (BigInt(generation) << 64n) | BigInt(term);
}

export function ownerFiles(listing, database) {
  const files = [];
  for (const { key, parsed, bytes } of listing) {
    if (!parsed || !['small-log', 'merged-log', 'snapshot', 'cut'].includes(parsed.kind)) continue;
    const { namespaceId, objectId, number, kind, previousCut } = parsed;
    if (namespaceId !== database.namespaceId || objectId !== database.objectId || number !== database.number) continue;
    const term = epoch(parsed);
    const first = BigInt(parsed.first);
    if (kind === 'cut') {
      files.push({ key, kind, first, term, previous: previousCut && epoch(previousCut) });
    } else {
      const file = readLtx(bytes);
      assert.equal(file.first, first, 'wrong LTX start');
      assert.equal(file.last, BigInt(parsed.last), 'wrong LTX end');
      files.push({ key, kind, term, ...file });
    }
  }
  return files;
}

// Section 3. A counting snapshot can exclude a cut even when another
// snapshot wins replay. Only cuts on the selected predecessor chain count.
function visible(files) {
  const cuts = new Map();
  for (const file of files) {
    if (file.kind !== 'cut') continue;
    assert.ok(!cuts.has(file.term), 'two cuts in one term');
    cuts.set(file.term, file);
  }
  const result = [];
  let previous;
  let limit;
  const terms = [...new Set(files.map(f => f.term))].sort((a, b) => a > b ? -1 : 1);
  for (const term of terms) {
    const group = files.filter(f => f.term === term && (limit === undefined || (f.last ?? f.first) < limit));
    for (const f of group) {
      if (f.kind === 'cut') {
        if (previous !== undefined && previous !== term) continue;
        previous = f.previous;
      }
      result.push(f);
      const line = f.kind === 'cut' ? f.first : f.kind === 'snapshot' ? f.last + 1n : undefined;
      if (line !== undefined && (limit === undefined || line < limit)) limit = line;
    }
  }
  return result;
}

export function replayOwner(files) {
  const live = visible(files);
  const logs = live.filter(f => f.kind === 'small-log' || f.kind === 'merged-log');
  const snapshots = live.filter(f => f.kind === 'snapshot');
  let file = snapshots.sort((a, b) => a.last !== b.last ? Number(b.last - a.last) : Number(b.term - a.term))[0];
  let pages = [], through = 0n, sum = 0n;
  const selected = [];
  for (;;) {
    const next = through + 1n;
    file ??= logs.filter(f => f.first <= next && f.last >= next).sort((a, b) =>
      Number(b.term - a.term) || Number(b.last - a.last) || Number(b.first - a.first) ||
      Number(b.kind === 'merged-log') - Number(a.kind === 'merged-log'))[0];
    if (!file) break;
    const { first, last, size, count, changes, before, after } = file;
    if (file.kind === 'snapshot') assert.equal(first, 1n);
    if (first === next) assert.equal(before, sum, 'pre-apply checksum');
    pages = pages[0]?.length === size ? pages.slice(0, count) : [];
    for (const [number, page] of changes) pages[number - 1] = page;
    assert.equal(pages.length, count, 'missing final page');
    for (const page of pages) assert.equal(page?.length, size, 'missing page');
    sum = checksum(pages);
    assert.equal(sum, after, 'post-apply checksum');
    through = last;
    selected.push(file.key);
    file = undefined;
  }
  assert.ok(!live.some(f => (f.last ?? f.first - 1n) > through), 'gap in owner history');
  return { selected, pages, through, sum };
}

// A failed call that touched two facets gives two independent outcomes.
// A refused attempt at a previously used id cannot undo an earlier success.
export function checkRows(clients, database, rows) {
  const expected = new Map();
  for (const { detail } of clients) {
    const { id, value, outcome } = detail;
    if (detail.database !== database) continue;
    assert.ok(['confirmed', 'refused', 'uncertain'].includes(outcome), 'unknown client result');
    const entry = expected.get(id) ?? { value, possible: false, required: false };
    assert.equal(entry.value, value, 'non-idempotent retry');
    entry.required ||= outcome === 'confirmed';
    entry.possible ||= outcome !== 'refused';
    expected.set(id, entry);
  }
  for (const { id, value } of rows) {
    const entry = expected.get(id);
    assert.ok(entry?.possible, 'unexpected, duplicate or refused row');
    assert.equal(value, entry.value, 'wrong SQL value');
    expected.delete(id);
  }
  for (const [id, entry] of expected) assert.ok(!entry.required, 'missing confirmed row ' + id);
}

// Check one database stream. Keep records after a timeout and after a
// partner discards its bytes so a resend still has to match. The transport
// supplies the actual changed pages, with only the last image of each page.
export function checkCommits({ term, partners, required, start }, events) {
  const records = new Map();
  const sent = new Map(partners.map(id => [id, new Set()]));
  const flushed = new Set(), copies = new Map(), votes = new Map();
  let uploaded = start - 1n;
  let local = uploaded;
  for (const { op, record, partner, live } of events) {
    const { number } = record;
    assert.equal(record.term, term, 'wrong term');
    if (op === 'commit' && !records.has(number)) {
      assert.equal(number, start + BigInt(records.size), 'skipped commit number');
      records.set(number, record);
    }
    assert.deepEqual(record, records.get(number), 'different logical commit at the same number');
    if (partner !== undefined) assert.ok(sent.has(partner), 'foreign partner');
    switch (op) {
      case 'commit': break;
      case 'flush':
        flushed.add(number);
        while (flushed.has(local + 1n)) local++;
        break;
      case 'partner-send':
        assert.ok(local >= number, 'send before local flush');
        sent.get(partner).add(number);
        break;
      case 'partner-flush':
        assert.ok(sent.get(partner).has(number), 'flush without send');
        assert.ok(number <= (copies.get(partner) ?? uploaded) + 1n || number <= uploaded + 1n, 'partner gap');
        if (!copies.has(partner) || copies.get(partner) < number) copies.set(partner, number);
        break;
      case 'partner-ack':
        assert.ok(live && copies.get(partner) >= number, 'ack before partner flush or after expiry');
        if (!votes.has(partner) || votes.get(partner) < number) votes.set(partner, number);
        break;
      case 'uploaded':
        assert.ok(local >= number, 'publication before local flush');
        if (number > uploaded) uploaded = number;
        break;
      case 'owner-notice':
      case 'partner-drop':
        assert.ok(uploaded >= number, 'retired a partner copy before upload');
        break;
      case 'confirmed':
        assert.ok(live && local >= number, 'confirmation before contiguous flush or after expiry');
        assert.ok(uploaded >= number || [...votes.values()].filter(n => n >= number).length >= required,
          'confirmation below threshold');
        break;
      default: assert.fail('unexpected commit event ' + op);
    }
  }
}

// A delayed DELETE can complete after takeover. Its authority belongs to
// dispatch. This fixture prunes one covered log with a single replacement.
export function checkDelete(files, { key, replacement, validator, term, verified, latest, dispatch, live }) {
  const target = files.find(f => f.key === key);
  assert.ok(target && ['small-log', 'merged-log'].includes(target.kind), 'unknown deletion target');
  assert.ok(target.term <= term, 'newer deletion target');
  const cover = visible(files).find(f => f.key === replacement);
  assert.ok(cover && (cover.kind === 'snapshot' ||
    (target.kind === 'small-log' && cover.kind === 'merged-log')), 'missing durable replacement');
  assert.ok(cover.first <= target.first && cover.last >= target.last && cover.retained,
    'incomplete or young replacement');
  assert.ok(validator && cover.validator === validator, 'changed replacement');
  assert.equal(latest.term, term, 'lost term');
  assert.ok(verified < latest.sequence && latest.sequence < dispatch && live, 'stale delete authority');
}
