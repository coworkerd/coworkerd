import assert from 'node:assert/strict';

export const names = ['plain', 'parent', 'child', 'd1'];
export const rounds = 224;
export const maxSuffix = 64;
export const release = '0.7.2';
export const candidate = 'ec169a7123b10268f4bebda63dc8e9640751b687';
export const each = fn => Object.fromEntries(names.map(name => [name, fn(name)]));

export function verifyRows(name, expected, actual) {
  assert.ok(expected.length, 'empty expected history');
  assert.ok(Array.isArray(actual), name + ' response is not an array');
  assert.equal(actual.length, expected.length, name + ' row count');
  for (const [i, row] of actual.entries()) {
    assert.equal(expected[i].n, i + 1, 'gap in recorded acknowledgements');
    assert.deepEqual(row, expected[i], name + ' row ' + (i + 1));
  }
}

function parse(file) {
  const m = /^(log0|log1|snapshot)-([a-f0-9]{16})(?:-([a-f0-9]{16}))?-([a-f0-9]{8})\.ltx$/.exec(file);
  if (!m) {
    assert.doesNotMatch(file, /^(?:log[01]|snapshot)-/, 'malformed history key');
    return;
  }
  const [, kind, first, last, term] = m;
  assert.equal(kind === 'snapshot', last === undefined);
  const a = kind === 'snapshot' ? 1 : parseInt(first, 16);
  const b = parseInt(last ?? first, 16);
  assert.ok(a >= 1 && b >= a && Number.isSafeInteger(b) && parseInt(term, 16) > 0);
  return { file, kind, a, b, term };
}

export function view(keys, prefixes) {
  const files = each(() => []);
  for (const key of keys) {
    const owner = names.find(name => key.startsWith(prefixes[name]));
    if (owner) {
      const file = parse(key.slice(prefixes[owner].length));
      if (file) files[owner].push(file);
    }
  }
  return each(name => {
    const of = kind => files[name].filter(f => f.kind === kind);
    return { small: of('log0'), merged: of('log1'), snapshots: of('snapshot'),
      end: Math.max(0, ...files[name].map(f => f.b)) };
  });
}

export function advanced(previous, current) {
  return names.every(name => current[name].small.some(f => f.b > previous[name].end &&
    f.a <= previous[name].end + 1));
}

export function requireSeed(state, count = rounds) {
  for (const name of names) {
    const { small } = state[name];
    assert.ok(new Set(small.map(f => f.b)).size >= count, name + ' has too few distinct small log ends');
    let through = 0;
    for (const f of small.toSorted((a,b) => a.a-b.a || b.b-a.b)) {
      assert.ok(f.a <= through + 1, name + ' history gap at ' + (through + 1));
      through = Math.max(through,f.b);
    }
    assert.equal(through, state[name].end, name + ' small history is incomplete');
  }
}

function coversInputs(merge, small) {
  const inputs = small.filter(s => s.a >= merge.a && s.b <= merge.b)
    .sort((a,b) => a.a - b.a || a.b - b.b);
  let through = merge.a - 1, ends = 0;
  for (const f of inputs) {
    if (f.a > through + 1) return false;
    if (f.b > through) {
      through = f.b;
      ends++;
    }
  }
  return ends >= 2 && through === merge.b;
}

export function compacted(before, now) {
  return each(name => {
    const original = before[name], current = now[name];
    const snapshot = current.snapshots.find(f => f.b >= original.end &&
      !original.snapshots.some(x => x.file === f.file));
    const merge = current.merged.find(f => !original.merged.some(x => x.file === f.file) &&
      coversInputs(f, current.small));
    return { snapshot: snapshot?.file, merge: merge?.file };
  });
}

export function diff(before, after) {
  const old = new Set(before), current = new Set(after);
  return { added: after.filter(k => !old.has(k)), removed: before.filter(k => !current.has(k)) };
}

// Retention and cleanup are observations. Track actual DELETE replies
// independently of whether a file has disappeared from a subsequent LIST.
export function removals(before, after, deletes, prefixes) {
  const missing = diff(before, after).removed;
  const byKey = new Map();
  for (const event of deletes) {
    if (event.multipart || event.status < 200 || event.status >= 300) continue;
    if (!byKey.has(event.key)) byKey.set(event.key, []);
    byKey.get(event.key).push({ node: event.node, version: event.version, at: event.at });
  }
  const initial = view(before, prefixes);
  return missing.map(key => {
    const name = names.find(n => key.startsWith(prefixes[n]));
    const file = name && key.slice(prefixes[name].length);
    const part = file && parse(file);
    const covers = part ? [...initial[name].merged, ...initial[name].snapshots].filter(
      f => f.file !== file && f.a <= part.a && f.b >= part.b).map(f => f.file) : [];
    return { key, name, file, kind: part?.kind, covers, replies: byKey.get(key) ?? [] };
  });
}
