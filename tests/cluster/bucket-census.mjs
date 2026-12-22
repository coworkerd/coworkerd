import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const label = '[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?';
const decimal = '(?:0|[1-9][0-9]{0,19})';
const counter = '(?!0{20})[0-9]{20}';
const identifier = limit => `(?!\\.{1,2}(?:/|$))[a-zA-Z0-9_.-]{1,${limit}}`;
const fields = {
  tenant: label, hostname: `(?=[^/]{1,253}(?:/|$))${label}(?:\\.${label})+`,
  feature: '[a-z0-9-]{1,63}', node: identifier(255), id: identifier(128),
  hour: '[0-9]{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12][0-9]|3[01])T(?:[01][0-9]|2[0-3])',
  sequence: counter, revision: counter, epoch: counter,
  shard: decimal, time: decimal, pid: decimal, round: decimal,
  key: '[0-9a-f]{16}', writer: '[0-9a-f]{16}', namespace: '[0-9a-f]{64}',
  hash: '[0-9a-f]{64}', object: '[0-9a-f]{64}', db: '[0-9a-f]{8}',
  term: '[0-9a-f]{8}', start: '[0-9a-f]{16}', end: '[0-9a-f]{16}', commit: '[0-9a-f]{16}', due: '[0-9a-f]{16}',
};

function compile(pattern) {
  const parts = pattern.split(/<([^<>]+)>/);
  const checks = [];
  const source = parts.map((part, index) => {
    if (index % 2 === 0) {
      assert.match(part, /^[a-zA-Z0-9./-]*$/, pattern);
      return part.replaceAll('.', '\\.');
    }
    const width = /^[a-zA-Z][a-zA-Z0-9 ]*:([1-9][0-9]?)( decimal)?$/.exec(part);
    assert.ok(width || Object.hasOwn(fields, part), `unknown field <${part}> in ${pattern}`);
    const spelling = width ? `${width[2] ? '[0-9]' : '[0-9a-f]'}{${width[1]}}` : fields[part];
    if (part === 'term' || part === 'term:8') {
      checks.push(value => value !== '00000000');
    } else if (part === 'hour') {
      checks.push(hour => {
        const date = new Date(hour + ':00:00Z');
        return date.getTime() >= 0 && date.toISOString().startsWith(hour);
      });
    } else if (width?.[1] === '10' && width[2]) {
      checks.push(value => value !== '0000000000');
    } else if (width?.[2] || spelling === decimal || spelling === counter) {
      checks.push(value => BigInt(value) < 2n ** 64n);
    } else return spelling;
    return '(' + spelling + ')';
  });
  const regex = new RegExp('^' + source.join('') + '$');
  return key => {
    const match = regex.exec(key);
    return match && checks.every((check, i) => check(match[i + 1]));
  };
}

export function readPatterns(document) {
  const patterns = [];
  for (const [, listing] of document.matchAll(/^```bucket-keys\n([\s\S]*?)^```$/gm)) {
    for (const line of listing.split('\n')) if (line.trim()) patterns.push(line.trim().split(/  +/)[0]);
  }
  for (const [, table] of document.matchAll(/^<!-- bucket-keys -->\s*\n((?:\|.*\n?)+)/gm)) {
    for (const line of table.trim().split('\n').slice(2)) {
      const cell = line.split('|')[1].trim();
      if (cell.startsWith('[')) continue; // Link to a layout in another document.
      assert.match(cell, /^`[^`]+`(?:, `[^`]+`)*$/);
      patterns.push(...cell.slice(1, -1).split('`, `'));
    }
  }
  assert.ok(patterns.length, 'missing bucket-keys layout');
  return patterns;
}

export function bucketCensus(patterns = ['bucket-format', 'cluster-state', 'durable-data-format'].flatMap(name =>
  readPatterns(readFileSync(new URL(`../../docs/${name}.md`, import.meta.url), 'utf8')))) {
  const rules = [...new Set(patterns)].map(pattern => [pattern, compile(pattern)]);
  const missing = new Set(patterns);
  const errors = [];
  return {
    record({ writes, final }, cases) {
      const keys = new Map(writes);
      for (const key of final) {
        if (!keys.has(key)) errors.push(`unrecorded final key ${JSON.stringify(key)} in ${cases.join(', ')}`);
      }
      // Check this project's own writes. A file from another test cannot
      // satisfy its compaction requirement or penalize unrelated shards.
      for (const [name, kind] of [
        ['publication-merges', 'log1'], ['publication-snapshots', 'snapshot'], ['publication-short-bursts', 'snapshot'],
      ]) {
        if (cases.includes(name) && ![...keys.keys()].some(key => key.startsWith('do/') &&
            key.split('/').at(-1).startsWith(kind + '-'))) errors.push(name + ' wrote no ' + kind);
      }
      // The relay records successful writes even for keys removed before
      // the final listing. Other projects cannot supply a missing kind.
      const lifetimes = cases.filter(name => name.startsWith('lifetime-')).map(name =>
        [name, new Set(patterns.filter(pattern => pattern.startsWith('do/')))]);
      let removed = 0;
      const retained = new Set(final);
      for (const [key, names] of keys) {
        if (!retained.has(key)) ++removed;
        const match = rules.find(([, matches]) => matches(key));
        if (match) {
          missing.delete(match[0]);
          for (const [name, kinds] of lifetimes) if (names.includes(name)) kinds.delete(match[0]);
        }
        else errors.push(`undocumented key ${JSON.stringify(key)} written by ${names.join(', ')}`);
      }
      for (const [name, kinds] of lifetimes) {
        for (const kind of kinds) errors.push(name + ' wrote no ' + kind);
      }
      console.log(`Bucket census: ${keys.size} distinct writes, ${removed} removed, ${final.length} final`);
    },
    report() {
      const gaps = [...missing].sort();
      console.log(`${gaps.length} unwritten bucket patterns in this selection`);
      for (const pattern of gaps) console.log('  ' + pattern);
      if (errors.length) throw new Error('Bucket census failed\n' + errors.join('\n'));
      return gaps;
    },
  };
}
