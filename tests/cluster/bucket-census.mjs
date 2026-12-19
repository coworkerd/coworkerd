import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const label = '[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?';
const decimal = '(?:0|[1-9][0-9]*)';
const counter = '(?!0{20})[0-9]{20}';
const identifier = limit => `(?!\\.{1,2}(?:/|$))[a-zA-Z0-9_.-]{1,${limit}}`;
const fields = {
  tenant: label, hostname: `(?=[^/]{1,253}/)${label}(?:\\.${label})+`,
  feature: '[a-z0-9-]{1,63}', node: identifier(255), id: identifier(128),
  hour: '[0-9]{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12][0-9]|3[01])T(?:[01][0-9]|2[0-3])',
  sequence: counter, revision: counter, epoch: counter,
  shard: decimal, time: decimal, pid: decimal, round: decimal,
  key: '[0-9a-f]{16}', writer: '[0-9a-f]{16}', namespace: '[0-9a-f]{64}',
  hash: '[0-9a-f]{64}', object: '[0-9a-f]{64}', generation: '[0-9a-f]{8}', db: '[0-9a-f]{8}',
  term: '[0-9a-f]{16}', start: '[0-9a-f]{16}', end: '[0-9a-f]{16}', commit: '[0-9a-f]{16}', due: '[0-9a-f]{16}',
};

function compile(pattern) {
  const parts = pattern.split(/<([^<>]+)>/);
  const source = parts.map((part, index) => {
    if (index % 2 === 0) {
      assert.match(part, /^[a-zA-Z0-9./-]*$/, pattern);
      return part.replaceAll('.', '\\.');
    }
    const width = /^[a-zA-Z][a-zA-Z0-9 ]*:([1-9][0-9]?)( decimal)?$/.exec(part);
    if (width) return `${width[2] ? '[0-9]' : '[0-9a-f]'}{${width[1]}}`;
    assert.ok(Object.hasOwn(fields, part), `unknown field <${part}> in ${pattern}`);
    return fields[part];
  });
  return new RegExp('^' + source.join('') + '$');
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
      let removed = 0;
      const retained = new Set(final);
      for (const [key, names] of keys) {
        if (!retained.has(key)) ++removed;
        const match = rules.find(([, regex]) => regex.test(key));
        if (match) missing.delete(match[0]);
        else errors.push(`undocumented key ${JSON.stringify(key)} written by ${names.join(', ')}`);
      }
      console.log(`Bucket census: ${keys.size} distinct writes, ${removed} removed, ${final.length} final`);
    },
    report() {
      console.log('Unwritten bucket patterns: ' + JSON.stringify([...missing].sort()));
      if (errors.length) throw new Error('Bucket census failed\n' + errors.join('\n'));
      return [...missing].sort();
    },
  };
}
