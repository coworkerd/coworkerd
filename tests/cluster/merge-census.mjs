import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { addWriters, layouts, publicationCase, reportCoverage } from './bucket-census.mjs';

function openIssue(number) {
  const result = execFileSync('gh', ['api', `repos/${process.env.GITHUB_REPOSITORY}/issues/${number}`,
    '--jq', '.state == "open" and (has("pull_request") | not)'], { encoding: 'utf8' });
  return result.trim() === 'true';
}

export function mergeCensus(reports, exceptions, documents = layouts(), isOpen = openIssue) {
  const count = reports.length;
  assert.ok(count, 'no bucket reports');
  const expected = reports.map((_, i) => `${i + 1}/${count}`);
  const found = reports.map(report => report.shard);
  assert.ok(expected.every(id => found.includes(id)),
    `incomplete bucket reports: expected ${expected.join(', ')}, found ${found.join(', ')}`);
  const coverage = Object.create(null);
  for (const report of reports) {
    for (const [pattern, writers] of Object.entries(report.coverage)) {
      assert.ok(documents.has(pattern), 'unknown bucket pattern in report');
      addWriters(coverage, pattern, writers);
    }
  }

  const allowed = new Map();
  for (const line of exceptions.split(/\r?\n/)) {
    if (!line.trim()) continue;
    const match = /^(.+?)\s+#([1-9]\d*)$/.exec(line);
    assert.ok(match, 'expected a bucket pattern and #issue');
    const [, pattern, number] = match;
    assert.ok(documents.has(pattern), `obsolete bucket exception: ${pattern}`);
    assert.ok(!allowed.has(pattern), `duplicate bucket exception: ${pattern}`);
    allowed.set(pattern, number);
  }

  const missing = reportCoverage(documents.keys(), coverage, `across ${count} shards`);
  const errors = [];
  for (const [pattern, files] of documents) {
    const issue = allowed.get(pattern);
    const location = `${pattern} (${files.join(', ')})`;
    if (missing.includes(pattern)) {
      const required = publicationCase(pattern);
      if (required) errors.push(`missing node write in ${required}: ${location}`);
      else if (issue) console.log(`  ${location} #${issue}`);
      else errors.push(`unwritten: ${location}`);
    } else if (issue) errors.push(`stale exception: ${location} #${issue}`);
  }
  for (const number of new Set(allowed.values())) {
    if (!isOpen(number)) errors.push(`#${number} is not an open issue`);
  }
  if (errors.length) throw new Error('Bucket census failed\n' + errors.join('\n'));
  return coverage;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const directory = process.argv[2];
  const reports = readdirSync(directory).filter(file => /^census-.*\.json$/.test(file))
    .map(file => JSON.parse(readFileSync(join(directory, file), 'utf8')));
  mergeCensus(reports, readFileSync(new URL('bucket-exceptions.txt', import.meta.url), 'utf8'));
}
