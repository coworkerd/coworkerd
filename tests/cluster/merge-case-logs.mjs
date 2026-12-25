import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync, readdirSync } from 'node:fs';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { CaseLogs } from './case-logs.mjs';

function openIssue(number) {
  const result = execFileSync('gh', ['api', `repos/${process.env.GITHUB_REPOSITORY}/issues/${number}`,
    '--jq', '.state == "open" and (has("pull_request") | not)'], { encoding: 'utf8' });
  return result.trim() === 'true';
}

export function mergeCaseLogs(reports, logs = new CaseLogs(), isOpen = openIssue) {
  const count = reports.length;
  assert.ok(count, 'no case log reports');
  const expected = new Set(Array.from({ length: count }, (_, i) => `${i + 1}/${count}`));
  const cases = new Set();
  for (const [{ shard, selectedNames }, ...rows] of reports) {
    assert.ok(expected.delete(shard), `incomplete or duplicate case log shard ${shard}`);
    assert.ok(rows.length, `empty case log shard ${shard}`);
    assert.deepEqual(rows.map(row => row.name), selectedNames, `incomplete case logs for ${shard}`);
    for (const row of rows) {
      assert.equal(row.shard, shard);
      assert.ok(!cases.has(row.name), `duplicate case logs for ${row.name}`);
      cases.add(row.name);
      logs.check(row);
    }
  }
  logs.finish();
  for (const number of new Set(logs.entries.map(entry => entry.issue))) {
    assert.ok(isOpen(number), `#${number} is not an open issue`);
  }
  console.log(`Checked ${cases.size} case reports and ${logs.entries.length} log exceptions across ${count} shards`);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const directory = process.argv[2];
  const reports = readdirSync(directory).filter(name => /^case-logs-\d+\.jsonl$/.test(name))
    .map(name => readFileSync(join(directory, name), 'utf8').trimEnd().split('\n').map(JSON.parse));
  mergeCaseLogs(reports);
}
