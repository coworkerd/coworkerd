import {readFileSync,existsSync} from 'node:fs';
import {gunzipSync} from 'node:zlib';
import assert from 'node:assert/strict';
const read = name => {const p=new URL(name,import.meta.url);return (existsSync(p)?readFileSync(p):gunzipSync(readFileSync(new URL(name+'.gz',import.meta.url)))).toString();};
let checked=0;
for(const batch of ['bounded-reader-abba-1','bounded-stream-abba-1','bounded-stream-reuse-abba-1','bounded-copy-diagnostic-1']) {
 const {accountProbes}=await import('./'+batch+'/probe-accounting.mjs');
 for(const w of read(batch+'/windows.jsonl').trim().split('\n').map(JSON.parse).filter(x=>x.type==='window-status')) {
  const selection=JSON.parse(read(`${batch}/trial-${w.round}-${w.side}/probe-log-selection.json`));
  const observed=accountProbes(selection.rows.map(x=>x.line).join('\n'),w.endpointCounts.before,w.probeAccounting.startMs,w.probeAccounting.endMs);
  assert.deepEqual(observed,w.probeAccounting);checked++;
 }
 assert.deepEqual(JSON.parse(read(batch+'/verified-binaries.json')),JSON.parse(read(batch+'/post-verified-binaries.json')));
}
console.log(`${checked} probe-accounting decisions replayed; all pre/post binary hashes identical`);
