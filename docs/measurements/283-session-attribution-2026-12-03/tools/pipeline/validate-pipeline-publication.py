import gzip,hashlib,json,math,subprocess,tempfile,shutil
from pathlib import Path
r=Path(__file__).parent;p=Path('/runner/codes/coworkerd-283-attribution/docs/measurements/283-session-attribution-2026-12-03')
def read(rel):
 f=p/rel
 return f.read_bytes() if f.exists() else gzip.decompress(Path(str(f)+'.gz').read_bytes())
checks=[]
ws=[json.loads(x) for x in read('raw/pipeline-abba-1/windows.jsonl').splitlines()];ws=[w for w in ws if w['type']=='window-status'];assert len(ws)==8 and all(w['exit']==0 for w in ws)
s=json.loads(read('raw/pipeline-abba-1/summary.json'))
for c in s['cells']:
 rows=[w['measured'] for w in ws if w['side']==c['side'] and w['clients']==c['clients']];n=sum(w['n'] for w in rows);ms=sum(w['elapsedMs'] for w in rows);lat=sorted(v for w in rows for v in w['rawLatencyMs']);assert n==len(lat)==c['n'];assert 1000*n/ms==c['rps'];assert lat[math.ceil(.99*n)-1]==c['p99Ms']
with tempfile.TemporaryDirectory() as tmp:
 t=Path(tmp);(t/'probe-accounting.mjs').write_bytes(read('raw/pipeline-abba-1/probe-accounting.mjs'))
 for w in ws:
  (t/'log').write_bytes(read(f"raw/pipeline-abba-1/trial-{w['round']}-{w['side']}/window-{w['clients']}.log"));(t/'row.json').write_text(json.dumps(w));(t/'check.mjs').write_text("import{readFileSync as r}from'node:fs';import assert from'node:assert/strict';import{accountProbes}from'./probe-accounting.mjs';let w=JSON.parse(r(new URL('./row.json',import.meta.url)));let a=w.probeAccounting;assert.deepEqual(accountProbes(r(new URL('./log',import.meta.url),'utf8'),w.endpointCounts.before,a.startMs,a.endMs),a);")
  subprocess.run(['/runner/.nvm/versions/node/v26.2.0/bin/node',str(t/'check.mjs')],check=True)
checks.append('Eight published ABBA windows: exact counts, rates, raw-latency p99 and full-log probe joins recomputed')
with tempfile.TemporaryDirectory() as tmp:
 t=Path(tmp)
 for x in json.loads((p/'artifact-provenance.json').read_text()):
  prefix='raw/pipeline-stages-1/'
  if x['published'].startswith(prefix):
   dest=t/x['published'][len(prefix):].removesuffix('.gz');dest.parent.mkdir(parents=True,exist_ok=True);dest.write_bytes(read(x['published'].removesuffix('.gz')))
 expected=(t/'full-stage-summary.json').read_bytes();subprocess.run(['python3',str(r/'parse-pipeline-stages.py'),str(t)],check=True,stdout=subprocess.DEVNULL);assert expected==(t/'full-stage-summary.json').read_bytes()
checks.append('Published raw child rings and full node stage logs independently rejoined; all stage quantiles exactly reproduced')
result={'checks':checks,'allPassed':True};(p/'pipeline-validation.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result))
