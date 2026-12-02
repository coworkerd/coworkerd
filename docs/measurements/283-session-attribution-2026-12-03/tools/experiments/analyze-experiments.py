import collections,json,math,sys
from pathlib import Path
r=Path(__file__).parent
result={}
for label in sys.argv[1:]:
 p=r/label;rows=[json.loads(x) for x in (p/'windows.jsonl').read_text().splitlines()]
 windows=[x for x in rows if x['type']=='window-status'];assert len(windows)==8
 out=[]
 for w in windows:
  if w['exit']!=0:
   out.append({k:w.get(k) for k in ['side','round','clients','exit','error','reason']});continue
  m=w['measured'];c=w['endpointCounts'];expected=m['n']+sum(m['warmup']['completed'])
  probes=w['probeAccounting']['counts']['node-1']
  assert c['deltas']['node-1']-probes==expected
  assert len(m['rawLatencyMs'])==m['n']
  assert m['warmup']['failures']==m['measurement']['failures']==m['measurement']['newConnections']==0
  assert c['deltas']['node-2']==0
  before=c['before']['node-1']['lifecycle'];after=c['after']['node-1']['lifecycle']
  if label.startswith('one-copy'):
   assert before['copyThreads'] in [0,1] and after['copyThreads']==1
   assert after['copyThreadStarts']-before['copyThreadStarts']==1-before['copyThreads']
   if before['copyThreads']==1:assert before['copyOwners'][0]['instance']==after['copyOwners'][0]['instance']
  cpu=m['cpu']['processes']
  out.append({'side':w['side'],'round':w['round'],'clients':w['clients'],'exit':0,'n':m['n'],
   'rps':1000*m['n']/m['elapsedMs'],'medianMs':m['p50Ms'],'p99Ms':m['p99Ms'],
   'applicationDispatches':expected,'internalProbes':probes,'totalDispatches':c['deltas']['node-1'],
   'copyThreadsBefore':before['copyThreads'],'copyThreadsAfter':after['copyThreads'],
   'copyStartsBefore':before['copyThreadStarts'],'copyStartsAfter':after['copyThreadStarts'],
   'nodeMainCpu':cpu['node']['main']['percentOfCore'],'childCpu':cpu['worker']['percentOfCore'],
   'childBusiestCpu':cpu['worker']['busiest']['percentOfCore']})
 summary=json.loads((p/'summary.json').read_text());comparisons=[]
 for width in [8,32]:
  cells={x['side']:x for x in summary['cells'] if x['clients']==width}
  if set(cells)=={'baseline','candidate'}:
   a,b=cells['baseline'],cells['candidate']
   comparisons.append({'clients':width,'baselineRps':a['rps'],'candidateRps':b['rps'],
    'changePercent':100*(b['rps']/a['rps']-1),'baselineWindows':a['windows'],'candidateWindows':b['windows']})
 result[label]={'windows':out,'comparisons':comparisons,'invalid':summary['invalid']}
(r/'experiment-results.json').write_text(json.dumps(result,indent=2)+'\n');print(json.dumps(result,indent=2))
