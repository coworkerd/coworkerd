import collections,json,math,sys
from pathlib import Path
p=Path(sys.argv[1]);rows=[json.loads(x) for x in (p/'windows.jsonl').read_text().splitlines()]
cells=collections.defaultdict(list);bad=[]
for r in rows:
 if r['type']=='window-status':
  if r['exit']==0:cells[(r['side'],r['clients'])].append(r['measured'])
  else:bad.append({k:r.get(k) for k in ['side','round','clients','exit','error','reason']})
result={'invalid':bad,'cells':[]}
for (side,width),windows in sorted(cells.items()):
 n=sum(w['n'] for w in windows);ms=sum(w['elapsedMs'] for w in windows)
 samples=sorted(x for w in windows for x in w['rawLatencyMs']);assert len(samples)==n
 result['cells'].append({'side':side,'clients':width,'windows':len(windows),'n':n,'elapsedMs':ms,'rps':1000*n/ms,'p50Ms':samples[math.ceil(.5*n)-1],'p99Ms':samples[math.ceil(.99*n)-1],'perWindowRps':[w['perSecond'] for w in windows],'cpu':[w['cpu'] for w in windows]})
(p/'summary.json').write_text(json.dumps(result,indent=2)+'\n')
print(json.dumps(result,indent=2))
