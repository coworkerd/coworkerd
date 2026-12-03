import gzip,json,hashlib,math,collections
from pathlib import Path
ROOT=Path(__file__).parent
def read(name):
 p=ROOT/name
 if p.exists():return p.read_text()
 return gzip.decompress(p.with_name(p.name+'.gz').read_bytes()).decode()
for item in json.loads(read('artifact-manifest.json')):
 assert hashlib.sha256((ROOT/item['published']).read_bytes()).hexdigest()==item['publishedSha256']
summary={};splits=[]
for batch,expected in [('fixed-main-abba-1',8),('fixed-reader-abba-1',8),('fixed-reader-copy-diagnostic-1',4)]:
 rows=[json.loads(line)for line in read(batch+'/windows.jsonl').splitlines()]
 windows=[x for x in rows if x['type']=='window-status'];assert len(windows)==expected
 cells=collections.defaultdict(list)
 for w in windows:
  assert w['exit']==0
  m=w['measured'];assert m['warmup']['failures']==m['measurement']['failures']==m['measurement']['newConnections']==0
  assert len(m['rawLatencyMs'])==m['n']
  count=m['n']+sum(m['warmup']['completed']);d=w['endpointCounts']['deltas'];probes=w['probeAccounting']['counts']
  assert d['node-1']-probes['node-1']==count
  assert all(v==0 for k,v in d.items()if k!='node-1')
  cells[w['side'],w['clients']].append(m)
  if batch.endswith('diagnostic-1'):
   trial=f"{batch}/trial-{w['round']}-{w['side']}"
   samples=json.loads(read(trial+f"/lifecycle-state-{w['clients']}.json"))
   assert all('error'not in x and len(x['entries'])==1 for x in samples)
   before=w['endpointCounts']['before']['node-1']['lifecycle'];after=w['endpointCounts']['after']['node-1']['lifecycle']
   initial={o['instance']:o['settled']for o in before['copyOwners']};owners={};maxCopies=0
   for s in samples:
    life=s['entries'][0]['lifecycle'];maxCopies=max(maxCopies,life['copyThreads'])
    for o in life['copyOwners']:
     a=owners.setdefault(o['instance'],{'values':[],'peak':0});a['values'].append(o['settled']);a['peak']=max(a['peak'],o['cpuPermille'])
   assert after['copyThreadStarts']-before['copyThreadStarts']==len(owners)-len(initial)
   counts={k:max(v['values'])-initial.get(k,0)for k,v in owners.items()}
   assert all(v['values']==sorted(v['values'])for v in owners.values())
   assert sum(counts.values())==count and probes['node-1']==0
   splits.append({'side':w['side'],'clients':w['clients'],'samples':len(samples),'maxCopies':maxCopies,'completedWarmAndMeasured':count,'owners':[{'instance':k,'settledDelta':v,'share':v/count,'sampledPeakPermille':owners[k]['peak']}for k,v in counts.items()], 'requestDurationMs':{'max':max(x['finishedAt']-x['startedAt']for x in samples),'mean':sum(x['finishedAt']-x['startedAt']for x in samples)/len(samples)}})
 summary[batch]=[]
 for (side,width),ws in sorted(cells.items()):
  n=sum(w['n']for w in ws);ms=sum(w['elapsedMs']for w in ws);lat=sorted(x for w in ws for x in w['rawLatencyMs'])
  summary[batch].append({'side':side,'clients':width,'n':n,'elapsedMs':ms,'rps':n*1000/ms,'p50Ms':lat[math.ceil(.5*n)-1],'p99Ms':lat[math.ceil(.99*n)-1]})
result={'rates':summary,'copyDiagnostic':splits}
(ROOT/'recomputed.json').write_text(json.dumps(result,indent=2)+'\n')
print(json.dumps(result,indent=2))
