#!/usr/bin/env python3
import gzip,json,math,statistics
from pathlib import Path
root=Path(__file__).resolve().parent/"raw"
def lines(p):
 text=gzip.decompress(p.read_bytes()).decode() if p.suffix=='.gz' else p.read_text()
 return [json.loads(s) for s in text.splitlines()]
def percentile(xs,q): return sorted(xs)[math.ceil(len(xs)*q)-1]
windows=[o for route in ['local','forwarded'] for o in lines(root/('http-'+route)/'windows.jsonl.gz') if o.get('type')=='window-status']
http=[]
for route in ['local','forwarded']:
 for width in [1,8,32]:
  for side in ['baseline','candidate']:
   valid=[o for o in windows if o['route']==route and o['clients']==width and o['side']==side and o['exit']==0]
   ms=[o['measured'] for o in valid]
   samples=[s for m in ms for s in m['rawLatencyMs']]
   for m in ms:
    assert len(m['rawLatencyMs'])==m['n'] and m['n']==sum(m['measurement']['completed'])
    assert m['measurement']['failures']==m['warmup']['failures']==m['measurement']['newConnections']==0
    for k,q in [('p50Ms',.5),('p99Ms',.99)]:assert m[k]==percentile(m['rawLatencyMs'],q)
   cpu={role:sum(m['cpu']['processes'][role]['ticks'] / m['cpu']['hz'] for m in ms)*1e6/len(samples) for role in ['node','worker','client']}
   http.append({'route':route,'concurrency':width,'side':side,'validWindows':len(valid),'trials':[o['round'] for o in valid],
    'n':len(samples),'elapsedMs':sum(m['elapsedMs'] for m in ms),'rps':len(samples)*1000/sum(m['elapsedMs'] for m in ms),
    'p50Ms':percentile(samples,.5),'p99Ms':percentile(samples,.99),'cpuUsPerReply':cpu,
    'perWindow':[{'trial':o['round'],**{k:o['measured'][k] for k in ['n','elapsedMs','perSecond','p50Ms','p99Ms']}} for o in valid]})
wait=[]
for batch in ['waiting','settled-occupancy/waiting']:
 for file in sorted((root/batch).glob('*.jsonl')):
  raw=lines(file); stages={o['stage']:o for o in raw}; setup=stages['setup'];lo=stages.get('warm');hi=stages.get('loaded')
  if not lo or not hi:continue
  def med(s,role,key):return statistics.median([o[role][key] for o in s['samples']])
  plateaus={}
  for name in ['idle','warm','loaded','released']:
   if name not in stages:continue
   o=stages[name]
   assert o['processes']==lo['processes']
   plateaus[name]={'total':o['total'],'processes':o['processes'],'procMedians':{r:{k:med(o,r,k) for k in o['samples'][0][r]} for r in ['daemon','ordinary']},
    'invocationDescriptors':o['invocationDescriptors'],'nativeExecutionMemory':o.get('nativeExecutionMemory')}
  wait.append({'batch':batch,'file':file.name,'side':setup['side'],'mode':setup['mode'],
   'complete':stages.get('complete'),'error':stages.get('error'),'hasReleased': 'released' in stages,
   'plateaus':plateaus,'slopes':{r:{k:(med(hi,r,k)-med(lo,r,k))/(hi['total']-lo['total']) for k in lo['samples'][0][r]} for r in ['daemon','ordinary']}})
failed=[]
for o in windows:
 if o['exit']!=0:
  m=o['measured'];failed.append({'route':o['route'],'side':o['side'],'trial':o['round'],'concurrency':o['clients'],'exit':o['exit'],'n':m['n'],
   'warmCompleted':sum(m['warmup']['completed']),'measuredFailures':m['measurement']['failures'],'warmFailures':m['warmup']['failures'],'timedNewConnections':m['measurement']['newConnections'],
   'observedDispatch':o['endpointCounts']['deltas'],'error':o['error']})
(root.parent/'results.json').write_text(json.dumps({'http':http,'httpInvalid':failed,'waiting':wait},indent=2)+'\n')
print('analyzed',len(windows),'HTTP windows;',len(wait),'occupancy traces')
