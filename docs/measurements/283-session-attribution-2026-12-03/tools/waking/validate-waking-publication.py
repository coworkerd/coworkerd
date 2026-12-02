import gzip,json,re,math
from pathlib import Path
p=Path('/runner/codes/coworkerd-283-attribution/docs/measurements/283-session-attribution-2026-12-03')
def read(rel):
 f=p/rel
 return f.read_bytes() if f.exists() else gzip.decompress(Path(str(f)+'.gz').read_bytes())
root='raw/scheduler-batches-3/';s=json.loads(read(root+'scheduler-summary.json'));inputs=json.loads(read(root+'inputs.json'));out=[]
for side,x in s.items():
 trial='trial-'+('1'if side=='baseline'else'2')+'-'+side;prefix=root+trial+'/scheduler/';ids=[x['nodeHostTid'],x['copyHostTid']];begin,end=x['windowNs'];active={};intervals={tid:[]for tid in ids}
 for line in read(prefix+'selected-sched-events.jsonl').splitlines():
  row=json.loads(line)
  if 'sched:sched_switch:'not in row['text']:continue
  m=re.search(r'\[(\d+)\]\s+(\d+)\.(\d+):.*prev_pid=(\d+).*next_pid=(\d+)',row['text']);assert m
  cpu,sec,ns,prev,nxt=map(int,m.groups());at=sec*10**9+ns
  if prev in ids:
   if prev in active:
    a,c=active.pop(prev);assert c==cpu
    if a<end and at>begin:intervals[prev].append([max(a,begin),min(at,end)])
   else:assert at<begin
  if nxt in ids:assert nxt not in active;active[nxt]=(at,cpu)
 assert all(a>end for a,c in active.values())
 expected=json.loads(read(prefix+'on-cpu-intervals.json'));assert intervals[ids[0]]==expected['node']and intervals[ids[1]]==expected['copy']
 a,b=intervals[ids[0]],intervals[ids[1]];i=j=0;both=[]
 while i<len(a)and j<len(b):
  lo=max(a[i][0],b[j][0]);hi=min(a[i][1],b[j][1])
  if lo<hi:both.append([lo,hi])
  if a[i][1]<b[j][1]:i+=1
  else:j+=1
 assert both==expected['both'];assert 100*sum(y-z for z,y in both)/(end-begin)==x['bothOnCpuPercent']
 for row in read(root+trial+'/node-1-states.jsonl').splitlines():
  state=json.loads(row)['state'];assert state['server']['binarySha256']==inputs[side]['binarySha256']['coworkerd'];ordinary=[v for v in state['processes']['entries']if v['processClass']=='ordinary'];assert len(ordinary)==1;assert ordinary[0]['binarySha256']==inputs[side]['binarySha256']['coworkerd-threaded']
 integrity=json.loads(read(prefix+'sched.integrity.json'));assert not integrity['duplicateSamples']and not integrity['lostRecords']and not integrity['schedulerDiscontinuities']
 out.append(dict(side=side,selectedTransitionsReproduceEveryInterval=True,intersectionReproducesPercentage=True,runningNodeAndKernelHashesMatch=True,schedulerIntegrityPassed=True))
(p/'waking-scheduler-validation.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out))
