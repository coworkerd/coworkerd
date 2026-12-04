import json,struct,re,bisect,statistics,collections,sys,gzip
from pathlib import Path
r=Path(sys.argv[1]) if len(sys.argv)>1 else Path(__file__).resolve().parent/'reader-batch-measure-2'
def read(p):
 return gzip.open(str(p)+'.gz','rb').read() if not p.exists() else p.read_bytes()
windows=[json.loads(l) for l in read(r/'windows.jsonl').decode().splitlines()];out={}
def stats(xs):
 return dict(n=len(xs),total=sum(xs),mean=statistics.mean(xs) if xs else None,median=statistics.median(xs) if xs else None,p99=sorted(xs)[min(len(xs)-1,int(len(xs)*.99))] if xs else None)
for w in windows:
 if w['type']!='window-status':continue
 assert w['exit']==0
 trial=r/f"trial-{w['round']}-{w['side']}";d=trial/'scheduler';begin,end=map(int,w['measured']['windowNs']);warmBegin=int(w['measured']['warmWindowNs'][0]);mapping=json.loads((d/'host-map-after.json').read_text());targets=json.loads((d/'targets.json').read_text())
 for name in ['sched']:
  x=json.loads((d/(name+'.integrity.json')).read_text());assert all(not x[k] for k in ['duplicateSamples','lostRecords','schedulerDiscontinuities'])
 threadRows={};first={}
 for f in sorted((trial/'batch').glob('*.bin*')):
  raw=gzip.open(f,'rb').read() if f.suffix=='.gz' else f.read_bytes();magic,n,overflow,pid,tid,capacity=struct.unpack_from('<6Q',raw);assert magic==0x283ba701 and not overflow and n<=capacity and len(raw)==4096+n*48
  rows=[struct.unpack_from('<4Q4I',raw,4096+i*48) for i in range(n)]
  assert all(x[1]==i for i,x in enumerate(rows)); assert all(a[0]<=b[0] for a,b in zip(rows,rows[1:]))
  calls=[x for x in rows if x[4]==1 and x[5]==2]
  if not any(begin<=x[0]<end for x in calls):continue
  host=next(x['tid'] for x in mapping if x['pid']==targets['child'] and x['nspid'][-1]==tid)
  threadRows[host]=rows;first[host]=calls[0][0]
 # Activation spans run from scheduled-in to the next blocking switch-out; preemptions remain within it.
 starts={};activations=collections.defaultdict(list);forks={}
 pattern=re.compile(r'\[(\d+)\]\s+(\d+)\.(\d+):\s+sched:sched_switch:\s+.*prev_pid=(\d+).*prev_state=(\S+) ==>.*next_pid=(\d+)')
 for line in read(d/'sched.txt').decode().splitlines():
  fork=re.search(r'\]\s+(\d+)\.(\d+):\s+sched:sched_process_fork:.*child_pid=(\d+)',line)
  if fork:
   sec,ns,child=fork.groups();forks[int(child)]=int(sec)*10**9+int(ns.ljust(9,'0'))
  m=pattern.search(line)
  if not m:continue
  cpu,sec,ns,prev,state,nxt=m.groups();at=int(sec)*10**9+int(ns.ljust(9,'0'));prev=int(prev);nxt=int(nxt)
  if prev in threadRows and state not in ['R','R+']:
   if prev in starts:activations[prev].append((starts.pop(prev),at))
  if nxt in threadRows:starts.setdefault(nxt,at)
 result=[]
 for tid,rows in threadRows.items():
  calls=sorted(x[0] for x in rows if x[4]==1 and x[5]==2)
  spans=[(a,b) for a,b in activations[tid] if a>=begin and b<=end]
  counts=[bisect.bisect_left(calls,b)-bisect.bisect_left(calls,a) for a,b in spans]
  batches={}
  for x in rows:
   ns,seq,session,batch,kind,typ,q,count=x
   if kind==2:batches[(session,batch)]={'start':ns,'messages':count,'seen':0,'returns':0}
   elif kind==3:
    b=batches[(session,batch)];b['seen']+=1;b['returns']+=typ==3
   elif kind==4:batches[(session,batch)]['end']=ns
  completed=[b for b in batches.values() if b['start']>=begin and b.get('end',end+1)<=end]
  assert all(b['seen']==b['messages'] for b in completed)
  result.append(dict(hostTid=tid,firstCallNs=first[tid],firstCallAfterWarmMs=(first[tid]-warmBegin)/1e6,forkNs=forks.get(tid),forkAfterWarmMs=(forks[tid]-warmBegin)/1e6 if tid in forks else None,measuredRpcCalls=sum(begin<=t<end for t in calls),callsPerCompleteActivation=stats(counts),callsPerNonemptyActivation=stats([x for x in counts if x]),returnsPerCompletedWrite=stats([b['returns'] for b in completed]),messagesPerCompletedWrite=stats([b['messages'] for b in completed])))
 out[w['side']]=dict(windowNs=[begin,end],warmBeginNs=warmBegin,applicationReplies=w['measured']['n'],threads=result)
(r/'batch-summary.json').write_text(json.dumps(out,indent=2)+'\n');print(json.dumps(out,indent=2))
